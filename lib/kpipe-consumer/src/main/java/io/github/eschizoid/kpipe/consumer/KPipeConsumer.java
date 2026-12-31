package io.github.eschizoid.kpipe.consumer;

import io.github.eschizoid.kpipe.pipeline.Pipeline;
import io.github.eschizoid.kpipe.producer.KPipeProducer;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.StaleMemberEpochException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.WakeupException;

/// A functional-style Kafka consumer that processes records using a provided function.
///
/// This consumer provides:
///
/// * A simple functional interface for message processing
/// * Built-in retry logic with configurable backoff
/// * Support for sequential or parallel message processing
/// * Thread-safe offset management for concurrent processing scenarios
/// * Customizable error handling
/// * Message sink support for processed records
/// * Built-in metrics tracking
/// * Graceful shutdown handling
///
/// The offset management features:
///
/// * Thread-safe tracking of offsets for concurrent processing
/// * Ensures only contiguous completed offsets are committed
/// * Commits offsets periodically at a configurable interval
/// * Properly handles consumer rebalancing events
/// * Prevents data loss during parallel processing
/// * Handles non-sequential offset completion safely
///
/// Offset commits belong to an [OffsetManager]: a [KafkaOffsetManager] by default, or the one
/// supplied to the builder. Kafka's auto-commit is always disabled, because it would commit polled
/// offsets before their records finish.
///
/// Example usage:
///
/// ```java
/// final var pipeline = Pipeline.from(JsonFormat.INSTANCE)
///     .toSink(new JsonConsoleSink<>())
///     .build();
///
/// final var consumer = KPipeConsumer.builder()
///     .withProperties(kafkaProps)
///     .withTopic("example-topic")
///     .withPipeline(pipeline)
///     .withRetry(3, Duration.ofSeconds(1))
///     .build();
///
/// consumer.start();
/// consumer.awaitShutdown();   // blocks until close() completes
/// ```
///
public class KPipeConsumer implements AutoCloseable {

  /// How often the consumer reads its lag.
  static final Duration LAG_SAMPLE_INTERVAL = Duration.ofSeconds(1);
  /// The most a lag reading waits for a paused partition's end offset.
  static final Duration PAUSED_LAG_TIMEOUT = Duration.ofMillis(100);

  private static final Logger LOGGER = System.getLogger(KPipeConsumer.class.getName());

  private final Queue<ConsumerCommand> commandQueue;
  private final Consumer<byte[], byte[]> kafkaConsumer;
  private final Set<String> topics;
  private final Duration pollTimeout;
  /// The consumer thread, set by that thread before it does anything else, and by [#start] once the
  /// thread is started, so that a [#close] after `start()` always finds it. Whoever changes
  /// something the thread reads, such as the state, writes the change first and then reads this
  /// field. Either the field is set and the thread can be woken, or the thread has yet to run and
  /// sees the change.
  private volatile Thread consumerThread;
  /// The thread running [#start], until the consumer thread takes over or the start is abandoned.
  private volatile Thread startingThread;
  private final Duration waitForMessagesTimeout;
  private final Duration threadTerminationTimeout;
  private final OffsetManager offsetManager;
  private final ConsumerRebalanceListener rebalanceListener;
  private final AtomicReference<ConsumerState> state = new AtomicReference<>(ConsumerState.CREATED);
  /// Guards [#releaseConstructedResources] so it runs exactly once no matter which path ends
  /// the consumer: external `close()`, the never-started fast path, or the consumer thread
  /// terminating on its own (uncaught exception / interruption). Without this, a self-
  /// terminating consumer thread would set state=CLOSED and a later `close()` would short-
  /// circuit, leaking the dispatcher / scheduler / offset manager / DLQ producer / batch
  /// wrappers for the JVM's lifetime.
  private final AtomicBoolean resourcesReleased = new AtomicBoolean(false);
  private final ProcessingMode processingMode;
  private final ConsumerCounters counters = new ConsumerCounters();
  private final GuardedMetricsExporter exporter;
  private final String consumerGroup;
  /// Owns the per-mode dispatch strategy and the in-flight counter for non-sequential modes.
  /// Constructed once in the consumer constructor from [#processingMode]; closed in `close()`
  /// before `offsetManager.close()` so any in-flight records get their offsets marked before
  /// the manager flushes its final commit.
  private final Dispatcher dispatcher;
  /// Composes pause arbitration + backpressure decision + circuit-breaker state machine. The
  /// underlying decision modules ([BackpressureController], [CircuitBreakerController]) remain
  /// public + testable on their own; this controller owns the side-effect choreography and
  /// signals pause transitions through a PauseLifecycleHook that wakes the consumer thread, and
  /// metric events through a HealthMetricsObserver bound to the counters.
  private final ConsumerHealthController healthController;
  private final PollFailures pollFailures;
  /// Topics a poll was denied and that have not been allowed since. Consumer thread only.
  private final Set<String> deniedTopics = new HashSet<>();
  /// Whether the consumer uses Kafka's `consumer` group protocol rather than `classic`.
  private final boolean consumerGroupProtocol;
  /// Chooses the partitions a poll skips when the in-flight limit is nearly reached, or null when
  /// every poll takes whatever the client returns. Consumer thread only.
  private final PartitionBalancer balancer;
  /// Whether this consumer has been assigned a partition since it started. Consumer thread only.
  private boolean everAssigned;

  /// The last step taken to be assigned topics that are allowed again. Consumer thread only.
  private Rejoin rejoin = Rejoin.NONE;

  private enum Rejoin {
    NONE,
    SUBSCRIBED,
    REBALANCED,
  }

  private static final Duration TOPIC_CHECK_TIMEOUT = Duration.ofSeconds(2);
  private static final Duration MAX_PARK = Duration.ofMillis(250);

  private final KPipeProducer<byte[], byte[]> kpipeProducer;

  /// Per-record processing engine: deserialize → operators → sink → mark/DLQ, including the
  /// retry loop, span handling, and the batch-route buffering. The consumer only tracks,
  /// dispatches, and delegates; see [RecordProcessor] for the per-record semantics.
  private final RecordProcessor recordProcessor;

  private final Map<String, BatchPipelineWrapper<?>> batchWrappers;

  // ── Folded-in lifecycle host concerns (former KPipeRunner) ──
  /// Released by `close()` so callers blocked in [#awaitShutdown(Duration)] unblock when the
  /// consumer reaches CLOSED. Initialised once so the latch is stable across reconfiguration.
  private final CountDownLatch shutdownLatch = new CountDownLatch(1);
  /// Writes the metrics log line every [#metricsLogInterval]. Started by `start()` when the
  /// interval is set; interrupted when the consumer closes.
  private volatile Thread metricsLogThread;
  private final Duration metricsLogInterval;
  /// Each assigned partition's last lag reading. Read and written only on the consumer thread.
  private final Map<TopicPartition, Long> partitionLag = new HashMap<>();
  private long nextLagSampleNanos = System.nanoTime();
  /// JVM shutdown hook (when `useShutdownHook=true`); kept so `close()` can remove it explicitly.
  /// Without this, every constructed consumer accumulates a hook in the JVM's shutdown-hook set
  /// for the lifetime of the process — a real leak in hosts that build/close many consumers.
  private volatile Thread shutdownHookThread;
  /// Shared virtual-thread scheduler. Owns batch-pipeline age ticks AND the circuit-breaker
  /// probe timer. Lazily created when either feature is configured; otherwise stays null.
  private final ScheduledExecutorService scheduler;

  /// Represents an error that occurred during record processing. Contains the original record,
  /// the exception that was thrown, and the number of retry attempts made.
  ///
  /// @param record the Kafka record that failed processing
  /// @param exception the exception that occurred during processing; an [UncaughtErrorException]
  ///     when processing threw an `Error`
  /// @param retryCount the number of retry attempts made
  public record ProcessingError(ConsumerRecord<byte[], byte[]> record, Exception exception, int retryCount) {}

  /// A functional interface for handling processing errors.
  @FunctionalInterface
  public interface ErrorHandler extends java.util.function.Consumer<ProcessingError> {}

  /// Creates a new builder for constructing [KPipeConsumer] instances.
  ///
  /// Bytes at the boundary, both sides: keys and values are always `byte[]`. Format SerDe lives
  /// inside the pipeline; key interpretation is the caller's concern in error handlers and sinks.
  /// Kafka keys are nullable, so null-guard the decode:
  /// `record.key() == null ? null : new String(record.key(), UTF_8)`.
  ///
  /// @return a new builder instance
  public static KPipeConsumerBuilder builder() {
    return new KPipeConsumerBuilder();
  }

  /// Creates a consumer from a builder whose `build()` has checked it. Only `build()` turns off
  /// Kafka's auto-commit and installs an offset manager, so callers outside this package have no
  /// other way to create a consumer.
  ///
  /// @param builder the builder containing the consumer configuration
  KPipeConsumer(final KPipeConsumerBuilder builder) {
    // The constructor opens resources in sequence: the Kafka consumer, the dispatcher (PARALLEL
    // owns a virtual-thread executor), an optional built-in DLQ producer, an optional scheduler,
    // the batch wrappers, and a JVM shutdown hook. If any step after the first open throws — e.g.
    // addShutdownHook while the JVM is already shutting down, or a user-supplied
    // metrics/tracer/circuit-breaker whose construction work throws — everything already opened
    // would leak for the JVM lifetime. Wrap construction so any throwable triggers reverse-order
    // cleanup of whatever was opened, then rethrow with cleanup failures suppressed onto it.
    try {
      this.kafkaConsumer =
        builder.consumerProvider != null
          ? builder.consumerProvider.get()
          : new KafkaConsumer<>(Objects.requireNonNull(builder.kafkaProps));
      this.topics = Set.copyOf(Objects.requireNonNull(builder.topics, "Topics must be set"));
      // `build()` sets `topics` to the UNION of regular + batch routes for Kafka subscription, so
      // the homogeneous branch must filter out batch-route topics to avoid replicating the regular
      // pipeline onto a topic that's owned by a batch wrapper.
      final Map<String, Pipeline<?>> pipelines;
      if (builder.pipelinesPerTopic != null) {
        pipelines = builder.pipelinesPerTopic;
      } else if (builder.pipeline != null) {
        final var map = new LinkedHashMap<String, Pipeline<?>>(builder.topics.size());
        for (final var t : builder.topics) if (!builder.batchSpecs.containsKey(t)) map.put(t, builder.pipeline);
        pipelines = Map.copyOf(map);
      } else {
        pipelines = Map.of();
      }
      final var settings = builder.settings;
      this.pollTimeout = settings.pollTimeout();
      this.processingMode = settings.processingMode();
      this.waitForMessagesTimeout = settings.waitForMessagesTimeout();
      this.threadTerminationTimeout =
        settings.threadTerminationTimeout() != null
          ? settings.threadTerminationTimeout()
          : ConsumerDefaults.threadTermination(
              settings.processingMode(),
              builder.kpipeProducer != null || settings.deadLetterTopic() != null
            );
      this.dispatcher = switch (this.processingMode) {
        case SEQUENTIAL -> new SequentialDispatcher();
        case PARALLEL -> new ParallelDispatcher(this::handleParallelRejection, builder.executorTerminationTimeout);
        case KEY_ORDERED -> new KeyOrderedDispatcher(settings.keyOrderedMaxKeys());
      };
      this.offsetManager =
        builder.offsetManager != null
          ? builder.offsetManager
          : builder.offsetManagerProvider != null
            ? builder.offsetManagerProvider.apply(this.kafkaConsumer)
            : null;
      if (this.offsetManager instanceof KafkaOffsetManager manager) manager.observeCommits(counters.commitObserver());
      this.commandQueue = builder.commandQueue != null ? builder.commandQueue : new ConcurrentLinkedQueue<>();
      this.rebalanceListener =
        builder.rebalanceListener != null
          ? builder.rebalanceListener
          : (this.offsetManager != null ? this.offsetManager.createRebalanceListener() : null);

      final var bp = new BackpressureController(
        settings.backpressureHigh(),
        settings.backpressureLow(),
        this::inFlight
      );

      final var tracer = settings.tracer();

      final var deadLetterTopic = settings.deadLetterTopic();
      this.kpipeProducer =
        builder.kpipeProducer != null
          ? builder.kpipeProducer
          : deadLetterTopic != null
            ? KPipeProducer.<byte[], byte[]>builder().withProperties(builder.kafkaProps).build()
            : null;

      final var needScheduler = !builder.batchSpecs.isEmpty() || settings.circuitBreaker() != null;
      if (needScheduler) {
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
          final var t = Thread.ofVirtual().unstarted(r);
          t.setName("kpipe-scheduler");
          return t;
        });
      } else {
        this.scheduler = null;
      }

      this.metricsLogInterval = settings.metricsLogInterval();
      if (settings.shutdownHook()) {
        this.shutdownHookThread = new Thread(this::close, "kpipe-shutdown-hook");
        Runtime.getRuntime().addShutdownHook(this.shutdownHookThread);
      }

      if (!settings.explicitlySet().contains(ConsumerSettings.Setting.BACKPRESSURE)) {
        LOGGER.log(
          Level.INFO,
          "No backpressure configured, using the default watermarks (high={0}, low={1})",
          bp.highWatermark(),
          bp.lowWatermark()
        );
      }

      this.exporter = new GuardedMetricsExporter(settings.metricsExporter());
      this.consumerGroup = builder.kafkaProps.getProperty("group.id");

      this.pollFailures = new PollFailures(
        builder.pollFailureClock,
        Duration.ofMillis(numberOr(300_000, ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, builder.kafkaProps))
      );
      this.consumerGroupProtocol = "consumer".equalsIgnoreCase(
        String.valueOf(builder.kafkaProps.get(ConsumerConfig.GROUP_PROTOCOL_CONFIG))
      );
      // On the `consumer` protocol each lag reading waits for the client's network thread, and the
      // assignment can change between two calls, so pausing a partition can throw. Only the
      // properties tell which protocol a supplied consumer uses, so there they have to say so.
      final var classicProtocol =
        builder.consumerProvider == null
          ? !consumerGroupProtocol
          : "classic".equalsIgnoreCase(builder.kafkaProps.getProperty(ConsumerConfig.GROUP_PROTOCOL_CONFIG));
      this.balancer =
        processingMode == ProcessingMode.KEY_ORDERED && classicProtocol
          ? new PartitionBalancer(
              (int) numberOr(500, ConsumerConfig.MAX_POLL_RECORDS_CONFIG, builder.kafkaProps),
              settings.backpressureHigh(),
              this::inFlight,
              this::wakeIfBackpressureDrained
            )
          : null;
      this.healthController = new ConsumerHealthController(
        bp,
        settings.circuitBreaker(),
        this.scheduler,
        new ConsumerHealthController.PauseLifecycleHook() {
          @Override
          public void onPause() {
            wakeConsumerThread();
          }

          @Override
          public void onResume() {
            wakeConsumerThread();
          }

          @Override
          public void onProbeFinished() {
            wakeConsumerThread();
          }
        },
        new ConsumerHealthController.HealthMetricsObserver() {
          @Override
          public void onBackpressurePause() {
            counters.backpressurePaused();
          }

          @Override
          public void onBackpressureRelease() {
            counters.backpressureResumed();
          }

          @Override
          public void onCircuitBreakerStateChange(final CircuitBreakerState state) {
            counters.circuitBreakerChanged(state);
          }
        }
      );

      // The processing engine owns the per-record unit (retries, span handling, DLQ-or-mark,
      // batch buffering) and creates the batch wrappers so their flush callbacks live next to
      // the per-record error path they mirror. The consumer keeps the wrapper map for
      // start/drain/in-flight bookkeeping.
      this.recordProcessor = new RecordProcessor(
        pipelines,
        builder.batchSpecs.values(),
        this.scheduler,
        this.offsetManager,
        this.healthController,
        exporter,
        this.counters,
        settings.attemptFailedObserver(),
        settings.errorHandler(),
        deadLetterTopic,
        this.kpipeProducer,
        tracer,
        consumerGroup,
        settings.maxRetries(),
        settings.retryBackoff(),
        this::isRunning,
        this::wakeIfBackpressureDrained
      );
      this.batchWrappers = recordProcessor.batchWrappers();
    } catch (final Throwable t) {
      closePartiallyConstructed(t);
      throw t;
    }
  }

  /// Closes whatever the constructor managed to open before a later init step threw, in reverse
  /// of the open order — shutdown hook, scheduler, producer, batch wrappers, dispatcher, Kafka
  /// consumer. Each field is read off `this` (a partially-constructed instance leaves the
  /// not-yet-assigned ones at their default `null`), so every step is null-guarded. Cleanup
  /// failures are suppressed onto the original throwable rather than masking it. Mirrors the
  /// ownership rules of `releaseConstructedResources` / the consumer-thread teardown: the Kafka
  /// consumer and the DLQ producer are closed regardless of whether they were supplied or built
  /// internally, because once handed to the consumer they are consumer-owned.
  ///
  /// Reading the `final` fields here is legal precisely because this runs in a *separate method*,
  /// not inline in the constructor — definite-assignment analysis only guards in-constructor reads,
  /// so a blank-final that the constructor never reached simply reads its default `null`. Don't
  /// "fix" the apparent unassigned-final read by dropping `final`; the null-guard is the contract.
  private void closePartiallyConstructed(final Throwable original) {
    if (shutdownHookThread != null) {
      try {
        Runtime.getRuntime().removeShutdownHook(shutdownHookThread);
      } catch (final IllegalStateException e) {
        // JVM already shutting down — nothing to remove. Ignore.
      } catch (final RuntimeException e) {
        original.addSuppressed(e);
      } finally {
        shutdownHookThread = null;
      }
    }
    if (scheduler != null) {
      try {
        scheduler.shutdownNow();
      } catch (final RuntimeException e) {
        original.addSuppressed(e);
      }
    }
    if (kpipeProducer != null) {
      try {
        kpipeProducer.close(ConsumerDefaults.PRODUCER_CLOSE);
      } catch (final Exception e) {
        original.addSuppressed(e);
      }
    }
    if (batchWrappers != null) {
      for (final var wrapper : batchWrappers.values()) {
        try {
          wrapper.close();
        } catch (final Exception e) {
          original.addSuppressed(e);
        }
      }
    }
    if (dispatcher != null) {
      try {
        dispatcher.close();
      } catch (final Exception e) {
        original.addSuppressed(e);
      }
    }
    if (kafkaConsumer != null) {
      try {
        kafkaConsumer.close(CloseOptions.timeout(ConsumerDefaults.KAFKA_CLIENT_CLOSE));
      } catch (final Exception e) {
        original.addSuppressed(e);
      }
    }
  }

  /// Blocks until every record handed to the dispatcher has finished, `timeout` elapses, or the
  /// calling thread is interrupted. Records buffered for a batch flush are not waited for: they
  /// flush when their batch policy fires or when the consumer closes. [#metrics()]'s `inFlight`
  /// counts both kinds.
  ///
  /// @param timeout maximum time to wait
  /// @return `true` if the dispatcher went idle in time, else `false`
  public boolean awaitDispatchIdle(final Duration timeout) {
    if (dispatcher.drainableCount() == 0) return true;
    final var deadline = System.nanoTime() + timeout.toNanos();
    final var pollNanos = Math.min(timeout.toNanos() / 10, Duration.ofMillis(500).toNanos());
    final var pollMs = Math.max(1, pollNanos / 1_000_000);
    try {
      while (System.nanoTime() < deadline) {
        if (dispatcher.drainableCount() == 0) return true;
        //noinspection BusyWait — deadline-bounded drain poll, not a spin
        Thread.sleep(pollMs);
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
    return dispatcher.drainableCount() == 0;
  }

  /// Runs on the consumer thread, at the top of its `finally`, before any teardown. The poll
  /// loop exits the moment `state` becomes CLOSING, so without this the finally would tear the
  /// dispatcher + offset manager down while in-flight workers are still finishing. We keep
  /// pumping the command queue (so any pending `CommitOffsets` triggered by the scheduler land on
  /// the still-open Kafka consumer) and wait for the dispatcher's pending work to settle, bounded
  /// by `waitForMessagesTimeout`. An interrupt ends the wait, because an interrupted thread does
  /// not park and would spin. Finishing workers mark their offsets directly on the thread-safe
  /// `OffsetManager`, so those don't need the command queue. A final
  /// `processCommands()` flushes anything the last workers enqueued. Only the consumer thread may
  /// touch the Kafka consumer, so this must run here, not on the close() thread. Waits on
  /// `dispatcher.drainableCount()`; buffered batch records are flushed by each
  /// `BatchPipelineWrapper.close()` in `releaseConstructedResources()` right after this returns.
  private void drainInFlightBeforeTeardown() {
    if (waitForMessagesTimeout.toMillis() > 0) {
      final var deadline = System.nanoTime() + waitForMessagesTimeout.toNanos();
      while (
        dispatcher.drainableCount() > 0 && System.nanoTime() < deadline && !Thread.currentThread().isInterrupted()
      ) {
        processCommands();
        LockSupport.parkNanos(Duration.ofMillis(5).toNanos());
      }
    }
    processCommands();
  }

  /// Blocks indefinitely until [#close()] returns. Use [#awaitShutdown(Duration)] for a bounded
  /// wait that returns a `boolean` instead of throwing.
  ///
  /// @throws InterruptedException if the calling thread is interrupted while waiting; the
  ///     interrupt flag is restored before throwing
  public void awaitShutdown() throws InterruptedException {
    try {
      shutdownLatch.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    }
  }

  /// Blocks up to `timeout` for [#close()] to finish.
  ///
  /// @param timeout maximum time to wait
  /// @return `true` if shutdown completed within `timeout`, `false` on timeout or interruption
  public boolean awaitShutdown(final Duration timeout) {
    Objects.requireNonNull(timeout, "timeout cannot be null");
    try {
      return shutdownLatch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /// Shuts down with a drain budget chosen at shutdown time, for a signal handler that knows how
  /// much time it has left. Pauses, waits up to `timeout` for dispatched records to finish, then
  /// closes. Close waits up to the builder's `waitForMessagesTimeout` again for any still
  /// dispatched, then flushes the records buffered for batches.
  ///
  /// @param timeout maximum time to wait for dispatched records to finish before closing
  /// @return `true` if the consumer is closed and nothing is left in flight, buffered batch
  ///     records included; `false` if records remained when shutdown forced through, or if a
  ///     consumer that was still starting could not close in time
  public boolean shutdownGracefully(final Duration timeout) {
    Objects.requireNonNull(timeout, "timeout cannot be null");
    // Snapshot state once. CLOSED → nothing to drain, already done.
    // CLOSING → another caller is mid-shutdown; await their completion and report the drain
    // they observed rather than calling pause()/close() on an already-shutting consumer.
    final var snapshot = state.get();
    if (snapshot == ConsumerState.CLOSED) return true;
    if (snapshot == ConsumerState.CLOSING) return awaitShutdown(timeout) && inFlight() == 0;
    pause();
    final var idle = awaitDispatchIdle(timeout);
    close();
    return idle && inFlight() == 0 && shutdownLatch.getCount() == 0;
  }

  /// Starts the thread that logs a metrics line every [#metricsLogInterval], when one is set.
  /// It is a virtual thread, so it never keeps the JVM alive.
  private void startMetricsLogThread() {
    if (metricsLogInterval == null) return;
    metricsLogThread = Thread.ofVirtual()
      .name("kpipe-metrics-log")
      .start(() -> {
        try {
          while (state.get() != ConsumerState.CLOSED) {
            Thread.sleep(metricsLogInterval);
            if (state.get() == ConsumerState.RUNNING) logMetrics();
          }
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
  }

  /// Stops the metrics log thread, if it runs.
  private void stopMetricsLogThread() {
    final var t = metricsLogThread;
    if (t == null) return;
    t.interrupt();
    try {
      t.join(Duration.ofSeconds(1));
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void logMetrics() {
    try {
      MetricsLog.LOGGER.log(
        Level.INFO,
        MetricsLog.line(topics, consumerGroup, metrics(), healthController.circuitBreakerState())
      );
    } catch (final RuntimeException e) {
      LOGGER.log(Level.WARNING, "Could not log the consumer's metrics", e);
    }
  }

  /// Starts the consumer thread and begins consuming messages from the configured topic. The
  /// consumer will poll for records and process them asynchronously in virtual threads. Starting a
  /// consumer that already runs does nothing.
  ///
  /// When starting fails, the consumer closes and the failure is thrown. It cannot be started
  /// again. The same happens, without a failure, when [#close] is called while this method runs.
  ///
  /// This thread owns everything it starts until the consumer thread runs. A `close()` before then
  /// releases nothing itself, because this method would go on and create more. It changes the
  /// state, and this method then takes down what it has started.
  ///
  /// @throws IllegalStateException if the consumer was closed
  public void start() {
    if (state.get() == ConsumerState.CLOSED) throw new IllegalStateException("Cannot restart a closed consumer");
    if (!state.compareAndSet(ConsumerState.CREATED, ConsumerState.RUNNING)) return;
    startingThread = Thread.currentThread();
    GraalCompilerWarning.logOnce();
    try {
      startParts();
      final var thread = consumerThread();
      if (isRunning()) {
        // From here on the consumer thread owns the teardown: it ends as soon as the state changes.
        startThread(thread);
        consumerThread = thread;
      } else {
        abandonStart();
      }
    } catch (final Throwable e) {
      try {
        // Starting the thread is the last step that can fail, so no consumer thread runs here.
        abandonStart();
      } catch (final Throwable suppressed) {
        e.addSuppressed(suppressed);
      }
      throw e;
    } finally {
      startingThread = null;
    }
    if (isRunning()) LOGGER.log(Level.INFO, "Consumer started for topics {0}", topics);
  }

  /// Test seam: a test overrides it to let the consumer thread run while [#start] has yet to
  /// return.
  void startThread(final Thread thread) {
    thread.start();
  }

  /// Takes down what [#start] has started, when no consumer thread will.
  private void abandonStart() {
    transitionToClosing();
    try {
      releaseConstructedResources();
    } finally {
      closeKafkaConsumerQuietly();
      state.set(ConsumerState.CLOSED);
      shutdownLatch.countDown();
    }
  }

  private void startParts() {
    exporter.start(metricsSource());
    if (offsetManager != null) offsetManager.start();
    batchWrappers.values().forEach(BatchPipelineWrapper::start);
    subscribe();
    startMetricsLogThread();
  }

  /// The thread that polls and, once the consumer closes, releases every resource. Not started.
  private Thread consumerThread() {
    final var threadLabel = topics.size() == 1 ? topics.iterator().next() : "topics-%d".formatted(topics.size());
    return Thread.ofVirtual()
      .name("kafka-consumer-%s-%s".formatted(threadLabel, UUID.randomUUID().toString().substring(0, 8)))
      .uncaughtExceptionHandler((t, e) -> LOGGER.log(Level.ERROR, "Uncaught exception in thread " + t.getName(), e))
      .unstarted(() -> {
        consumerThread = Thread.currentThread();
        try {
          while (isRunning()) {
            processCommands();
            healthController.tickBackpressure();
            flushBatchesTheConsumerWaitsFor();
            if (!isRunning()) break;
            // Flush whatever arrived during the tick, such as a Close, before the poll.
            processCommands();
            // Recheck after this flush too, not only after the one at the top of
            // the loop. A Close drained just above sets CLOSING, and an unpaused
            // consumer meets no other check between here and the poll.
            if (!isRunning()) break;
            // Kafka's pause state follows the pause sources, applied here on every pass
            // and nowhere else, so no ordering of pause() and resume() calls on other
            // threads can leave Kafka paused with no source holding a pause, or the
            // reverse. Pause state is per partition and does not survive a revoke/assign
            // cycle, so the full assignment is paused each time; `pausingOnAssign` covers
            // partitions assigned inside the poll below. An open circuit breaker, or one
            // that waits for a probe, has nothing to fetch either and pauses them too.
            final var awaitingProbe = healthController.awaitingProbe();
            final var paused = awaitingProbe || healthController.holdsFetching();
            if (paused) {
              // `Thread.interrupted()` clears the flag, so it stays on this path
              // alone: running it every iteration would consume an interrupt only
              // the paused path acts on. The `isRunning()` arm catches a close()
              // landing between the recheck above and this line.
              if (!isRunning() || Thread.interrupted()) break;
              whileAssigned(kafkaConsumer, () -> kafkaConsumer.pause(kafkaConsumer.assignment()));
            } else if (!kafkaConsumer.paused().isEmpty()) {
              whileAssigned(kafkaConsumer, () -> kafkaConsumer.resume(kafkaConsumer.paused()));
            }

            // Paused or not, keep calling poll(). With every partition paused the fetch
            // returns nothing, but the call keeps the group membership alive — a consumer
            // that stops polling is evicted after max.poll.interval.ms, triggering a
            // silent rebalance — and bounds each iteration to `pollTimeout`, so the
            // `tickBackpressure` above re-evaluates the pause condition on a fixed
            // cadence. A partition assigned during this poll is paused by
            // `pausingOnAssign` before it is fetched. Records that arrive while paused
            // anyway have already advanced the position, so dropping them would lose
            // data; `processRecords` dispatches them, or moves the position back.
            final ConsumerRecords<byte[], byte[]> records;
            if (awaitingProbe || healthController.heldByBackpressure()) records = pollAfterWait();
            else if (paused) records = pollRecords(pollTimeout);
            else records = pollEvenly();
            sampleLag();
            if (records != null && !records.isEmpty()) processRecords(records);
          }
        } catch (final InterruptException e) {
          // From a pause, a resume or a seek, which can wait for the client's network thread.
          stopOnInterrupt();
        } catch (final Exception e) {
          if (isRunning()) LOGGER.log(Level.WARNING, "Error in consumer thread", e);
        } finally {
          // A loop that ends by failing or by an interrupt is shutting down from here on,
          // so `health().running()` turns false while it tears down.
          transitionToClosing();
          // Drain in-flight work + commands before teardown (see method docs).
          drainInFlightBeforeTeardown();
          try {
            // Release ctor resources before closing the consumer (see method docs).
            releaseConstructedResources();
          } finally {
            // Closing leaves the consumer group. On an interrupted thread Kafka cuts the
            // close short, and the group waits out the session timeout to rebalance.
            final var interruptedBeforeClose = Thread.interrupted();
            try {
              kafkaConsumer.close(CloseOptions.timeout(ConsumerDefaults.KAFKA_CLIENT_CLOSE));
              LOGGER.log(Level.INFO, "Consumer closed for topics {0}", topics);
            } catch (final Exception e) {
              LOGGER.log(Level.WARNING, "Error closing Kafka consumer", e);
            } finally {
              if (interruptedBeforeClose) Thread.currentThread().interrupt();
              state.set(ConsumerState.CLOSED);
              shutdownLatch.countDown();
            }
          }
        }
      });
  }

  /// Pauses consumption from the topic. Any in-flight messages will continue processing, but no new
  /// messages will be consumed until [#resume()] is called.
  ///
  /// While paused the consumer thread keeps calling `poll()` with every partition paused: the
  /// polls fetch nothing but retain the group membership, so a long pause does not trigger a
  /// `max.poll.interval.ms` eviction and the resulting rebalance.
  ///
  /// Callable before [#start()]: the consumer then starts paused. Idempotent.
  public void pause() {
    if (healthController.requestPause(PauseSource.MANUAL)) wakeConsumerThread();
  }

  /// Wraps the rebalance listener so a partition assigned while the consumer is paused is paused
  /// before the poll that assigned it fetches from it. Kafka keeps pause state per partition and
  /// forgets it on revoke, so without this a paused consumer, or one paused before [#start()],
  /// would fetch from every newly assigned partition. The callbacks run on the consumer thread
  /// inside `poll`, the one thread allowed to touch the Kafka consumer.
  ///
  /// @param delegate the configured listener, or null when there is none
  /// @param paused   whether nothing may be fetched now
  /// @param kafka    the Kafka consumer whose new partitions are paused
  /// @return a listener that runs `delegate` first, then pauses new partitions while paused
  static ConsumerRebalanceListener pausingOnAssign(
    final ConsumerRebalanceListener delegate,
    final BooleanSupplier paused,
    final Consumer<?, ?> kafka
  ) {
    return new ConsumerRebalanceListener() {
      @Override
      public void onPartitionsRevoked(final Collection<TopicPartition> partitions) {
        if (delegate != null) delegate.onPartitionsRevoked(partitions);
      }

      @Override
      public void onPartitionsAssigned(final Collection<TopicPartition> partitions) {
        if (delegate != null) delegate.onPartitionsAssigned(partitions);
        if (!paused.getAsBoolean()) return;
        whileAssigned(kafka, () -> kafka.pause(partitions.stream().filter(kafka.assignment()::contains).toList()));
      }

      @Override
      public void onPartitionsLost(final Collection<TopicPartition> partitions) {
        if (delegate != null) delegate.onPartitionsLost(partitions);
      }
    };
  }

  /// Pauses or resumes partitions that may stop being assigned meanwhile. On the consumer group
  /// protocol the Kafka client drops the assignment on a thread of its own when it loses its
  /// membership in the group, so a partition can be gone between reading it and changing it. The
  /// client then throws and leaves the partitions after it unchanged, so `change` runs again. The
  /// assignment only grows inside `poll`, so it cannot do so forever.
  ///
  /// @param kafka  the Kafka consumer the partitions are assigned to
  /// @param change reads the partitions and pauses or resumes them
  /// @throws IllegalStateException if `change` threw it and no partition was taken away
  private static void whileAssigned(final Consumer<?, ?> kafka, final Runnable change) {
    while (true) {
      final var before = kafka.assignment();
      try {
        change.run();
        return;
      } catch (final IllegalStateException e) {
        if (kafka.assignment().containsAll(before)) throw e;
      }
    }
  }

  /// Tracks `record` with the offset manager. A manager that throws, an `Error` included, is
  /// logged and the record is still processed; its offset is then not tracked, so a custom
  /// manager's commit point decides what happens to it. Only the JVM's own failures pass through.
  private void trackOffset(final ConsumerRecord<byte[], byte[]> record) {
    try {
      offsetManager.trackOffset(record);
    } catch (final Throwable e) {
      // Anything escaping here, an undeclared checked exception included, would end the poll loop.
      if (UncaughtErrorException.isJvmFailure(e)) throw e;
      LOGGER.log(Level.ERROR, "OffsetManager.trackOffset threw for " + RecordProcessor.position(record), e);
    }
  }

  /// Wakes the consumer thread when it is parked waiting for in-flight records, so its next pass
  /// applies a pause change at once. A pause requested before [#start()] is held by its source,
  /// and `pausingOnAssign` pauses the partitions as they are assigned, so the consumer starts
  /// paused.
  private void wakeConsumerThread() {
    LockSupport.unpark(consumerThread);
  }

  /// Drains the command queue on the consumer thread. Commands are the only mechanism by which
  /// off-thread callers can ask Kafka APIs (`commitSync`) or the
  /// [OffsetManager] to mutate state — serializing them here keeps those calls single-threaded
  /// without locks.
  ///
  /// Recognized commands:
  ///
  /// * `Close` — flips the consumer to `CLOSING`
  /// * `CommitOffsets` — invokes the command's offsets supplier (execution-time frontier, see
  ///   [CommitExecutor]), runs `kafkaConsumer.commitSync`, completes the outcome future
  ///
  /// Offset tracking + per-record marking do NOT go through this queue — they call `OffsetManager`
  /// directly from whichever thread finishes processing (the manager is already thread-safe).
  ///
  /// Commands are processed in submission order. Per-command exceptions are logged at ERROR and
  /// swallowed so a malformed command cannot halt subsequent ones.
  void processCommands() {
    ConsumerCommand command;

    while ((command = commandQueue.poll()) != null) {
      try {
        switch (command) {
          case ConsumerCommand.Close _ -> {
            state.set(ConsumerState.CLOSING);
            LOGGER.log(Level.INFO, "Consumer shutdown initiated for topics {0}", topics);
          }
          case ConsumerCommand.CommitOffsets cmd -> {
            // The supplier reads the submitter's commit frontier NOW, on this thread — after any
            // rebalance callback that already ran inside poll(). A request queued before a revoke
            // therefore never sees the revoked partitions (their ledger state is cleared), which
            // is what makes queued commits rebalance-safe without rewriting queue payloads.
            var success = false;
            try {
              final var offsets = cmd.offsets().get();
              if (!offsets.isEmpty()) kafkaConsumer.commitSync(offsets);
              success = true;
            } catch (final Exception e) {
              LOGGER.log(Level.WARNING, "Failed to commit offsets", e);
            }
            cmd.outcome().complete(success);
          }
        }
      } catch (final Exception e) {
        LOGGER.log(Level.ERROR, "Error processing consumer command: " + command, e);
      }
    }
  }

  /// Resumes consumption from the topic after being paused.
  ///
  /// This method is idempotent - calling it multiple times has no additional effect.
  ///
  /// @throws IllegalStateException if the consumer has been closed
  public void resume() {
    if (state.get() == ConsumerState.CLOSED) throw new IllegalStateException("Cannot resume a closed consumer");
    if (healthController.releasePause(PauseSource.MANUAL)) wakeConsumerThread();
  }

  /// Whether any source holds a pause: a [#pause()] call, backpressure, or an open circuit
  /// breaker. [#health()] names the sources.
  ///
  /// @return `true` if the consumer is paused, `false` otherwise
  public boolean isPaused() {
    return healthController.isPaused();
  }

  /// The consumer's counters now: records received, processed, filtered and failed, in total
  /// and per topic, plus in-flight records, backpressure and circuit breaker figures.
  ///
  /// @return a snapshot of the counters
  public MetricsSnapshot metrics() {
    return counters.snapshot(inFlight());
  }

  private MetricsSource metricsSource() {
    return new MetricsSource() {
      @Override
      public String consumerGroup() {
        return consumerGroup;
      }

      @Override
      public MetricsSnapshot metrics() {
        return KPipeConsumer.this.metrics();
      }

      @Override
      public HealthSnapshot health() {
        return KPipeConsumer.this.health();
      }
    };
  }

  /// Snapshot of the top `n` keys by current queue depth in the underlying dispatcher,
  /// ordered deepest-first. Returns an empty list for SEQUENTIAL and PARALLEL modes (no
  /// per-key structure); only [ProcessingMode#KEY_ORDERED] populates this. Intended for
  /// ad-hoc diagnostics — heap-dump replacement, REPL inspection, JMX panels — not for
  /// continuous metric emission, since per-key cardinality is unbounded.
  ///
  /// @param n maximum number of entries to return (must be positive)
  /// @return ordered list of `(key, queueDepth)` entries; never null, may be empty
  public List<Map.Entry<byte[], Integer>> topKeyQueueDepths(final int n) {
    return dispatcher.topKeyQueueDepths(n);
  }

  /// Returns the rebalance listener for this consumer.
  ///
  /// @return the rebalance listener for this consumer
  public ConsumerRebalanceListener getRebalanceListener() {
    return rebalanceListener;
  }

  /// Whether the consumer has started and is not shutting down. A paused consumer is running.
  ///
  /// @return `true` if the consumer is running, `false` before [#start()] and once shutdown
  ///     begins
  public boolean isRunning() {
    return state.get() == ConsumerState.RUNNING;
  }

  /// Whether `close()` has begun or finished. Not the same as `!isRunning()`, which is also true
  /// before `start()`.
  private boolean closingStarted() {
    final var s = state.get();
    return s == ConsumerState.CLOSING || s == ConsumerState.CLOSED;
  }

  /// The consumer's health now: whether it runs, which sources hold a pause, the circuit breaker's
  /// state and whether its polls keep failing, each read once. [#isRunning()] stays true while an
  /// open breaker or failing polls have halted consumption; [HealthSnapshot#healthy()] does not.
  ///
  /// @return an immutable snapshot of this consumer's health
  public HealthSnapshot health() {
    return new HealthSnapshot(
      isRunning(),
      healthController.pauseSources(),
      healthController.circuitBreakerState(),
      pollFailures.persistent()
    );
  }

  /// Atomically transitions from RUNNING to CLOSING. Uses a single-read CAS to avoid the
  /// double-CAS window.
  ///
  /// The dispatcher is told first. A record that is interrupted once the state is CLOSING stays
  /// unmarked, and its worker holds back the later records of its key only when it knows that the
  /// consumer is closing.
  ///
  /// @return true if the transition succeeded, false if the state was not active
  private boolean transitionToClosing() {
    dispatcher.signalShutdown();
    return tryTransitionToClosing(state);
  }

  /// The failures in the circuit breaker's window. Package-private for the tests that assert how
  /// many failures one record adds.
  long circuitBreakerFailures() {
    return healthController.circuitBreakerFailures();
  }

  /// The single-read compare-and-set that backs [#transitionToClosing], lifted to a static method
  /// over the supplied reference so the exact discipline (read once into a local, verify the state
  /// is active, then CAS to CLOSING) can be exercised under Fray without constructing a full
  /// consumer. Two threads racing this must yield exactly one winner; the loser sees CLOSING and
  /// returns false. Package-private for that test only.
  ///
  /// @param state the lifecycle state reference to transition
  /// @return true if this call performed the transition, false if the state was not active or
  ///         another thread won the CAS
  static boolean tryTransitionToClosing(final AtomicReference<ConsumerState> state) {
    final var current = state.get();
    if (current != ConsumerState.RUNNING) return false;
    return state.compareAndSet(current, ConsumerState.CLOSING);
  }

  /// Closes this consumer, stopping message consumption and processing.
  ///
  /// Four terminal paths converge on the same final state (`CLOSED`, latch released, all
  /// resources freed):
  ///
  /// 1. **Never-started fast path.** CREATED → CLOSED via [#closeNeverStarted]: release every
  ///    constructor-created resource, close the Kafka consumer directly, count down the latch.
  /// 2. **Normal shutdown.** Transition to CLOSING, then [#initiateShutdown] (signal the offset
  ///    manager, stop the metrics log thread, queue Close, drain in-flight),
  ///    then [#waitForConsumerThreadToJoin] (wakeup + unpark + join). If the thread joined cleanly,
  ///    [#finalizeAfterThreadJoined] runs the (idempotent) release + state=CLOSED + countDown as
  ///    a safety net — the consumer thread's own finally has already done the work in the common
  ///    case.
  /// 3. **Join-timeout escape.** The consumer thread is still alive after
  ///    `threadTerminationTimeout` (e.g. SEQUENTIAL mode stuck in a hung pipeline). Interrupt
  ///    and return — tearing down resources here would race a live thread that still holds the
  ///    offset manager / producer. The thread's own finally handles the final transition when
  ///    it eventually exits.
  ///
  /// 4. **Abandoned start.** [#start] has not started the consumer thread yet. It owns what it has
  ///    created so far and takes it down itself in [#abandonStart]. This method only waits for it,
  ///    and only for `threadTerminationTimeout`, because no record is in flight. Called by code
  ///    that `start()` runs, on its thread, it returns at once.
  ///
  /// The consumer thread's own finally (in [#consumerThread()]) mirrors path 2's teardown when it
  /// self-terminates (uncaught throw, internal error). All terminal paths CAS-guard
  /// [#releaseConstructedResources] so resources are freed exactly once regardless of which
  /// path runs first.
  ///
  /// A `close()` that finds a shutdown already under way waits for it to finish. Call it from
  /// outside the pipeline: called from a record, sink or callback thread, it waits for a teardown
  /// that is itself waiting for that thread, until the drain and thread-termination budgets run
  /// out.
  ///
  /// Idempotent — calling it multiple times has no additional effect.
  @Override
  public void close() {
    if (state.compareAndSet(ConsumerState.CREATED, ConsumerState.CLOSED)) {
      closeNeverStarted();
      return;
    }
    if (!transitionToClosing() || consumerThread == null) {
      awaitTeardownInProgress();
      return;
    }

    initiateShutdown();
    if (!waitForConsumerThreadToJoin()) return;
    finalizeAfterThreadJoined();
  }

  /// A [#close] that leaves the teardown to another thread, because another caller is closing the
  /// consumer, its poll loop failed, or it is still starting, waits for that teardown to finish, so
  /// `close()` still returns with resources released. The wait is bounded by the drain and
  /// thread-termination budgets, or by the latter alone while the consumer is starting: it has
  /// nothing to drain, and a start that runs the caller's code may never return. On the thread
  /// that does the teardown it returns at once.
  private void awaitTeardownInProgress() {
    final var current = Thread.currentThread();
    if (state.get() != ConsumerState.CLOSING || consumerThread == current || startingThread == current) return;
    final var starting = startingThread != null;
    final var budget = starting ? threadTerminationTimeout : waitForMessagesTimeout.plus(threadTerminationTimeout);
    try {
      if (shutdownLatch.await(budget.toMillis(), TimeUnit.MILLISECONDS)) return;
      if (starting) LOGGER.log(
        Level.WARNING,
        "start() has not returned {0}ms after the consumer was closed; it releases the resources when it does",
        budget.toMillis()
      );
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /// Path 1 of [#close]: the consumer was built but never started, so the consumer thread that
  /// normally closes `kafkaConsumer` in its finally never ran. Release every constructor-created
  /// resource, close the Kafka consumer directly, and unblock [#awaitShutdown] callers.
  private void closeNeverStarted() {
    releaseConstructedResources();
    closeKafkaConsumerQuietly();
    shutdownLatch.countDown();
  }

  /// Signal the offset manager, stop the metrics log thread, ask the consumer loop to halt, and let
  /// any in-flight records drain before we start waking and joining the consumer thread.
  ///
  /// No pause command needed: CLOSING already halts the poll loop ([#isRunning] is false), and
  /// the subsequent `wakeup`/`unpark` in [#waitForConsumerThreadToJoin] breaks any in-progress
  /// poll. The Close command exists for logging + symmetry; the actual halt signal is the state
  /// transition done by [#transitionToClosing], which also signals the dispatcher. That signal is a
  /// no-op for SEQUENTIAL/PARALLEL; KEY_ORDERED uses it to break out of its saturation yield-loop,
  /// so the consumer thread can drop its pending count and let `close()` proceed promptly instead
  /// of spinning past `threadTerminationTimeout`.
  private void initiateShutdown() {
    signalOffsetManager();
    stopMetricsLogThread();
    commandQueue.offer(new ConsumerCommand.Close());
    if (waitForMessagesTimeout.toMillis() > 0 && dispatcher.drainableCount() > 0) {
      LOGGER.log(Level.INFO, "Waiting for {0} dispatched records to complete", dispatcher.drainableCount());
      awaitDispatchIdle(waitForMessagesTimeout);
    }
  }

  /// A manager that throws here must not keep the consumer thread from being woken and joined.
  private void signalOffsetManager() {
    try {
      if (offsetManager != null) offsetManager.signalClosing();
    } catch (final Exception e) {
      LOGGER.log(Level.WARNING, "OffsetManager.signalClosing threw", e);
    }
  }

  /// Ends a poll or a wait the consumer thread is in, so that it sees a changed state at once.
  private void wakePollLoop(final Thread thread) {
    try {
      if (kafkaConsumer != null) kafkaConsumer.wakeup();
    } catch (final Exception e) {
      LOGGER.log(Level.WARNING, "Error during wakeup", e);
    }
    if (thread != null) LockSupport.unpark(thread);
  }

  /// Wakes the consumer thread and joins it within `threadTerminationTimeout`.
  ///
  /// @return `true` if the thread terminated; `false` if the join timed out and the thread is
  ///     still alive — caller must NOT tear down resources in that case (use-after-close hazard).
  private boolean waitForConsumerThreadToJoin() {
    final var thread = consumerThread;
    wakePollLoop(thread);

    if (thread != null && thread.isAlive()) {
      try {
        thread.join(threadTerminationTimeout.toMillis());
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    if (thread != null && thread.isAlive()) {
      LOGGER.log(
        Level.WARNING,
        "Consumer thread did not terminate within {0}ms; interrupting and leaving teardown to its finally block",
        threadTerminationTimeout.toMillis()
      );
      thread.interrupt();
      return false;
    }
    return true;
  }

  /// Idempotent finalizer for path 2 of [#close]. On the normal path the consumer thread's own
  /// finally has already run [#releaseConstructedResources], closed `kafkaConsumer`, set the state
  /// to `CLOSED` and released the latch; this is the safety net for a thread whose finally did not
  /// get that far. CAS guards inside `releaseConstructedResources` and on
  /// the latch keep the double-invoke safe.
  private void finalizeAfterThreadJoined() {
    releaseConstructedResources();
    state.set(ConsumerState.CLOSED);
    shutdownLatch.countDown();
  }

  /// Closes every resource the constructor created EXCEPT `kafkaConsumer`. Invoked from three
  /// paths, CAS-guarded so it runs exactly once: (1) the normal `close()` path after the
  /// consumer thread joins; (2) a consumer that never got a thread, because it was not started or
  /// its start was abandoned; (3) the consumer thread's own
  /// finally when it self-terminates (uncaught throwable / interruption) without an external
  /// `close()` — in that case it sets state=CLOSED, which would make a later `close()` a no-op,
  /// so this is the only chance to release these resources.
  ///
  /// `kafkaConsumer` is excluded: on paths (1) and (3) the consumer thread's finally closes it,
  /// and on path (2) the caller closes it via [#closeKafkaConsumerQuietly]. Closing a
  /// KafkaConsumer from two threads would throw ConcurrentModificationException. Order matters —
  /// dispatcher → batch wrappers → offset manager → producer → metrics export — so batch
  /// buffers flush (marking their offsets) while the offset manager is still alive, and the
  /// export's final read holds every count the shutdown completed. Critically, all three
  /// callers run this BEFORE closing `kafkaConsumer`: `offsetManager.close()` does a final
  /// commitSync on the consumer, which would throw (and silently drop the last offsets) on an
  /// already-closed one.
  private void releaseConstructedResources() {
    if (!resourcesReleased.compareAndSet(false, true)) return; // already released by another path
    counters.stopClocks();
    // Every step is best-effort: the CAS above already fired, so a throw here would leak the
    // remaining resources (no path retries). Catch + log each so teardown always runs to the end.
    try {
      dispatcher.close();
    } catch (final Exception e) {
      LOGGER.log(Level.WARNING, "Error closing dispatcher during shutdown", e);
    }
    for (final var wrapper : batchWrappers.values()) {
      try {
        wrapper.close();
      } catch (final Exception e) {
        LOGGER.log(Level.WARNING, "Error draining batch buffer during shutdown", e);
      }
    }
    try {
      healthController.shutdown();
    } catch (final Exception e) {
      LOGGER.log(Level.WARNING, "Error cancelling the circuit-breaker probe timer during shutdown", e);
    }
    if (scheduler != null) scheduler.shutdownNow();
    // A pending interrupt, from close() giving up on the join or restored by a stuck record or an
    // interrupted batch flush, has already broken the wait it was meant for. The final offset
    // commit is bounded by its own timeout, but Kafka refuses to run it on an interrupted thread,
    // so clear the flag for it and restore it once teardown ends. The batch flushes above keep the
    // flag: a sink can block without bound, and an interrupt is the only thing that ends it.
    final var interrupted = Thread.interrupted();
    try {
      if (offsetManager != null) {
        try {
          offsetManager.close();
        } catch (final Exception e) {
          LOGGER.log(Level.WARNING, "Error closing offset manager", e);
        }
      }
      if (kpipeProducer != null) {
        try {
          kpipeProducer.close(ConsumerDefaults.PRODUCER_CLOSE);
        } catch (final Exception e) {
          LOGGER.log(Level.WARNING, "Error closing producer during shutdown", e);
        }
      }
      // Close the export and write the final metrics line after every flush and DLQ write
      // above, so both read the consumer's final counts.
      exporter.close();
      if (metricsLogThread != null) {
        stopMetricsLogThread();
        logMetrics();
      }
      counters.lagSampled(Map.of());
      // Deregister the JVM shutdown hook last. It's registered in the ctor (when
      // useShutdownHook=true), so it exists even for a never-started consumer and a
      // self-terminating consumer thread. Doing it here — inside the CAS-guarded release — means
      // every terminal path removes it; otherwise a self-terminated thread (which sets
      // state=CLOSED, making a later close() a no-op at transitionToClosing) would leave the
      // hook registered for the JVM's lifetime, pinning this consumer in memory.
      tryRemoveShutdownHook();
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  /// Closes `kafkaConsumer`, swallowing+logging any error. Used only when
  /// the consumer thread, the normal owner of this close, never ran.
  private void closeKafkaConsumerQuietly() {
    if (kafkaConsumer == null) return;
    try {
      kafkaConsumer.close(CloseOptions.timeout(ConsumerDefaults.KAFKA_CLIENT_CLOSE));
    } catch (final Exception e) {
      LOGGER.log(Level.WARNING, "Error closing Kafka consumer", e);
    }
  }

  /// Removes the JVM shutdown hook installed in the constructor when `useShutdownHook=true`.
  /// No-op when no hook was installed or when the JVM is already shutting down (in which case
  /// `removeShutdownHook` would throw `IllegalStateException` — caught and ignored, the hook is
  /// running anyway).
  private void tryRemoveShutdownHook() {
    final var hook = shutdownHookThread;
    if (hook == null) return;
    try {
      Runtime.getRuntime().removeShutdownHook(hook);
    } catch (final IllegalStateException e) {
      // JVM already shutting down — the hook is currently executing, which is exactly the path
      // that called us. Leave it alone.
    } finally {
      shutdownHookThread = null;
    }
  }

  /// Processes a batch of Kafka records by dispatching each to the configured [Dispatcher].
  /// The dispatcher chooses the per-record execution thread according to its [ProcessingMode]:
  ///
  /// - `SequentialDispatcher` runs each record inline on the consumer thread.
  /// - `ParallelDispatcher` submits each record to its virtual-thread executor.
  /// - `KeyOrderedDispatcher` enqueues records onto a per-key serial queue + virtual thread.
  ///
  /// The dispatcher also owns the in-flight counter (for non-sequential modes) and feeds
  /// [#inFlight] via `dispatcher.drainableCount()`.
  ///
  /// Stops at the first record the circuit breaker does not admit, and moves the Kafka position
  /// back so that it and the rest are fetched again.
  ///
  /// @param records the batch of records to process
  void processRecords(final ConsumerRecords<byte[], byte[]> records) {
    final var remaining = records.iterator();
    while (remaining.hasNext()) {
      final var record = remaining.next();
      // SEQUENTIAL runs each record on this thread, so once close() has begun, finishing the rest
      // of the batch only delays shutdown past its join budget. A record never tracked is never
      // committed past: the frontier stops at the last one processed, and the rest are fetched
      // again on restart.
      if (processingMode == ProcessingMode.SEQUENTIAL && closingStarted()) return;
      if (!healthController.admit(record)) {
        fetchAgain(record, remaining);
        return;
      }
      if (offsetManager != null) trackOffset(record);
      dispatcher.dispatch(
        record,
        () -> processRecord(record),
        balancer != null ? balancer.started(record) : this::wakeIfBackpressureDrained
      );
    }
  }

  /// Moves each partition's position back to its first record that was not dispatched. None of
  /// these records is tracked, so no commit can pass them, and holding none of them in memory means
  /// a rebalance has nothing to clean up. A partition that is no longer assigned is skipped: its
  /// new owner starts from the committed offset.
  ///
  /// @param first the first record that was not dispatched
  /// @param rest  the records after it, in poll order
  private void fetchAgain(
    final ConsumerRecord<byte[], byte[]> first,
    final Iterator<ConsumerRecord<byte[], byte[]>> rest
  ) {
    final var firstByPartition = new HashMap<TopicPartition, ConsumerRecord<byte[], byte[]>>();
    firstByPartition.put(new TopicPartition(first.topic(), first.partition()), first);
    rest.forEachRemaining(record ->
      firstByPartition.putIfAbsent(new TopicPartition(record.topic(), record.partition()), record)
    );
    firstByPartition.forEach(this::seekTo);
  }

  private void seekTo(final TopicPartition partition, final ConsumerRecord<byte[], byte[]> record) {
    try {
      kafkaConsumer.seek(partition, new OffsetAndMetadata(record.offset(), record.leaderEpoch(), ""));
    } catch (final IllegalStateException e) {
      // Carrying on with the partition still assigned would skip the records that were held back.
      if (kafkaConsumer.assignment().contains(partition)) throw e;
    }
  }

  /// Surfaces a rejection from `ParallelDispatcher`'s executor (typically during shutdown)
  /// back to the processing engine's error path. Kept as an instance method so the dispatcher
  /// can be constructed (with a method reference) before the engine field is assigned.
  private void handleParallelRejection(
    final ConsumerRecord<byte[], byte[]> record,
    final RejectedExecutionException e
  ) {
    recordProcessor.handleParallelRejection(record, e);
  }

  /// Runs whenever the in-flight load drops: after every record finishes, and after every batch
  /// flush, on whichever thread did the work. A batch route's records finish as soon as they are
  /// buffered, so for those the flush is what drains the load. Unparks the consumer thread once a
  /// backpressure hold has drained to the low watermark, or flushing the batches would drain it,
  /// which ends the wait in [#pollAfterWait] without idling out a poll timeout. Other
  /// calls leave the thread parked, because waking it would only re-check a hold that cannot
  /// release yet. The unpark is a permit, so one that lands before the consumer thread
  /// parks still ends that park.
  private void wakeIfBackpressureDrained() {
    if (backpressureNeedsThePollLoop()) wakeConsumerThread();
  }

  /// Waits out an in-flight backpressure hold, or a circuit-breaker probe, then polls without
  /// blocking.
  ///
  /// A paused `poll(timeout)` cannot be cut short by a record completion: the client waits in its
  /// network selector, which `LockSupport.unpark` does not reach, so the consumer would sit idle
  /// for the whole poll timeout after the in-flight count had already drained. Parking instead
  /// lets [#wakeIfBackpressureDrained] end the wait the moment the hold can release or its batches
  /// can be flushed, and lets a probe end it the moment it finishes. The park is still bounded by
  /// `pollTimeout`, and the zero-timeout poll after it keeps the group membership alive and runs
  /// any rebalance callbacks.
  ///
  /// A zero-timeout poll advances a classic-protocol join or sync by one step, where a blocking
  /// poll completes it within one call. A rebalance that starts during the hold therefore takes up
  /// to a few extra poll timeouts to finish while the hold lasts.
  ///
  /// The check before parking pairs with the unpark in [#wakeIfBackpressureDrained]: the
  /// hold is already published when it runs, so a completion that lowers the count after this
  /// read observes the hold and leaves a permit that ends the park at once. A probe that finishes
  /// after the check always leaves a permit.
  ///
  /// @return the records fetched, or `null` when the poll was woken or failed
  private ConsumerRecords<byte[], byte[]> pollAfterWait() {
    final var waiting = healthController.heldByBackpressure()
      ? !backpressureNeedsThePollLoop()
      : healthController.awaitingProbe();
    if (waiting) LockSupport.parkNanos(pollTimeout.toNanos());
    return pollRecords(Duration.ZERO);
  }

  /// Polls without the partitions that [PartitionBalancer] finds ahead of the others. When the
  /// others have nothing ready, it polls again with every partition, so that no partition waits
  /// for one without records.
  ///
  /// Not for a paused consumer: the first poll does not wait, so with nothing to fetch the poll
  /// loop would never block.
  ///
  /// The skipped partitions are resumed before this returns, except when a pause was requested or
  /// the circuit breaker opened meanwhile: the poll loop then pauses the rest on its next pass.
  ///
  /// @return the records fetched, or `null` when a poll was woken or failed
  private ConsumerRecords<byte[], byte[]> pollEvenly() {
    final var ahead = balancer != null ? balancer.ahead(kafkaConsumer) : List.<TopicPartition>of();
    if (ahead.isEmpty()) return pollRecords(pollTimeout);
    kafkaConsumer.pause(ahead);
    final var records = pollRecords(Duration.ZERO);
    if (healthController.holdsFetching()) return records;
    kafkaConsumer.resume(kafkaConsumer.paused());
    return records == null || !records.isEmpty() ? records : pollRecords(pollTimeout);
  }

  /// Processes a single Kafka consumer record by delegating to the [RecordProcessor] engine:
  /// the full deserialize → operators → sink → mark/DLQ unit, including retries per
  /// `withRetry(maxRetries, backoff)` and tracing-span handling. Runs in the current
  /// virtual thread. Kept on the consumer as the per-record entry point for the dispatcher and for
  /// tests that drive a single record without a poll loop.
  ///
  /// @param record the Kafka consumer record to process
  void processRecord(final ConsumerRecord<byte[], byte[]> record) {
    recordProcessor.process(record);
  }

  /// Records in flight: handed to the dispatcher and not finished, plus records buffered for a
  /// batch flush. The one definition of in-flight; metrics, backpressure and graceful shutdown all
  /// read it.
  private long inFlight() {
    var total = dispatcher.drainableCount();
    for (final var wrapper : batchWrappers.values()) total += wrapper.bufferedCount();
    return total;
  }

  /// Asks for a flush of every batch buffer when buffered records are what holds a backpressure
  /// pause, or when a circuit-breaker probe may be waiting in one. A paused consumer fetches
  /// nothing, so those buffers may never reach their size threshold, and without this the pause
  /// would last until `maxAge`. It bounds a batch at the high watermark plus one poll's records,
  /// whatever its `maxSize`.
  private void flushBatchesTheConsumerWaitsFor() {
    if (batchesHoldBackpressure() || healthController.probing()) batchWrappers
      .values()
      .forEach(BatchPipelineWrapper::requestFlush);
  }

  /// Whether flushing the batch buffers now would end a backpressure pause: the records such a
  /// flush cannot release, those being processed and those another flush has already taken, are at
  /// or below the low watermark. Waiting for every record to finish instead would let one slow
  /// record hold the pause, and flushing earlier would send the sink small batches without ending
  /// it. False while every buffer is empty or has a requested flush running, so the consumer thread
  /// waits rather than spinning.
  private boolean batchesHoldBackpressure() {
    if (batchWrappers.isEmpty() || !healthController.heldByBackpressure()) return false;
    var heldElsewhere = dispatcher.drainableCount();
    var flushable = false;
    for (final var wrapper : batchWrappers.values()) {
      heldElsewhere += wrapper.bufferedCount() - wrapper.waiting();
      flushable |= wrapper.flushable();
    }
    return flushable && healthController.backpressureWouldEndAt(heldElsewhere);
  }

  /// Whether the poll loop can do something about a backpressure hold: release it, or flush the
  /// batches that keep it.
  private boolean backpressureNeedsThePollLoop() {
    return healthController.backpressureDrained() || batchesHoldBackpressure();
  }

  /// Records each topic's lag at most once per [#LAG_SAMPLE_INTERVAL]. Runs on the consumer
  /// thread, the only one allowed to touch the Kafka consumer.
  ///
  /// A fetching partition's lag comes from the client's fetch state. A paused partition is not
  /// fetched, so its high watermark stops moving and that lag would freeze while the backlog grows;
  /// its end offset is asked of the broker instead, bounded by [#PAUSED_LAG_TIMEOUT]. A partition
  /// whose lag cannot be read keeps its last reading.
  private void sampleLag() {
    final var now = System.nanoTime();
    if (now - nextLagSampleNanos < 0) return;
    nextLagSampleNanos = now + LAG_SAMPLE_INTERVAL.toNanos();
    try {
      final var assignment = kafkaConsumer.assignment();
      partitionLag.keySet().retainAll(assignment);
      final var paused = kafkaConsumer.paused();
      final var pausedAssigned = new ArrayList<TopicPartition>();
      for (final var partition : assignment) {
        if (paused.contains(partition)) {
          pausedAssigned.add(partition);
        } else {
          final var lag = kafkaConsumer.currentLag(partition);
          if (lag.isPresent()) partitionLag.put(partition, lag.getAsLong());
        }
      }
      if (!pausedAssigned.isEmpty()) samplePausedLag(pausedAssigned);
      final var byTopic = new HashMap<String, Long>();
      partitionLag.forEach((partition, lag) -> byTopic.merge(partition.topic(), lag, Long::sum));
      counters.lagSampled(byTopic);
    } catch (final RuntimeException e) {
      LOGGER.log(Level.DEBUG, "Could not read consumer lag", e);
    }
  }

  private void samplePausedLag(final List<TopicPartition> paused) {
    final Map<TopicPartition, Long> ends;
    try {
      ends = kafkaConsumer.endOffsets(paused, PAUSED_LAG_TIMEOUT);
    } catch (final RuntimeException e) {
      LOGGER.log(Level.DEBUG, "Could not read the end offsets of paused partitions", e);
      return;
    }
    ends.forEach((partition, end) -> {
      try {
        partitionLag.put(partition, Math.max(0, end - kafkaConsumer.position(partition, Duration.ZERO)));
      } catch (final RuntimeException e) {
        LOGGER.log(Level.DEBUG, "Could not read the position of paused partition " + partition, e);
      }
    });
  }

  private ConsumerRecords<byte[], byte[]> pollRecords(final Duration timeout) {
    try {
      // Before the poll, so nothing this throws can lose records a poll has already returned.
      if (pollFailures.quiet()) checkPollsRecovered();
      final var records = kafkaConsumer.poll(timeout);
      pollFailures.returned(!records.isEmpty());
      if (!everAssigned) everAssigned = !kafkaConsumer.assignment().isEmpty();
      return records;
    } catch (final WakeupException e) {
      // Expected during shutdown, no need to log
      return null;
    } catch (final InterruptException e) {
      stopOnInterrupt();
      return null;
    } catch (final Exception e) {
      if (isRunning()) pollFailed(e);
      return null;
    }
  }

  /// An interruption while the consumer runs begins a shutdown. The client throws on every poll
  /// while the flag is set, so going on would spin. The flag is cleared for the teardown, which
  /// commits offsets and leaves the group; one that arrives during a shutdown is kept, because
  /// `close()` uses it to cut a teardown short.
  private void stopOnInterrupt() {
    if (!isRunning()) {
      Thread.currentThread().interrupt();
      return;
    }
    LOGGER.log(Level.WARNING, "The consumer thread was interrupted; stopping the consumer");
    Thread.interrupted();
    transitionToClosing();
  }

  /// Handles a poll that threw. The Kafka client cannot recover from some failures, and the
  /// consumer stops on those, so the process can be restarted. The others end when someone restores
  /// an ACL, a credential or a broker, so the consumer keeps trying, at a rate that floods neither
  /// the log nor the broker.
  private void pollFailed(final Exception failure) {
    counters.pollFailed();
    if (endsTheClient(failure)) {
      LOGGER.log(Level.ERROR, "Kafka poll failed in a way this client cannot recover from; stopping", failure);
      transitionToClosing();
      return;
    }
    if (failure instanceof TopicAuthorizationException denied) {
      deniedTopics.addAll(denied.unauthorizedTopics());
      // Denied again, so whatever was done to get the topics back starts over.
      rejoin = Rejoin.NONE;
    }
    final var retry = pollFailures.failed();
    LOGGER.log(
      retry.log() ? Level.WARNING : Level.DEBUG,
      "Kafka poll failed; polling again in %d ms".formatted(retry.delay().toMillis()),
      failure
    );
    waitWhileRunning(retry.delay());
  }

  /// Whether the client can never consume again after `failure`. A fenced member cannot on either
  /// protocol. On the consumer group protocol the client leaves the group for good after a group
  /// error it does not retry itself, throws once and then returns empty polls. Not such errors:
  ///
  /// - A denied topic, which the client keeps asking for.
  /// - A lost membership, because the client joins again by itself.
  /// - Denied access before the first assignment, because the client is then still trying to join.
  private boolean endsTheClient(final Exception failure) {
    if (failure instanceof FencedInstanceIdException) return true;
    if (!consumerGroupProtocol) return false;
    return switch (failure) {
      case RetriableException _, TopicAuthorizationException _ -> false;
      case UnknownMemberIdException _, StaleMemberEpochException _ -> false;
      case AuthenticationException _, GroupAuthorizationException _ -> everAssigned;
      case ApiException _ -> true;
      default -> false;
    };
  }

  /// Decides whether a run of failed polls is over, once none has failed for a while. Quiet polls
  /// alone do not show it: a client can go quiet without a denied topic, or after it has left the
  /// group for good. The run stays open, and the consumer unhealthy, until there is proof that
  /// neither is so.
  private void checkPollsRecovered() {
    pollFailures.extend();
    if (!deniedTopics.stream().allMatch(this::allowed)) return;
    if (consumerGroupProtocol ? !heartbeatSentSinceFailure() : rejoiningForAllowedTopics()) return;
    deniedTopics.clear();
    rejoin = Rejoin.NONE;
    pollFailures.end();
    LOGGER.log(Level.INFO, "Kafka polls are succeeding again");
  }

  /// On the classic protocol, takes the next step to be assigned topics that were denied and are
  /// now allowed. The client joined its group without them and asks for them again only when its
  /// metadata expires, so the consumer subscribes anew. A static member then gets its old
  /// assignment back, without the topics, and needs a rebalance as well. A member still without
  /// them after both has no partition of theirs to take.
  ///
  /// @return whether a step was taken, whose result the next check reads
  private boolean rejoiningForAllowedTopics() {
    final var assigned = kafkaConsumer.assignment().stream().map(TopicPartition::topic).collect(Collectors.toSet());
    if (assigned.containsAll(deniedTopics)) return false;
    switch (rejoin) {
      case NONE -> {
        kafkaConsumer.unsubscribe();
        subscribe();
        rejoin = Rejoin.SUBSCRIBED;
      }
      case SUBSCRIBED -> {
        kafkaConsumer.enforceRebalance("topics that were denied are allowed again");
        rejoin = Rejoin.REBALANCED;
      }
      case REBALANCED -> {
        return false;
      }
    }
    return true;
  }

  /// Whether the client has sent its group a heartbeat since a poll last failed. A client that left
  /// the group for good sends none, and may have dropped the error that says so. The reverse does
  /// not hold: a live member also sends none while its coordinator is down or a record holds up the
  /// poll loop. So a missing heartbeat keeps the consumer unhealthy and never stops it.
  private boolean heartbeatSentSinceFailure() {
    final var secondsAgo = kafkaConsumer
      .metrics()
      .entrySet()
      .stream()
      .filter(metric -> metric.getKey().name().equals("last-heartbeat-seconds-ago"))
      .map(metric -> metric.getValue().metricValue())
      .filter(Number.class::isInstance)
      .mapToLong(seconds -> ((Number) seconds).longValue())
      .findFirst();
    // Below zero means that the client never sent one. A client without the metric cannot tell.
    if (secondsAgo.isEmpty()) return true;
    return secondsAgo.getAsLong() >= 0 && secondsAgo.getAsLong() < pollFailures.sinceFailure().toSeconds();
  }

  private boolean allowed(final String topic) {
    try {
      kafkaConsumer.partitionsFor(topic, TOPIC_CHECK_TIMEOUT);
      return true;
    } catch (final WakeupException | InterruptException e) {
      throw e;
    } catch (final KafkaException e) {
      LOGGER.log(Level.WARNING, "Topic {0} is still not available: {1}", topic, e.getMessage());
      return false;
    }
  }

  private void subscribe() {
    kafkaConsumer.subscribe(topics, pausingOnAssign(rebalanceListener, healthController::holdsFetching, kafkaConsumer));
  }

  /// The number configured under `key`, or `fallback` when it is not set. A value that is not a
  /// number is reported by the Kafka client when it is built.
  private static long numberOr(final long fallback, final String key, final Properties props) {
    final var value = props.get(key);
    try {
      return value == null ? fallback : Long.parseLong(value.toString().trim());
    } catch (final NumberFormatException e) {
      return fallback;
    }
  }

  /// Waits for `time`, or until the consumer stops running or its thread is interrupted. It
  /// parks in short steps, because an unpark from `close()` can be used up before the thread parks.
  private void waitWhileRunning(final Duration time) {
    final var deadline = System.nanoTime() + time.toNanos();
    while (isRunning() && !Thread.currentThread().isInterrupted()) {
      final var left = deadline - System.nanoTime();
      if (left <= 0) return;
      LockSupport.parkNanos(Math.min(left, MAX_PARK.toNanos()));
    }
  }
}
