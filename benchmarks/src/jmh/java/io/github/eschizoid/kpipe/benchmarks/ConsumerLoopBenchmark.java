package io.github.eschizoid.kpipe.benchmarks;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.atleon.core.AcknowledgementQueueMode;
import io.atleon.core.AloFlux;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaReceiverRecord;
import io.github.eschizoid.kpipe.consumer.BackpressureController;
import io.github.eschizoid.kpipe.consumer.KPipeConsumer;
import io.github.eschizoid.kpipe.consumer.OffsetManager;
import io.github.eschizoid.kpipe.consumer.ProcessingMode;
import io.github.eschizoid.kpipe.pipeline.MessageFormat;
import io.github.eschizoid.kpipe.pipeline.Pipeline;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/// The consumer loop without a broker. The KPipe, Atleon and raw arms are wired as in
/// [ParallelProcessingBenchmark], but they read from a stub consumer that hands out record batches
/// built before the run. Joining a group, fetching and parsing records are not measured, so a
/// change to the loop shows up larger here than it does against a broker.
///
/// The `NoTracking` arms run KPipe with an [OffsetManager] that does nothing. The difference from
/// the arm with the same mode is what tracking offsets costs.
///
/// The score is the time of one run in milliseconds, so divide it by `records` for the time per
/// record. A run includes starting the consumer, which weighs less with more records.
///
/// ```bash
/// ./gradlew :benchmarks:jmh -Pjmh.includes='ConsumerLoopBenchmark'
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class ConsumerLoopBenchmark {

  private static final String TOPIC = "loop-topic";
  private static final int MAX_POLL_RECORDS = 500;
  private static final long MAX_WAIT_NANOS = TimeUnit.MINUTES.toNanos(2);

  @Benchmark
  public void kpipe(final KpipeParallel context) {
    context.run();
  }

  @Benchmark
  public void kpipeNoTracking(final KpipeParallelNoTracking context) {
    context.run();
  }

  @Benchmark
  public void kpipeKeyOrdered(final KpipeKeyOrdered context) {
    context.run();
  }

  @Benchmark
  public void kpipeKeyOrderedNoTracking(final KpipeKeyOrderedNoTracking context) {
    context.run();
  }

  @Benchmark
  public void atleonParallel(final AtleonParallel context) {
    context.run();
  }

  @Benchmark
  public void atleonKey(final AtleonKey context) {
    context.run();
  }

  @Benchmark
  public void raw(final Raw context) {
    context.run();
  }

  /// The records every arm reads. Keys, partitions and payload size follow the broker-backed
  /// suite. Each batch holds records of one partition and the partitions follow one another, as
  /// they do when a consumer drains a backlog it has already fetched.
  @State(Scope.Benchmark)
  public static class Workload {

    @Param({ "25000", "400000" })
    public int records;

    @Param({ "0", "100", "1000" })
    public int workMicros;

    private Set<TopicPartition> partitions;
    private List<ConsumerRecords<byte[], byte[]>> batches;

    @Setup(Level.Trial)
    public void build() {
      final var value = "{\"id\": 12345, \"message\": \"Benchmark message\"}".getBytes(UTF_8);
      final var keys = new byte[ParallelProcessingBenchmarkInfrastructure.KEY_CARDINALITY][];
      for (var k = 0; k < keys.length; k++) keys[k] = Integer.toString(k).getBytes(UTF_8);

      final var byPartition = new ArrayList<List<ConsumerRecord<byte[], byte[]>>>();
      for (var p = 0; p < ParallelProcessingBenchmarkInfrastructure.TOPIC_PARTITIONS; p++) {
        byPartition.add(new ArrayList<>());
      }
      for (var i = 0; i < records; i++) {
        final var key = i % keys.length;
        final var partition = key % byPartition.size();
        final var target = byPartition.get(partition);
        target.add(new ConsumerRecord<>(TOPIC, partition, target.size(), keys[key], value));
      }

      partitions = new HashSet<>();
      batches = new ArrayList<>();
      for (var p = 0; p < byPartition.size(); p++) {
        final var topicPartition = new TopicPartition(TOPIC, p);
        partitions.add(topicPartition);
        final var all = byPartition.get(p);
        for (var from = 0; from < all.size(); from += MAX_POLL_RECORDS) {
          final var batch = List.copyOf(all.subList(from, Math.min(all.size(), from + MAX_POLL_RECORDS)));
          final var next = new OffsetAndMetadata(batch.getLast().offset() + 1);
          batches.add(new ConsumerRecords<>(Map.of(topicPartition, batch), Map.of(topicPartition, next)));
        }
      }
    }

    private StubConsumer newConsumer() {
      return new StubConsumer(batches, partitions);
    }
  }

  /// Hands out the batches in order. With nothing to return, because every record is out or the
  /// partitions are paused, `poll` blocks until its timeout or a wakeup, like a real consumer.
  /// Pausing any partition holds back all of them, which matches how every arm here pauses.
  private static final class StubConsumer extends MockConsumer<byte[], byte[]> {

    private final List<ConsumerRecords<byte[], byte[]>> batches;
    private final Set<TopicPartition> partitions;
    private final Set<TopicPartition> paused = new HashSet<>();
    private final Map<TopicPartition, Long> committed = new ConcurrentHashMap<>();
    private final Object wakeupLock = new Object();
    private ConsumerRebalanceListener listener;
    private boolean assigned;
    private boolean wakeup;
    private int next;

    private StubConsumer(final List<ConsumerRecords<byte[], byte[]>> batches, final Set<TopicPartition> partitions) {
      super("earliest");
      this.batches = batches;
      this.partitions = partitions;
    }

    /// The sum of the committed offsets, which is the record count once every record is committed.
    private long committedRecords() {
      return committed.values().stream().mapToLong(Long::longValue).sum();
    }

    @Override
    public void subscribe(final Collection<String> topics) {}

    @Override
    public void subscribe(final Collection<String> topics, final ConsumerRebalanceListener callback) {
      listener = callback;
    }

    @Override
    public Set<TopicPartition> assignment() {
      return assigned ? partitions : Set.of();
    }

    @Override
    public Set<TopicPartition> paused() {
      return Set.copyOf(paused);
    }

    @Override
    public void pause(final Collection<TopicPartition> toPause) {
      paused.addAll(toPause);
    }

    @Override
    public void resume(final Collection<TopicPartition> toResume) {
      paused.removeAll(toResume);
    }

    @Override
    public ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
      if (!assigned) {
        assigned = true;
        if (listener != null) listener.onPartitionsAssigned(partitions);
      }
      final var hasBatch = paused.isEmpty() && next < batches.size();
      awaitWakeup(hasBatch ? 0 : timeout.toMillis());
      return hasBatch ? batches.get(next++) : ConsumerRecords.empty();
    }

    private void awaitWakeup(final long millis) {
      synchronized (wakeupLock) {
        if (!wakeup && millis > 0) {
          try {
            wakeupLock.wait(millis);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        if (!wakeup) return;
        wakeup = false;
      }
      throw new WakeupException();
    }

    @Override
    public void wakeup() {
      synchronized (wakeupLock) {
        wakeup = true;
        wakeupLock.notifyAll();
      }
    }

    @Override
    public OptionalLong currentLag(final TopicPartition partition) {
      return OptionalLong.empty();
    }

    @Override
    public void commitSync(final Map<TopicPartition, OffsetAndMetadata> offsets) {
      offsets.forEach((partition, offset) -> committed.put(partition, offset.offset()));
    }

    @Override
    public void commitSync(final Map<TopicPartition, OffsetAndMetadata> offsets, final Duration timeout) {
      commitSync(offsets);
    }

    @Override
    public void commitAsync(final Map<TopicPartition, OffsetAndMetadata> offsets, final OffsetCommitCallback callback) {
      commitSync(offsets);
      if (callback != null) callback.onComplete(offsets, null);
    }

    @Override
    public void close() {}

    @Override
    public void close(final Duration timeout) {}

    @Override
    public void close(final CloseOptions options) {}
  }

  /// One run of one arm: set up a consumer, process every record, tear it down. Only `run` is
  /// measured.
  public abstract static class Arm {

    private AtomicInteger processed;
    private int records;
    private int workMicros;

    @Setup(Level.Invocation)
    public void setup(final Workload workload) {
      processed = new AtomicInteger();
      records = workload.records;
      workMicros = workload.workMicros;
      prepare(workload.newConsumer());
    }

    abstract void prepare(StubConsumer consumer);

    abstract void start();

    final void run() {
      start();
      final var deadline = System.nanoTime() + MAX_WAIT_NANOS;
      while (processed.get() < records) {
        if (System.nanoTime() >= deadline) {
          throw new IllegalStateException("timed out: processed %d of %d".formatted(processed.get(), records));
        }
        Thread.onSpinWait();
      }
    }

    final void process() {
      ParallelProcessingBenchmarkInfrastructure.simulateWork(workMicros);
      processed.incrementAndGet();
    }

    final int records() {
      return records;
    }

    static Properties consumerProperties() {
      final var props = new Properties();
      props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "ignored:9092");
      props.put(ConsumerConfig.GROUP_ID_CONFIG, "loop-group");
      props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
      props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
      props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
      return props;
    }
  }

  public abstract static class KpipeArm extends Arm {

    private final ProcessingMode mode;
    private final boolean tracking;
    private StubConsumer stub;
    private KPipeConsumer consumer;

    KpipeArm(final ProcessingMode mode, final boolean tracking) {
      this.mode = mode;
      this.tracking = tracking;
    }

    @Override
    void prepare(final StubConsumer stubConsumer) {
      stub = stubConsumer;
      final var pipeline = Pipeline.from(MessageFormat.bytes())
        .pipe(value -> {
          process();
          return value;
        })
        .build();
      final var builder = KPipeConsumer.builder()
        .withProperties(consumerProperties())
        .withConsumer(() -> stubConsumer)
        .withTopic(TOPIC)
        .withPipeline(pipeline)
        .withProcessingMode(mode);
      consumer = (tracking ? builder : builder.withOffsetManager(new NoTracking())).build();
    }

    @Override
    void start() {
      consumer.start();
    }

    /// Closing commits the frontier, so a tracking arm that processed every record must have
    /// committed every record.
    @TearDown(Level.Invocation)
    public void tearDown() {
      consumer.close();
      if (tracking && stub.committedRecords() != records()) {
        throw new IllegalStateException("committed %d of %d".formatted(stub.committedRecords(), records()));
      }
    }
  }

  private static final class NoTracking implements OffsetManager {

    @Override
    public void start() {}

    @Override
    public void trackOffset(final ConsumerRecord<byte[], byte[]> record) {}

    @Override
    public void markOffsetProcessed(final ConsumerRecord<byte[], byte[]> record) {}

    @Override
    public void close() {}
  }

  @State(Scope.Thread)
  public static class KpipeParallel extends KpipeArm {

    public KpipeParallel() {
      super(ProcessingMode.PARALLEL, true);
    }
  }

  @State(Scope.Thread)
  public static class KpipeParallelNoTracking extends KpipeArm {

    public KpipeParallelNoTracking() {
      super(ProcessingMode.PARALLEL, false);
    }
  }

  @State(Scope.Thread)
  public static class KpipeKeyOrdered extends KpipeArm {

    public KpipeKeyOrdered() {
      super(ProcessingMode.KEY_ORDERED, true);
    }
  }

  @State(Scope.Thread)
  public static class KpipeKeyOrderedNoTracking extends KpipeArm {

    public KpipeKeyOrderedNoTracking() {
      super(ProcessingMode.KEY_ORDERED, false);
    }
  }

  /// Uses the in-flight limit and acknowledgement mode of the broker-backed Atleon arms.
  public abstract static class AtleonArm extends Arm {

    private Scheduler scheduler;
    private KafkaReceiverOptions<byte[], byte[]> options;
    private Disposable subscription;

    @Override
    void prepare(final StubConsumer stubConsumer) {
      scheduler = Schedulers.fromExecutorService(Executors.newVirtualThreadPerTaskExecutor());
      final Map<String, Object> properties = consumerProperties()
        .entrySet()
        .stream()
        .collect(Collectors.toMap(entry -> entry.getKey().toString(), Map.Entry::getValue));
      options = KafkaReceiverOptions.<byte[], byte[]>newBuilder(_ -> stubConsumer)
        .consumerProperties(properties)
        .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, "loop-client")
        .maxActiveInFlight(BackpressureController.DEFAULT_HIGH_WATERMARK)
        .acknowledgementQueueMode(AcknowledgementQueueMode.COMPACT_EAGER)
        .build();
      subscription = null;
    }

    @Override
    void start() {
      subscription = KafkaReceiver.create(options)
        .receiveManual(List.of(TOPIC))
        .as(AloFlux.wrapper(KafkaReceiverRecord::toAloConsumerRecord))
        .transform(records -> consume(records, scheduler))
        .subscribe();
    }

    abstract AloFlux<Void> consume(AloFlux<ConsumerRecord<byte[], byte[]>> records, Scheduler workers);

    @TearDown(Level.Invocation)
    public void tearDown() {
      try {
        if (subscription != null) subscription.dispose();
      } finally {
        scheduler.dispose();
      }
    }
  }

  @State(Scope.Thread)
  public static class AtleonParallel extends AtleonArm {

    @Override
    AloFlux<Void> consume(final AloFlux<ConsumerRecord<byte[], byte[]>> records, final Scheduler workers) {
      return records.flatMap(_ -> Mono.<Void>fromRunnable(this::process).subscribeOn(workers), Integer.MAX_VALUE);
    }
  }

  @State(Scope.Thread)
  public static class AtleonKey extends AtleonArm {

    @Override
    AloFlux<Void> consume(final AloFlux<ConsumerRecord<byte[], byte[]>> records, final Scheduler workers) {
      return records
        .groupByWithAutoComplete(record -> ByteBuffer.wrap(record.key()), Integer.MAX_VALUE)
        .innerPublishOn(workers)
        .innerConsume(_ -> process())
        .flatMapAlo();
    }
  }

  /// A poll loop that starts one virtual thread per record and never commits.
  @State(Scope.Thread)
  public static class Raw extends Arm {

    private StubConsumer consumer;
    private ExecutorService executor;
    private AtomicBoolean running;
    private Thread pollLoop;

    @Override
    void prepare(final StubConsumer stubConsumer) {
      consumer = stubConsumer;
      executor = Executors.newVirtualThreadPerTaskExecutor();
      running = new AtomicBoolean(true);
      pollLoop = null;
    }

    @Override
    void start() {
      pollLoop = Thread.ofPlatform()
        .daemon()
        .start(() -> {
          while (running.get()) {
            for (final var _ : consumer.poll(Duration.ofMillis(100))) executor.submit(this::process);
          }
        });
    }

    @TearDown(Level.Invocation)
    public void tearDown() {
      ParallelProcessingBenchmarkInfrastructure.stopPollLoopAndExecutor(running, pollLoop, executor);
    }
  }
}
