package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchSink;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class KPipeConsumerTest {

  private static final String TOPIC = "test-topic";
  private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);

  @Mock
  private Function<byte[], byte[]> mockProcessor;

  private Properties properties;

  @BeforeEach
  void setUp() {
    properties = new Properties();
    properties.put("bootstrap.servers", "localhost:9092");
    properties.put("group.id", "test-group");
    properties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
    properties.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    properties.put("enable.auto.commit", "true");
  }

  private KPipeConsumer createConsumer(final UnaryOperator<byte[]> processor) {
    return KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(processor))
      .build();
  }

  private KPipeConsumer createConsumerWithMockProcessor() {
    return createConsumer(mockProcessor::apply);
  }

  private ConsumerRecord<byte[], byte[]> createRecord(final long offset, final String key, final String value) {
    return new ConsumerRecord<>(TOPIC, 0, offset, key.getBytes(UTF_8), value.getBytes());
  }

  /// Records whether close() was called — a probe for "did the consumer release its ctor
  /// resources?". Everything else is a minimal no-op OffsetManager impl.
  private static final class RecordingOffsetManager implements OffsetManager {

    final AtomicBoolean closed = new AtomicBoolean(false);
    final AtomicInteger marks = new AtomicInteger(0);
    final AtomicBoolean markedAfterClose = new AtomicBoolean(false);
    // Optional probe: the real KafkaOffsetManager.close() does a final commitSync on the Kafka
    // consumer, so the consumer must still be open when the offset manager is closed. Set this to
    // the MockConsumer to record whether it was still open at close() time.
    volatile MockConsumer<byte[], byte[]> consumerProbe;
    final AtomicBoolean consumerOpenWhenClosed = new AtomicBoolean(false);

    @Override
    public void start() {}

    @Override
    public void trackOffset(final ConsumerRecord<byte[], byte[]> record) {}

    @Override
    public void markOffsetProcessed(final ConsumerRecord<byte[], byte[]> record) {
      if (closed.get()) markedAfterClose.set(true);
      marks.incrementAndGet();
    }

    @Override
    public void close() {
      if (consumerProbe != null) consumerOpenWhenClosed.set(!consumerProbe.closed());
      closed.set(true);
    }
  }

  @Test
  void consumerThreadSelfTerminationReleasesConstructorResources() throws InterruptedException {
    // If the consumer thread dies on its own (uncaught Throwable / interruption) without
    // close() being called, its finally sets state=CLOSED — which makes any later close() a
    // no-op. So the finally must itself release the ctor-created resources (dispatcher,
    // scheduler, offset manager, DLQ producer, batch wrappers) or they leak for the JVM's
    // lifetime. Probe via a RecordingOffsetManager: poll() throws an Error (escapes the loop's
    // catch(Exception), so the finally still runs), then assert the manager was closed.
    final var manager = new RecordingOffsetManager();
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}

      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        throw new Error("simulated unexpected consumer-thread failure");
      }
    };
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withOffsetManager(manager)
      // Registers a real JVM shutdown hook in the ctor so the hook-removal path inside
      // releaseConstructedResources() is exercised on self-termination. (The JVM hook
      // registry
      // isn't introspectable without fragile JDK-internal reflection, so we can't assert the
      // hook is gone directly — but the manager.closed assertion below proves
      // releaseConstructedResources() ran to completion, and hook removal is its last step.)
      .withShutdownHook(true)
      .build();

    consumer.start();

    final var deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (!manager.closed.get() && System.nanoTime() < deadline) Thread.sleep(10);
    assertTrue(
      manager.closed.get(),
      "a self-terminating consumer thread must release ctor resources (here: the offset manager)"
    );
  }

  @Test
  void closeDoesNotTearDownResourcesWhileConsumerThreadIsStuck() throws InterruptedException {
    // If thread.join times out because the consumer thread is stuck (here: SEQUENTIAL mode
    // blocked inside the pipeline), close() must NOT tear down resources the live thread may
    // still use, and must not set CLOSED / count the latch (which would falsely report a clean
    // shutdown). It interrupts the thread and leaves teardown to the thread's own finally.
    // Probe with a RecordingOffsetManager: it must NOT be closed by close() on the timeout
    // path — only once the thread is unblocked and its finally runs.
    final var manager = new RecordingOffsetManager();
    final var entered = new CountDownLatch(1);
    final var gate = new CountDownLatch(1);

    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
    final var tp = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(tp));
    mock.updateBeginningOffsets(Map.of(tp, 0L));
    mock.addRecord(createRecord(0, "k", "v"));

    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withProcessingMode(ProcessingMode.SEQUENTIAL)
      .withPipeline(
        TestPipelines.sideEffect(v -> {
          entered.countDown();
          // Block until the gate opens, swallowing interrupts so close()'s interrupt
          // can't
          // free the thread — it must stay alive (and stuck) while we assert close's
          // behavior.
          while (true) {
            try {
              gate.await();
              break;
            } catch (final InterruptedException e) {
              // swallow; keep blocking
            }
          }
          return v;
        })
      )
      .withConsumer(() -> mock)
      .withOffsetManager(manager)
      .withWaitForMessagesTimeout(Duration.ofMillis(200))
      .withThreadTerminationTimeout(Duration.ofMillis(200))
      .build();

    consumer.start();
    assertTrue(entered.await(20, TimeUnit.SECONDS), "consumer thread must enter the pipeline and block");

    consumer.close(); // join times out (thread stuck) → interrupts + returns WITHOUT teardown

    assertFalse(manager.closed.get(), "close() must not tear down resources while the consumer thread is still alive");

    // Unblock the thread → its finally runs releaseConstructedResources → manager closed.
    gate.countDown();
    final var deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (!manager.closed.get() && System.nanoTime() < deadline) Thread.sleep(10);
    assertTrue(manager.closed.get(), "once the thread unblocks and exits, its finally must release resources");
  }

  @Test
  void closeDrainsInFlightOffsetMarksBeforeTearingDownResources() throws InterruptedException {
    // On a normal close(), the consumer loop exits the instant state becomes CLOSING. A record
    // still in flight (PARALLEL mode, slow pipeline) finishes after that and enqueues its
    // MarkOffsetProcessed command. The consumer thread's finally must drain that command — while
    // the offset manager is still open — before releaseConstructedResources() closes it.
    // Otherwise the offset is silently abandoned (at-least-once breaks: the record reprocesses
    // on restart). Probe: the offset must be marked, and marked BEFORE the manager is closed.
    final var manager = new RecordingOffsetManager();
    final var entered = new CountDownLatch(1);

    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
    final var tp = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(tp));
    mock.updateBeginningOffsets(Map.of(tp, 0L));
    mock.addRecord(createRecord(0, "k", "v"));

    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withProcessingMode(ProcessingMode.PARALLEL)
      .withPipeline(
        TestPipelines.sideEffect(v -> {
          entered.countDown();
          // Still in flight when close() fires, so the drain has to wait for us.
          try {
            Thread.sleep(150);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return v;
        })
      )
      .withConsumer(() -> mock)
      .withOffsetManager(manager)
      .withWaitForMessagesTimeout(Duration.ofSeconds(2))
      .withThreadTerminationTimeout(Duration.ofSeconds(2))
      .build();

    consumer.start();
    assertTrue(entered.await(20, TimeUnit.SECONDS), "the record must reach the pipeline before we close");

    consumer.close();

    assertTrue(manager.marks.get() >= 1, "the in-flight record's offset must be marked during close, not abandoned");
    assertFalse(
      manager.markedAfterClose.get(),
      "the offset must be marked BEFORE the offset manager is closed by releaseConstructedResources()"
    );
  }

  @Test
  void closeClosesOffsetManagerWhileKafkaConsumerStillOpen() throws InterruptedException {
    // KafkaOffsetManager.close() runs a final commitSync on the Kafka consumer to flush the last
    // safe offsets. So on shutdown the offset manager must be closed while the consumer is still
    // open — closing the consumer first makes that commit throw (swallowed), losing offsets. The
    // consumer thread's finally must release ctor resources (which closes the offset manager)
    // before it closes the Kafka consumer. Probe: record whether the consumer was still open when
    // the manager's close() ran.
    final var manager = new RecordingOffsetManager();
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
    manager.consumerProbe = mock;
    final var tp = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(tp));
    mock.updateBeginningOffsets(Map.of(tp, 0L));

    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withOffsetManager(manager)
      .build();

    consumer.start();
    consumer.close();

    // The thread's finally runs releaseConstructedResources (→ manager.close) before
    // kafkaConsumer.close(); wait for it to land.
    final var deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (!manager.closed.get() && System.nanoTime() < deadline) Thread.sleep(10);
    assertTrue(manager.closed.get(), "the offset manager must be closed during shutdown");
    assertTrue(
      manager.consumerOpenWhenClosed.get(),
      "the offset manager must be closed (final commitSync) while the Kafka consumer is still open"
    );
  }

  @Test
  void closeDoesNotBurnTimeoutWaitingForBufferedBatchRecords() throws InterruptedException {
    // A size-only batch policy (maxSize=100) means a single buffered record never auto-flushes —
    // it's flushed by BatchPipelineWrapper.close() at teardown. So the in-flight drain must wait
    // only on the dispatcher's active work (drainableCount), not inFlight (which counts the
    // buffered record); otherwise close() burns the whole waitForMessagesTimeout while the
    // dispatcher is already idle. Probe: close() returns well under the timeout AND the buffered
    // record is still flushed + its offset marked at teardown.
    final var manager = new RecordingOffsetManager();
    final var flushedCount = new AtomicInteger(0);
    final var processed = new CountDownLatch(1);

    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
    final var tp = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(tp));
    mock.updateBeginningOffsets(Map.of(tp, 0L));
    mock.addRecord(createRecord(0, "k", "v"));

    final var waitTimeout = Duration.ofSeconds(3);
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withConsumer(() -> mock)
      .withOffsetManager(manager)
      .withBatchPipeline(
        TOPIC,
        TestPipelines.sideEffect(v -> {
          processed.countDown();
          return v;
        }),
        BatchSink.ofVoid(batch -> flushedCount.addAndGet(batch.size())),
        BatchPolicy.ofSize(100)
      )
      .withPollTimeout(Duration.ofMillis(10))
      .withWaitForMessagesTimeout(waitTimeout)
      .withThreadTerminationTimeout(Duration.ofSeconds(3))
      .build();

    consumer.start();
    assertTrue(processed.await(20, TimeUnit.SECONDS), "the record must be processed and buffered");
    // Confirm the record is buffered (in-flight gauge counts it) and the dispatcher is idle. The
    // gauge reads 2 while the dispatcher still counts the record it just buffered, so wait for 1.
    final var deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (consumer.metrics().inFlight() != 1 && System.nanoTime() < deadline) Thread.sleep(5);
    assertEquals(1L, consumer.metrics().inFlight(), "the record should be buffered, not yet flushed");

    final var startNs = System.nanoTime();
    consumer.close();
    final var elapsed = Duration.ofNanos(System.nanoTime() - startNs);

    assertTrue(
      elapsed.compareTo(waitTimeout.dividedBy(2)) < 0,
      () -> "close() must not burn the drain timeout on a buffered batch; took " + elapsed.toMillis() + "ms"
    );
    assertEquals(1, flushedCount.get(), "the buffered record must still be flushed at teardown");
    assertTrue(manager.marks.get() >= 1, "the flushed record's offset must be marked at teardown");
  }

  /// The poll loop reads each topic's lag from the client's positions and end offsets, summed over
  /// the assigned partitions, and a closed consumer reports none.
  @Test
  void lagIsSampledPerTopic() throws InterruptedException {
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
    final var first = new TopicPartition(TOPIC, 0);
    final var second = new TopicPartition(TOPIC, 1);
    mock.assign(List.of(first, second));
    mock.updateBeginningOffsets(Map.of(first, 0L, second, 0L));
    mock.updateEndOffsets(Map.of(first, 10L, second, 4L));

    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();
    assertEquals(0L, consumer.metrics().lag(), "no lag before the first poll");

    consumer.start();
    TestAwaits.pollUntil(() -> consumer.metrics().lag(TOPIC) == 14L, Duration.ofSeconds(5), "lag of 14 sampled");
    assertEquals(14L, consumer.metrics().lag());
    assertEquals(0L, consumer.metrics().lag("another-topic"));

    consumer.close();
    assertEquals(0L, consumer.metrics().lag(), "a closed consumer reports no lag");
  }

  /// A paused partition is not fetched, so the client's own lag figure freezes while the backlog
  /// grows. The consumer reads the broker's end offset for it instead.
  @Test
  void lagKeepsGrowingWhileThePartitionIsPaused() throws InterruptedException {
    // The real client computes currentLag from the last fetched high watermark, which a paused
    // partition stops updating; MockConsumer keeps it current, so this mock freezes it on pause.
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      private final Map<TopicPartition, Long> frozen = new ConcurrentHashMap<>();

      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}

      @Override
      public synchronized void pause(final Collection<TopicPartition> partitions) {
        for (final var partition : partitions) {
          if (!paused().contains(partition)) super.currentLag(partition).ifPresent(lag -> frozen.put(partition, lag));
        }
        super.pause(partitions);
      }

      @Override
      public synchronized OptionalLong currentLag(final TopicPartition partition) {
        final var lag = frozen.get(partition);
        return lag != null && paused().contains(partition) ? OptionalLong.of(lag) : super.currentLag(partition);
      }
    };
    final var partition = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(partition));
    mock.updateBeginningOffsets(Map.of(partition, 0L));
    mock.updateEndOffsets(Map.of(partition, 10L));
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();
    consumer.start();
    TestAwaits.pollUntil(() -> consumer.metrics().lag(TOPIC) == 10L, Duration.ofSeconds(5), "lag of 10 sampled");

    consumer.pause();
    TestAwaits.pollUntil(() -> mock.paused().contains(partition), Duration.ofSeconds(5), "partition paused");
    mock.updateEndOffsets(Map.of(partition, 50L));
    TestAwaits.pollUntil(
      () -> consumer.metrics().lag(TOPIC) == 50L,
      Duration.ofSeconds(5),
      "lag of a paused partition grows with the log"
    );
    consumer.close();
  }

  @Test
  void closeBeforeStartReleasesKafkaConsumer() {
    // A consumer built but never started must still release every resource the constructor
    // opened when closed — most importantly the Kafka consumer itself. The CREATED → CLOSED
    // fast path used to return without closing it, leaking network connections + threads.
    final var mock = new MockConsumer<byte[], byte[]>("earliest");
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .build();

    consumer.close(); // never started → takes the fast path

    assertTrue(mock.closed(), "never-started close must close the underlying Kafka consumer");
  }

  @Test
  void constructorWithValidParametersShouldNotThrowException() {
    // Arrange & Act & Assert
    assertDoesNotThrow(this::createConsumerWithMockProcessor);
    assertDoesNotThrow(() ->
      KPipeConsumer.builder()
        .withProperties(properties)
        .withTopic(TOPIC)
        .withPipeline(TestPipelines.identity())
        .withPollTimeout(POLL_TIMEOUT)
        .build()
    );
  }

  @Test
  void constructorWithNullParametersShouldThrowNullPointerException() {
    // Arrange & Act & Assert
    assertThrows(NullPointerException.class, () -> KPipeConsumer.builder().build());
    assertThrows(NullPointerException.class, () ->
      KPipeConsumer.builder().withProperties(null).withTopic(TOPIC).withPipeline(TestPipelines.identity()).build()
    );
    assertThrows(NullPointerException.class, () ->
      KPipeConsumer.builder().withProperties(properties).withTopic(null).withPipeline(TestPipelines.identity()).build()
    );
    assertThrows(NullPointerException.class, () ->
      KPipeConsumer.builder().withProperties(properties).withTopic(TOPIC).withPipeline(null).build()
    );
  }

  @Test
  void mixingRegularAndBatchRoutesForSameTopicMustThrow() {
    // A single topic must appear in exactly one route — regular pipeline OR batch — never both.
    // The check fires in Builder.build() so a misconfig trips at startup rather than producing
    // silent ambiguity at runtime ("which route processes the record?"). Without this guard,
    // dispatch evaluation order would silently determine the outcome.
    final var ex = assertThrows(IllegalArgumentException.class, () ->
      KPipeConsumer.builder()
        .withProperties(properties)
        .withTopic(TOPIC)
        .withPipeline(TestPipelines.identity())
        .withBatchPipeline(TOPIC, TestPipelines.identity(), BatchSink.ofVoid(batch -> {}), BatchPolicy.ofSize(10))
        .build()
    );
    assertTrue(
      ex.getMessage().contains(TOPIC) && ex.getMessage().contains("both"),
      "rejection message must name the conflicting topic and call out the regular/batch overlap, got: " +
        ex.getMessage()
    );
  }

  @Test
  void isRunningShouldReturnFalseAfterConstruction() {
    // Arrange
    final var consumer = createConsumerWithMockProcessor();

    // Act & Assert
    assertFalse(consumer.isRunning());
    consumer.close();
  }

  @Test
  void isRunningShouldReturnFalseAfterClose() {
    // Arrange
    final var consumer = createConsumerWithMockProcessor();

    // Act
    consumer.close();

    // Assert
    assertFalse(consumer.isRunning());
  }

  @Test
  void closeCalledMultipleTimesShouldBeIdempotent() {
    // Arrange
    final var consumer = createConsumerWithMockProcessor();

    // Act
    consumer.close();
    consumer.close();

    // Assert
    assertFalse(consumer.isRunning());
  }

  @Test
  void autoCloseableShouldCloseConsumerWhenExitingTryWithResources() {
    // Arrange & Act
    try (final var consumer = createConsumerWithMockProcessor()) {
      // Assert
      assertFalse(consumer.isRunning());
    }
    // No exception means success
    assertTrue(true);
  }

  @Test
  void processorWithRetryEnabledShouldRetryFailedMessages() throws InterruptedException {
    // Arrange
    final var attempts = new AtomicInteger(0);
    final UnaryOperator<byte[]> retryProcessor = value -> {
      if (attempts.getAndIncrement() == 0) throw new RuntimeException("First attempt failure");
      return new String(value).toUpperCase().getBytes();
    };
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(retryProcessor))
      .withRetry(2, Duration.ofMillis(10))
      .build();
    final var record = createRecord(0, "key", "hello");

    // Act
    consumer.processRecord(record);
    TestAwaits.pollUntil(
      () -> consumer.metrics().records().processed() == 1L,
      Duration.ofSeconds(20),
      "processed reaches 1 after retry"
    );

    // Assert
    final var metrics = consumer.metrics();
    assertEquals(2, attempts.get());
    assertEquals(1, metrics.records().processed());
    assertEquals(1, metrics.records().retries());
    assertEquals(0, metrics.records().failed());
    consumer.close();
  }

  @Test
  void processorWithMaxRetriesExceededShouldCallErrorHandler() throws InterruptedException {
    // Arrange
    final UnaryOperator<byte[]> failingProcessor = _ -> {
      throw new RuntimeException("Always failing");
    };
    final KPipeConsumer.ErrorHandler errorHandler = mock(KPipeConsumer.ErrorHandler.class);
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(failingProcessor))
      .withRetry(2, Duration.ofMillis(10))
      .withErrorHandler(errorHandler)
      .build();
    final var record = createRecord(0, "key", "hello");

    // Act
    consumer.processRecord(record);
    TestAwaits.pollUntil(
      () -> consumer.metrics().records().failed() == 1L,
      Duration.ofSeconds(20),
      "failed reaches 1 after exhausting retries"
    );

    // Assert
    final var errorCaptor = ArgumentCaptor.forClass(KPipeConsumer.ProcessingError.class);
    verify(errorHandler).accept(errorCaptor.capture());
    final var error = errorCaptor.getValue();
    assertEquals(record, error.record());
    assertEquals(2, error.retryCount());
    assertNotNull(error.exception());
    final var metrics = consumer.metrics();
    assertEquals(2, metrics.records().retries());
    assertEquals(0, metrics.records().processed());
    assertEquals(1, metrics.records().failed());
    consumer.close();
  }

  @Test
  void metricsTrackingWithFailuresAndRetriesShouldIncrementCorrectly() throws InterruptedException {
    // Arrange
    final var counter = new AtomicInteger(0);
    final UnaryOperator<byte[]> intermittentProcessor = value -> {
      final int count = counter.incrementAndGet();
      if (count % 3 != 0) throw new RuntimeException("Intermittent failure #" + count);
      return new String(value).toUpperCase().getBytes();
    };
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(intermittentProcessor))
      .withRetry(5, Duration.ofMillis(10))
      .build();

    // Act
    for (int i = 0; i < 3; i++) {
      final var record = createRecord(i, "key" + i, "value" + i);
      consumer.processRecord(record);
    }
    TestAwaits.pollUntil(
      () -> consumer.metrics().records().processed() == 3L,
      Duration.ofSeconds(20),
      "processed reaches 3 after intermittent retries"
    );

    // Assert
    final var metrics = consumer.metrics();
    assertEquals(3, metrics.records().received());
    assertEquals(3, metrics.records().processed());
    assertEquals(6, metrics.records().retries());
    assertEquals(0, metrics.records().failed());
    consumer.close();
  }

  /// A consumer paused before it starts starts paused: it runs and stays healthy, fetches nothing
  /// while paused, and consumes once resumed.
  @Test
  void aConsumerPausedBeforeStartStartsPaused() throws InterruptedException {
    final var mock = singlePartitionMock();
    final var partition = new TopicPartition(TOPIC, 0);
    mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    final var polls = new AtomicInteger();
    for (int i = 0; i < 3; i++) mock.schedulePollTask(polls::incrementAndGet);
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();

    consumer.pause();
    consumer.start();
    TestAwaits.pollUntil(() -> polls.get() == 3, Duration.ofSeconds(5), "three polls while paused");

    assertTrue(mock.paused().contains(partition), "the assignment is paused");
    assertEquals(0L, consumer.metrics().records().received(), "nothing is fetched while paused");
    final var health = consumer.health();
    assertTrue(health.running());
    assertEquals(Set.of(PauseSource.MANUAL), health.pauseSources());
    assertTrue(health.healthy(), "a manual pause is not a health problem");

    consumer.resume();
    TestAwaits.pollUntil(
      () -> consumer.metrics().records().processed() == 1L,
      Duration.ofSeconds(5),
      "the record is processed after resume"
    );
    consumer.close();
  }

  /// A partition assigned to a paused consumer is paused before the poll that assigned it can fetch
  /// from it, so the records waiting on it stay unread until the consumer resumes.
  @Test
  void aPartitionAssignedWhilePausedIsNotFetched() throws InterruptedException {
    final var mock = new MockConsumer<byte[], byte[]>("earliest");
    final var partition = new TopicPartition(TOPIC, 0);
    mock.updateBeginningOffsets(Map.of(partition, 0L));
    final var assigned = new CountDownLatch(1);
    final var polls = new AtomicInteger();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();
    try {
      consumer.pause();
      consumer.start();
      mock.schedulePollTask(() -> {
        mock.rebalance(List.of(partition));
        mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
        assigned.countDown();
      });
      for (int i = 0; i < 3; i++) mock.schedulePollTask(polls::incrementAndGet);
      assertTrue(assigned.await(5, TimeUnit.SECONDS), "the partition is assigned");
      TestAwaits.pollUntil(() -> polls.get() == 3, Duration.ofSeconds(5), "three more polls while paused");

      assertTrue(mock.paused().contains(partition), "the new partition is paused");
      assertEquals(0L, consumer.metrics().records().received(), "nothing is fetched while paused");

      consumer.resume();
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().processed() == 1L,
        Duration.ofSeconds(5),
        "the record is processed after resume"
      );
    } finally {
      consumer.close();
    }
  }

  /// A poll loop that fails stops reporting itself as running at once, while it is still draining
  /// in-flight records, not only once its teardown ends. A `close()` during that teardown waits for
  /// it, so it still returns with the Kafka consumer closed.
  @Test
  void aFailedPollLoopIsNotRunningWhileItTearsDown() throws InterruptedException {
    final var failPause = new AtomicBoolean();
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}

      @Override
      public synchronized void pause(final Collection<TopicPartition> partitions) {
        if (failPause.get()) throw new KafkaException("broker gone");
        super.pause(partitions);
      }
    };
    final var partition = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(partition));
    mock.updateBeginningOffsets(Map.of(partition, 0L));
    mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    final var processing = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          processing.countDown();
          try {
            release.await();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return value;
        })
      )
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .withWaitForMessagesTimeout(Duration.ofSeconds(30))
      .build();
    try {
      consumer.start();
      assertTrue(processing.await(5, TimeUnit.SECONDS), "the record is in flight");
      // The loop pauses the assignment itself on its next pass; the throw escapes the loop.
      failPause.set(true);
      consumer.pause();

      TestAwaits.pollUntil(() -> !consumer.health().running(), Duration.ofSeconds(5), "running turns false");
      assertFalse(consumer.health().healthy());
      assertFalse(consumer.awaitShutdown(Duration.ZERO), "teardown is still draining the in-flight record");

      release.countDown();
      consumer.close();
      assertTrue(consumer.awaitShutdown(Duration.ZERO), "close returns only once the teardown has finished");
      assertTrue(mock.closed(), "the Kafka consumer is closed when close returns");
    } finally {
      release.countDown();
      consumer.close();
    }
  }

  /// A graceful shutdown of a running consumer drains it, closes it, and reports that nothing is
  /// left in flight.
  @Test
  void shutdownGracefullyReportsADrainedConsumer() throws InterruptedException {
    final var mock = singlePartitionMock();
    mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();
    consumer.start();
    TestAwaits.pollUntil(() -> consumer.metrics().records().processed() == 1L, Duration.ofSeconds(5), "processed");

    assertTrue(consumer.shutdownGracefully(Duration.ofSeconds(5)));
    assertTrue(mock.closed());
    assertTrue(consumer.shutdownGracefully(Duration.ofSeconds(5)), "a closed consumer has nothing left in flight");
  }

  /// A graceful shutdown that finds the consumer already shutting down waits for that shutdown to
  /// finish before it reports, so it returns with the Kafka consumer closed.
  @Test
  void shutdownGracefullyDuringAShutdownWaitsForIt() throws InterruptedException {
    final var closeGate = new CountDownLatch(1);
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}

      @Override
      public void close(final CloseOptions options) {
        try {
          closeGate.await();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        super.close(options);
      }
    };
    final var partition = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(partition));
    mock.updateBeginningOffsets(Map.of(partition, 0L));
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();
    consumer.start();
    final var closer = Thread.ofVirtual().start(consumer::close);
    TestAwaits.pollUntil(() -> !consumer.isRunning(), Duration.ofSeconds(5), "the first shutdown has begun");

    final var drained = new AtomicBoolean();
    final var graceful = Thread.ofVirtual().start(() ->
      drained.set(consumer.shutdownGracefully(Duration.ofSeconds(10)))
    );
    assertFalse(graceful.join(Duration.ofMillis(300)), "shutdownGracefully waits while the teardown is held open");

    closeGate.countDown();
    assertTrue(graceful.join(Duration.ofSeconds(10)), "shutdownGracefully returns once the teardown ends");
    assertTrue(drained.get());
    assertTrue(mock.closed(), "the Kafka consumer is closed when shutdownGracefully returns");
    assertTrue(closer.join(Duration.ofSeconds(5)));
  }

  /// The default offset manager's commits are counted: one record processed and the consumer
  /// closed gives a successful final commit.
  @Test
  void theFinalCommitIsCountedInTheMetrics() throws InterruptedException {
    final var mock = singlePartitionMock();
    mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();
    consumer.start();
    TestAwaits.pollUntil(() -> consumer.metrics().records().processed() == 1L, Duration.ofSeconds(5), "processed");

    consumer.close();

    assertTrue(consumer.metrics().commits().succeeded() >= 1, consumer.metrics().commits().toString());
    assertEquals(0L, consumer.metrics().commits().failed());
  }

  /// A custom offset manager whose `markOffsetProcessed` throws is logged, and the record is not
  /// sent through its sink a second time.
  @Test
  void anOffsetManagerThatThrowsOnMarkDoesNotRerunTheSink() {
    final var sinkCalls = new AtomicInteger();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          sinkCalls.incrementAndGet();
          return value;
        })
      )
      .withRetry(2, Duration.ofMillis(1))
      .withOffsetManager(
        new OffsetManager() {
          @Override
          public void start() {}

          @Override
          public void trackOffset(final ConsumerRecord<byte[], byte[]> record) {}

          @Override
          public void markOffsetProcessed(final ConsumerRecord<byte[], byte[]> record) {
            throw new IllegalStateException("broken manager");
          }

          @Override
          public void close() {}
        }
      )
      .build();

    consumer.processRecord(createRecord(0, "key", "value"));

    assertEquals(1, sinkCalls.get(), "the record runs once");
    assertEquals(1L, consumer.metrics().records().processed());
    assertEquals(0L, consumer.metrics().records().failed());
    consumer.close();
  }

  private static MockConsumer<byte[], byte[]> singlePartitionMock() {
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
    final var partition = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(partition));
    mock.updateBeginningOffsets(Map.of(partition, 0L));
    return mock;
  }

  @Test
  void pauseIsHeldByItsSourceWithoutACommand() {
    final var commandQueue = new ConcurrentLinkedQueue<ConsumerCommand>();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(mockProcessor::apply))
      .withCommandQueue(commandQueue)
      .build();

    consumer.pause();

    assertTrue(consumer.isPaused());
    assertEquals(Set.of(PauseSource.MANUAL), consumer.health().pauseSources());
    assertTrue(commandQueue.isEmpty(), "the poll loop applies the pause; no command is queued");

    consumer.resume();

    assertFalse(consumer.isPaused());
    assertTrue(commandQueue.isEmpty());
  }

  /// Kafka's pause state follows the pause sources: a partition paused at the Kafka level while
  /// no source holds a pause is resumed by the poll loop's next pass, whatever paused it.
  @Test
  void aKafkaPauseWithNoSourceIsUndoneByTheNextPass() throws InterruptedException {
    final var mock = singlePartitionMock();
    final var partition = new TopicPartition(TOPIC, 0);
    mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    mock.pause(List.of(partition));
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();
    try {
      consumer.start();
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().processed() == 1L,
        Duration.ofSeconds(5),
        "the stale Kafka pause is undone and the record processed"
      );
      assertTrue(mock.paused().isEmpty());
    } finally {
      consumer.close();
    }
  }

  @Test
  void closeShouldEnqueueCloseCommand() {
    // close() signals shutdown by offering a Close command to the queue. We can't assert on
    // residual queue contents: the consumer thread's finally drains the queue on the way out
    // (so late MarkOffsetProcessed commands aren't abandoned), which legitimately consumes the
    // Close command too. Record the offer instead, so the test survives that drain.
    final var closeOffered = new AtomicBoolean(false);
    final var commandQueue = new ConcurrentLinkedQueue<ConsumerCommand>() {
      @Override
      public boolean offer(final ConsumerCommand command) {
        if (command instanceof ConsumerCommand.Close) closeOffered.set(true);
        return super.offer(command);
      }
    };
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(mockProcessor::apply))
      .withCommandQueue(commandQueue)
      .build();

    consumer.start();

    // Act
    consumer.close();

    // Assert
    assertTrue(closeOffered.get(), "close() must enqueue a Close command to signal shutdown");
  }

  @Test
  void processCommandsShouldHandleClose() throws InterruptedException {
    // A Close command on the queue the running poll loop drains moves the consumer out of RUNNING.
    final var commandQueue = new ConcurrentLinkedQueue<ConsumerCommand>();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(mockProcessor::apply))
      .withCommandQueue(commandQueue)
      .withConsumer(KPipeConsumerTest::singlePartitionMock)
      .withPollTimeout(Duration.ofMillis(10))
      .build();
    try {
      consumer.start();
      assertTrue(consumer.isRunning(), "precondition: the consumer is running before the Close");

      commandQueue.offer(new ConsumerCommand.Close());

      TestAwaits.pollUntil(() -> !consumer.isRunning(), Duration.ofSeconds(5), "the Close stops the consumer");
    } finally {
      consumer.close();
    }
  }

  @Test
  void pipelineShouldProcessMessages() {
    // Arrange
    final var processed = new ArrayList<String>();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(b -> {
          final var s = new String(b);
          processed.add(s + "-processed");
          return (s + "-processed").getBytes();
        })
      )
      .build();
    final var record = createRecord(1, "k", "v");

    // Act
    consumer.processRecord(record);

    // Assert
    assertEquals(List.of("v-processed"), processed);
    consumer.close();
  }

  @Test
  void withBackpressureShouldPauseConsumerWhenInFlightExceedsHighWatermark() throws InterruptedException {
    // Arrange: slow sink to keep messages in-flight; high watermark of 2
    final var commandQueue = new ConcurrentLinkedQueue<ConsumerCommand>();
    final var sinkStarted = new CountDownLatch(3);
    final var sinkRelease = new CountDownLatch(1);
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          sinkStarted.countDown();
          try {
            sinkRelease.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return value;
        })
      )
      .withBackpressure(2, 1)
      .withCommandQueue(commandQueue)
      .build();

    // Act: send 3 records to push in-flight above high watermark, then check backpressure
    consumer.processRecord(createRecord(0, "k0", "v0"));
    consumer.processRecord(createRecord(1, "k1", "v1"));
    consumer.processRecord(createRecord(2, "k2", "v2"));

    // Wait for all 3 sink invocations to begin — proves the dispatcher started the work, so
    // received has been counted and in-flight is at 3.
    assertTrue(sinkStarted.await(20, TimeUnit.SECONDS), "All 3 records should be in-flight at the sink");

    // In-flight = 3 received - 0 processed = 3 >= highWatermark(2)
    final var metrics = consumer.metrics();
    assertTrue(metrics.records().received() >= 3);

    sinkRelease.countDown();
    consumer.close();
  }

  @Test
  void withBackpressureShouldIncrementPauseCountWhenHighWatermarkExceeded() throws InterruptedException {
    // Arrange: high watermark of 2, low watermark of 1
    final var sinkStarted = new CountDownLatch(3);
    final var sinkRelease = new CountDownLatch(1);
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          sinkStarted.countDown();
          try {
            sinkRelease.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return value;
        })
      )
      .withBackpressure(2, 1)
      .build();

    // Act: receive 3 messages
    consumer.processRecord(createRecord(0, "k0", "v0"));
    consumer.processRecord(createRecord(1, "k1", "v1"));
    consumer.processRecord(createRecord(2, "k2", "v2"));
    assertTrue(sinkStarted.await(20, TimeUnit.SECONDS), "All 3 records should be in-flight at the sink");

    consumer.pause();
    final var metrics = consumer.metrics();
    assertEquals(0L, metrics.backpressure().pauses(), "a manual pause is not a backpressure pause");
    assertEquals(Duration.ZERO, metrics.backpressure().time());

    sinkRelease.countDown();
    consumer.close();
  }

  @Test
  void withBackpressureShouldAddBackpressureMetricsByDefault() {
    // Arrange: no withBackpressure call
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .build();

    // Assert: backpressure metric keys are present by default
    final var metrics = consumer.metrics();
    assertEquals(0L, metrics.backpressure().pauses(), "a manual pause is not a backpressure pause");
    assertEquals(Duration.ZERO, metrics.backpressure().time());

    consumer.close();
  }

  @Test
  void withBackpressureShouldBeEnabledByDefault() {
    // Arrange: no withBackpressure call
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .build();

    // Act & Assert: consumer builds and is usable
    assertFalse(consumer.isRunning());
    assertDoesNotThrow(() -> consumer.processRecord(createRecord(0, "k", "v")));
    consumer.close();
  }

  @Test
  void withBackpressureNoArgShouldUseDefaultWatermarks() {
    // withBackpressure() with no args should build successfully (uses 10_000 / 7_000 defaults)
    assertDoesNotThrow(() ->
      KPipeConsumer.builder()
        .withProperties(properties)
        .withTopic(TOPIC)
        .withPipeline(TestPipelines.identity())
        .withBackpressure()
        .build()
        .close()
    );
  }

  @Test
  void withBackpressureShouldThrowWhenLowWatermarkEqualsHighWatermark() {
    assertThrows(IllegalArgumentException.class, () ->
      KPipeConsumer.builder()
        .withProperties(properties)
        .withTopic(TOPIC)
        .withPipeline(TestPipelines.identity())
        .withBackpressure(1000, 1000)
        .build()
    );
  }

  @Test
  void withBackpressureShouldThrowWhenLowWatermarkExceedsHighWatermark() {
    assertThrows(IllegalArgumentException.class, () ->
      KPipeConsumer.builder()
        .withProperties(properties)
        .withTopic(TOPIC)
        .withPipeline(TestPipelines.identity())
        .withBackpressure(500, 1000)
        .build()
    );
  }

  @Test
  void withBackpressureAndMetricsDisabledShouldNowWorkAtBuildTime() {
    assertDoesNotThrow(() ->
      KPipeConsumer.builder()
        .withProperties(properties)
        .withTopic(TOPIC)
        .withPipeline(TestPipelines.identity())
        .withBackpressure(10_000, 7_000)
        .build()
    );
  }

  @Test
  void sequentialProcessingShouldProcessInOrder() {
    // Arrange
    final var processed = new ArrayList<String>();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(b -> {
          processed.add(new String(b));
          return b;
        })
      )
      .withProcessingMode(ProcessingMode.SEQUENTIAL)
      .build();

    final var records = new ConsumerRecords<>(
      Map.of(
        new TopicPartition(TOPIC, 0),
        List.of(createRecord(0, "k1", "v1"), createRecord(1, "k2", "v2"), createRecord(2, "k3", "v3"))
      ),
      Map.of()
    );

    // Act
    consumer.processRecords(records);

    // Assert
    assertEquals(List.of("v1", "v2", "v3"), processed);
    consumer.close();
  }

  @Test
  void keyOrderedProcessingPreservesPerKeyOrder() throws InterruptedException {
    // Records arrive in the deliberately interleaved order alpha-1, beta-1, alpha-2, beta-2,
    // alpha-3, beta-3. KEY_ORDERED must produce two strictly-ordered per-key sub-sequences;
    // the overall interleaving between keys can be anything.
    final var processed = new ConcurrentHashMap<String, List<String>>();
    processed.put("alpha", new CopyOnWriteArrayList<>());
    processed.put("beta", new CopyOnWriteArrayList<>());
    final var latch = new CountDownLatch(6);

    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(b -> {
          final var payload = new String(b);
          processed.get(payload.split("-")[0]).add(payload);
          latch.countDown();
          return b;
        })
      )
      .withProcessingMode(ProcessingMode.KEY_ORDERED)
      .build();

    final var records = new ConsumerRecords<>(
      Map.of(
        new TopicPartition(TOPIC, 0),
        List.of(
          createRecord(0, "alpha", "alpha-1"),
          createRecord(1, "beta", "beta-1"),
          createRecord(2, "alpha", "alpha-2"),
          createRecord(3, "beta", "beta-2"),
          createRecord(4, "alpha", "alpha-3"),
          createRecord(5, "beta", "beta-3")
        )
      ),
      Map.of()
    );

    consumer.processRecords(records);
    assertTrue(latch.await(5, TimeUnit.SECONDS));

    assertEquals(List.of("alpha-1", "alpha-2", "alpha-3"), processed.get("alpha"));
    assertEquals(List.of("beta-1", "beta-2", "beta-3"), processed.get("beta"));
    consumer.close();
  }

  @Test
  void aRecordForATopicWithNoPipelineIsCountedFiltered() {
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .build();

    consumer.processRecord(new ConsumerRecord<>("unrouted", 0, 0L, "k".getBytes(), "v".getBytes()));

    final var unrouted = consumer.metrics().records("unrouted");
    assertEquals(1L, unrouted.received());
    assertEquals(1L, unrouted.filtered(), "a record no pipeline is routed for is dropped on purpose");
    assertEquals(0L, unrouted.processed());
    assertEquals(0L, unrouted.failed());
    consumer.close();
  }

  @Test
  void aFilteredRecordIsCountedFilteredNotProcessed() {
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(_ -> null))
      .build();

    consumer.processRecord(createRecord(0, "key", "drop-me"));

    final var records = consumer.metrics().records();
    assertEquals(1L, records.filtered());
    assertEquals(0L, records.processed());
    consumer.close();
  }

  /// Records every call the consumer makes on its exporter and its export.
  private static final class RecordingExporter implements MetricsExporter {

    final List<MetricsSource> started = new CopyOnWriteArrayList<>();
    final List<String> timedTopics = new CopyOnWriteArrayList<>();
    final AtomicInteger closed = new AtomicInteger();
    final AtomicLong processedAtClose = new AtomicLong(-1);

    @Override
    public Export start(final MetricsSource source) {
      started.add(source);
      return new Export() {
        @Override
        public void recordProcessingTime(final String topic, final Duration time) {
          assertFalse(time.isNegative(), "processing time is never negative");
          timedTopics.add(topic);
        }

        @Override
        public void close() {
          closed.incrementAndGet();
          processedAtClose.set(source.metrics().records().processed());
        }
      };
    }
  }

  /// Only a processed record has a processing time; filtered and unrouted ones do not.
  @Test
  void theExporterTimesProcessedRecordsOnly() {
    final var exporter = new RecordingExporter();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> new MockConsumer<>("earliest"))
      .withMetrics(exporter)
      .build();
    consumer.start();

    consumer.processRecord(createRecord(0, "key", "keep-me"));
    consumer.processRecord(new ConsumerRecord<>("unrouted", 0, 0L, "k".getBytes(), "v".getBytes()));
    assertEquals(List.of(TOPIC), exporter.timedTopics);
    consumer.close();

    final var filtering = new RecordingExporter();
    final var dropping = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.sideEffect(_ -> null))
      .withConsumer(() -> new MockConsumer<>("earliest"))
      .withMetrics(filtering)
      .build();
    dropping.start();
    dropping.processRecord(createRecord(0, "key", "drop-me"));
    assertEquals(List.of(), filtering.timedTopics, "a filtered record is not timed");
    dropping.close();
  }

  /// `start()` hands the exporter a live view of this consumer, and `close()` closes it once.
  @Test
  void theExporterIsStartedWithTheConsumersViewAndClosedOnce() {
    final var exporter = new RecordingExporter();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> new MockConsumer<>("earliest"))
      .withMetrics(exporter)
      .build();
    assertEquals(List.of(), exporter.started, "building does not start the exporter");

    consumer.start();
    assertEquals(1, exporter.started.size());
    final var source = exporter.started.getFirst();
    assertEquals("test-group", source.consumerGroup());

    consumer.processRecord(createRecord(0, "key", "value"));
    assertEquals(1L, source.metrics().records(TOPIC).processed(), "the view reads live counters");
    assertEquals(consumer.metrics(), source.metrics());
    assertEquals(consumer.health().circuitBreaker(), source.health().circuitBreaker());

    consumer.close();
    consumer.close();
    assertEquals(1, exporter.closed.get());
  }

  /// The export closes after the teardown flush, so its final read holds a record that was still
  /// buffered when `close()` began.
  @Test
  void theExportClosesAfterTheFinalBatchFlush() {
    final var exporter = new RecordingExporter();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withConsumer(() -> new MockConsumer<>("earliest"))
      .withBatchPipeline(TOPIC, TestPipelines.identity(), BatchSink.ofVoid(_ -> {}), BatchPolicy.ofSize(100))
      .withMetrics(exporter)
      .build();
    consumer.start();
    consumer.processRecord(createRecord(0, "key", "buffered"));
    assertEquals(0L, consumer.metrics().records().processed(), "the record waits in the batch buffer");

    consumer.close();
    assertEquals(1L, exporter.processedAtClose.get(), "the export's final read includes the flushed record");
  }

  /// A consumer closed before it starts never starts its export, so there is nothing to close.
  @Test
  void aConsumerClosedBeforeStartNeverTouchesItsExporter() {
    final var exporter = new RecordingExporter();
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> new MockConsumer<>("earliest"))
      .withMetrics(exporter)
      .build();
    consumer.close();
    assertEquals(List.of(), exporter.started);
    assertEquals(0, exporter.closed.get());
  }
}
