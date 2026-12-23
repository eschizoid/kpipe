package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchSink;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// An `Error` thrown while processing a record is a failure of that record: it is not retried, it
/// reaches the error handler as an [UncaughtErrorException], the record's offset advances, and the
/// circuit breaker counts it. Only the JVM's own failures escape.
///
/// A failed record's offset advances when it is parked, before its error handler runs, so a test
/// that counts handler calls waits for both.
class ErrorRoutingTest {

  private static final String TOPIC = "errors";
  private static final int RECORDS = 6;

  private static class MarkingOffsetManager implements OffsetManager {

    final Set<Long> marked = ConcurrentHashMap.newKeySet();

    @Override
    public void start() {}

    @Override
    public void trackOffset(final ConsumerRecord<byte[], byte[]> record) {}

    @Override
    public void markOffsetProcessed(final ConsumerRecord<byte[], byte[]> record) {
      marked.add(record.offset());
    }

    @Override
    public void close() {}
  }

  @ParameterizedTest
  @EnumSource(ProcessingMode.class)
  void anErrorFromAnOperatorFailsTheRecordOnceAndItsOffsetAdvances(final ProcessingMode mode) throws Exception {
    final var attempts = new AtomicInteger();
    final var handlerCalls = new AtomicInteger();
    final var handled = new ConcurrentHashMap<Long, KPipeConsumer.ProcessingError>();
    final var offsets = new MarkingOffsetManager();
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withProcessingMode(mode)
        .withPipeline(
          TestPipelines.sideEffect(_ -> {
            attempts.incrementAndGet();
            throw new StackOverflowError("nested too deeply");
          })
        )
        .withRetry(2, Duration.ofMillis(1))
        .withErrorHandler(error -> {
          handlerCalls.incrementAndGet();
          handled.put(error.record().offset(), error);
        })
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> offsets.marked.size() == RECORDS && handlerCalls.get() == RECORDS,
        Duration.ofSeconds(10),
        "every offset marked and every record handled"
      );

      assertEquals(RECORDS, handled.size(), "each record reaches the error handler");
      assertEquals(RECORDS, handlerCalls.get(), "once");
      assertEquals(RECORDS, attempts.get(), "an Error is not retried");
      handled
        .values()
        .forEach(error -> {
          final var failure = assertInstanceOf(UncaughtErrorException.class, error.exception());
          assertInstanceOf(StackOverflowError.class, failure.getCause());
          assertEquals(0, error.retryCount());
        });
      assertEquals(RECORDS, consumer.metrics().records().failed());
      assertTrue(consumer.isRunning(), "the consumer keeps running");
    }
  }

  @Test
  void errorsCountTowardTheCircuitBreaker() throws Exception {
    final var mock = seeded(RECORDS);
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withProcessingMode(ProcessingMode.SEQUENTIAL)
        .withPipeline(
          TestPipelines.sideEffect(_ -> {
            throw new NoClassDefFoundError("com/example/Missing");
          })
        )
        .withCircuitBreaker(new CircuitBreakerController(0.5, 4, Duration.ofSeconds(30)))
        .withConsumer(() -> mock)
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(() -> !mock.paused().isEmpty(), Duration.ofSeconds(10), "the breaker opens");

      assertEquals(1L, consumer.metrics().circuitBreaker().trips());
    }
  }

  /// The handler throws too, so this also covers an error handler that throws an `Error` while the
  /// whole batch is being failed.
  @Test
  void anErrorFromABatchSinkFailsEveryRecordInTheBatch() throws Exception {
    final var handlerCalls = new AtomicInteger();
    final var handled = new ConcurrentHashMap<Long, KPipeConsumer.ProcessingError>();
    final var offsets = new MarkingOffsetManager();
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withBatchPipeline(
          TOPIC,
          TestPipelines.identity(),
          BatchSink.ofVoid(_ -> {
            throw new AssertionError("sink invariant broken");
          }),
          BatchPolicy.ofSize(RECORDS)
        )
        .withErrorHandler(error -> {
          handlerCalls.incrementAndGet();
          handled.put(error.record().offset(), error);
          throw new AssertionError("handler bug");
        })
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> offsets.marked.size() == RECORDS && handlerCalls.get() == RECORDS,
        Duration.ofSeconds(10),
        "every offset marked and every record handled"
      );

      assertEquals(RECORDS, handled.size(), "each record in the batch reaches the error handler");
      assertEquals(RECORDS, handlerCalls.get(), "once");
      handled
        .values()
        .forEach(error ->
          assertInstanceOf(
            AssertionError.class,
            assertInstanceOf(UncaughtErrorException.class, error.exception()).getCause()
          )
        );
    }
  }

  /// A batch sink that reports every record failed hands each one to the error handler in turn; a
  /// handler that throws an `Error` for one cannot strand the rest.
  @Test
  void anErrorFromTheErrorHandlerDoesNotStrandTheRestOfTheBatch() throws Exception {
    final var handlerCalls = new AtomicInteger();
    final var offsets = new MarkingOffsetManager();
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withBatchPipeline(
          TOPIC,
          TestPipelines.identity(),
          BatchSink.ofVoid(_ -> {
            throw new IllegalStateException("warehouse down");
          }),
          BatchPolicy.ofSize(RECORDS)
        )
        .withErrorHandler(_ -> {
          handlerCalls.incrementAndGet();
          throw new AssertionError("handler bug");
        })
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> offsets.marked.size() == RECORDS && handlerCalls.get() == RECORDS,
        Duration.ofSeconds(10),
        "every offset marked and every record handled"
      );

      assertEquals(RECORDS, handlerCalls.get());
    }
  }

  /// The record is already parked when its error handler runs, so a handler that throws an
  /// `Error` changes nothing else, and the consumer thread keeps running.
  @Test
  void anErrorFromTheErrorHandlerOnTheConsumerThreadChangesNothingElse() throws Exception {
    final var handlerCalls = new AtomicInteger();
    final var offsets = new MarkingOffsetManager();
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withProcessingMode(ProcessingMode.SEQUENTIAL)
        .withPipeline(
          TestPipelines.sideEffect(_ -> {
            throw new IllegalStateException("down");
          })
        )
        .withErrorHandler(_ -> {
          handlerCalls.incrementAndGet();
          throw new AssertionError("handler bug");
        })
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> offsets.marked.size() == RECORDS && handlerCalls.get() == RECORDS,
        Duration.ofSeconds(10),
        "every offset marked and every record handled"
      );

      assertEquals(RECORDS, handlerCalls.get());
      assertTrue(consumer.isRunning());
    }
  }

  /// An attempt observer that parses the payload can overflow where the deserializer did. Its
  /// `Error` is logged and the record still reaches its terminal state.
  @ParameterizedTest
  @EnumSource(ProcessingMode.class)
  void anErrorFromTheAttemptObserverDoesNotStallTheRecord(final ProcessingMode mode) throws Exception {
    final var handlerCalls = new AtomicInteger();
    final var offsets = new MarkingOffsetManager();
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withProcessingMode(mode)
        .withPipeline(
          TestPipelines.sideEffect(_ -> {
            throw new IllegalStateException("down");
          })
        )
        .onAttemptFailed(_ -> {
          throw new StackOverflowError();
        })
        .withErrorHandler(_ -> handlerCalls.incrementAndGet())
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> offsets.marked.size() == RECORDS && handlerCalls.get() == RECORDS,
        Duration.ofSeconds(10),
        "every offset marked and every record handled"
      );

      assertEquals(RECORDS, handlerCalls.get());
      assertTrue(consumer.isRunning());
    }
  }

  @Test
  void anErrorFromTheAttemptObserverDoesNotStallABatch() throws Exception {
    final var handlerCalls = new AtomicInteger();
    final var offsets = new MarkingOffsetManager();
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withBatchPipeline(
          TOPIC,
          TestPipelines.identity(),
          BatchSink.ofVoid(_ -> {
            throw new IllegalStateException("warehouse down");
          }),
          BatchPolicy.ofSize(RECORDS)
        )
        .onAttemptFailed(_ -> {
          throw new StackOverflowError();
        })
        .withErrorHandler(_ -> handlerCalls.incrementAndGet())
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> offsets.marked.size() == RECORDS && handlerCalls.get() == RECORDS,
        Duration.ofSeconds(10),
        "every offset marked and every record handled"
      );

      assertEquals(RECORDS, handlerCalls.get());
    }
  }

  /// A record whose sink succeeded is processed, even when the offset manager then throws an
  /// `Error`: it is not also failed or sent to the dead-letter topic.
  @Test
  void anErrorFromMarkingADeliveredRecordDoesNotFailIt() throws Exception {
    final var producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
    final var offsets = new MarkingOffsetManager() {
      @Override
      public void markOffsetProcessed(final ConsumerRecord<byte[], byte[]> record) {
        throw new AssertionError("manager bug");
      }
    };
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withProcessingMode(ProcessingMode.SEQUENTIAL)
        .withPipeline(TestPipelines.identity())
        .withDeadLetterTopic("errors-dlq")
        .withKafkaProducer(producer)
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().processed() == RECORDS,
        Duration.ofSeconds(10),
        "every record processed"
      );

      assertEquals(0L, consumer.metrics().records().failed());
      assertTrue(producer.history().isEmpty(), "nothing goes to the dead-letter topic");
      assertTrue(consumer.isRunning());
    }
  }

  @Test
  void anErrorFromTrackingAnOffsetDoesNotStopTheConsumer() throws Exception {
    final var offsets = new MarkingOffsetManager() {
      @Override
      public void trackOffset(final ConsumerRecord<byte[], byte[]> record) {
        throw new AssertionError("manager bug");
      }
    };
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withProcessingMode(ProcessingMode.SEQUENTIAL)
        .withPipeline(TestPipelines.identity())
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(() -> offsets.marked.size() == RECORDS, Duration.ofSeconds(10), "every offset marked");

      assertTrue(consumer.isRunning());
    }
  }

  /// A dead-letter send that throws an `Error` is a failed send: the record reaches the error
  /// handler and its offset stays pending.
  @Test
  void anErrorFromTheDeadLetterSendIsAFailedSend() throws Exception {
    final var handlerCalls = new AtomicInteger();
    final var offsets = new MarkingOffsetManager();
    final var producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(final ProducerRecord<byte[], byte[]> record) {
        throw new NoClassDefFoundError("org/example/Missing");
      }
    };
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withProcessingMode(ProcessingMode.SEQUENTIAL)
        .withPipeline(
          TestPipelines.sideEffect(_ -> {
            throw new StackOverflowError();
          })
        )
        .withDeadLetterTopic("errors-dlq")
        .withKafkaProducer(producer)
        .withErrorHandler(_ -> handlerCalls.incrementAndGet())
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(() -> handlerCalls.get() == RECORDS, Duration.ofSeconds(10), "every record handled");

      assertEquals(RECORDS, consumer.metrics().records().dlqFailed());
      assertTrue(offsets.marked.isEmpty(), "a failed dead-letter send leaves the offset pending");
      assertTrue(consumer.isRunning());
    }
  }

  @Test
  void theJvmsOwnFailuresStillEscape() {
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withPipeline(
          TestPipelines.sideEffect(_ -> {
            throw new OutOfMemoryError("heap");
          })
        )
        .withErrorHandler(_ -> {})
        .build()
    ) {
      assertThrows(OutOfMemoryError.class, () ->
        consumer.processRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)))
      );
      assertEquals(0L, consumer.metrics().records().failed());
    }
  }

  private static MockConsumer<byte[], byte[]> seeded(final int count) {
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
    final var partition = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(partition));
    mock.updateBeginningOffsets(Map.of(partition, 0L));
    for (int i = 0; i < count; i++) mock.addRecord(
      new ConsumerRecord<>(TOPIC, 0, i, ("k" + i).getBytes(UTF_8), "v".getBytes(UTF_8))
    );
    return mock;
  }

  private static Properties props() {
    final var p = new Properties();
    p.put("bootstrap.servers", "localhost:9092");
    p.put("group.id", "errors");
    p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    return p;
  }
}
