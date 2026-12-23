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
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// An `Error` thrown while processing a record is a failure of that record: it is not retried, it
/// reaches the error handler as an [UncaughtErrorException], the record's offset advances, and the
/// circuit breaker counts it. Only the JVM's own failures escape.
class ErrorRoutingTest {

  private static final String TOPIC = "errors";
  private static final int RECORDS = 6;

  private static final class MarkingOffsetManager implements OffsetManager {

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
        .withErrorHandler(error -> handled.put(error.record().offset(), error))
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(() -> offsets.marked.size() == RECORDS, Duration.ofSeconds(10), "every offset marked");

      assertEquals(RECORDS, handled.size(), "each record reaches the error handler");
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

  @Test
  void anErrorFromABatchSinkFailsEveryRecordInTheBatch() throws Exception {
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
        .withErrorHandler(error -> handled.put(error.record().offset(), error))
        .withOffsetManager(offsets)
        .withConsumer(() -> seeded(RECORDS))
        .withPollTimeout(Duration.ofMillis(5))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(() -> offsets.marked.size() == RECORDS, Duration.ofSeconds(10), "every offset marked");

      assertEquals(RECORDS, handled.size(), "each record in the batch reaches the error handler");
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

  /// The record is already parked when its error handler runs, so a handler that throws an
  /// `Error` cannot strand the other records in a failed batch.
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
      TestAwaits.pollUntil(() -> offsets.marked.size() == RECORDS, Duration.ofSeconds(10), "every offset marked");

      assertEquals(RECORDS, handlerCalls.get());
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
