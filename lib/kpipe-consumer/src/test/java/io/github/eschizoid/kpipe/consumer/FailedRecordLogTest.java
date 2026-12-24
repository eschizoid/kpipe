package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchSink;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/// Each log line about a failed record says where it is, as `topic-partition@offset`. Without a
/// dead-letter topic nothing else does.
class FailedRecordLogTest {

  private final List<String> lines = new CopyOnWriteArrayList<>();
  private final List<LogRecord> records = new CopyOnWriteArrayList<>();
  private final Logger logger = Logger.getLogger("io.github.eschizoid.kpipe.consumer");
  private final Handler handler = new Handler() {
    @Override
    public void publish(final LogRecord record) {
      records.add(record);
      if (record.getMessage().contains("ail")) lines.add(record.getMessage());
    }

    @Override
    public void flush() {}

    @Override
    public void close() {}
  };

  @BeforeEach
  void capture() {
    logger.addHandler(handler);
  }

  @AfterEach
  void release() {
    logger.removeHandler(handler);
  }

  @Test
  void aSkippedRecordCanBeFoundAgain() {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "failures");
    props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props)
        .withTopic("orders")
        .withPipeline(
          TestPipelines.sideEffect(_ -> {
            throw new IllegalStateException("boom");
          })
        )
        .withRetry(1, Duration.ofMillis(1))
        .build()
    ) {
      consumer.processRecord(new ConsumerRecord<>("orders", 3, 1_234_567L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    }

    assertEquals(
      List.of(
        "Failed to process orders-3@1234567 after 2 attempt(s)",
        "Record failed for good: orders-3@1234567 after 1 retries: boom"
      ),
      lines
    );
  }

  /// A custom error handler replaces the default line, so the batch route's own line has to do.
  @Test
  void aRecordThatFailedInABatchCanBeFoundAgain() {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "failures");
    props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props)
        .withBatchPipeline(
          "orders",
          TestPipelines.identity(),
          BatchSink.ofVoid(_ -> {
            throw new IllegalStateException("boom");
          }),
          BatchPolicy.ofSize(1)
        )
        .withErrorHandler(_ -> {})
        .build()
    ) {
      consumer.processRecord(new ConsumerRecord<>("orders", 3, 1_234_567L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    }

    assertTrue(lines.contains("Batch failure for orders-3@1234567"), () -> "lines: " + lines);
  }

  /// The stack trace is the only thing that says where a user's handler broke.
  @Test
  void anErrorHandlerThatThrowsIsLoggedWithItsStackTrace() {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "failures");
    props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    final var bug = new IllegalStateException("handler bug");
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props)
        .withTopic("orders")
        .withPipeline(
          TestPipelines.sideEffect(_ -> {
            throw new IllegalStateException("boom");
          })
        )
        .withErrorHandler(_ -> {
          throw bug;
        })
        .build()
    ) {
      consumer.processRecord(new ConsumerRecord<>("orders", 3, 1_234_567L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    }

    assertEquals(
      List.of("Error handler threw while handling the failure of orders-3@1234567"),
      records
        .stream()
        .filter(record -> record.getThrown() == bug)
        .map(LogRecord::getMessage)
        .toList()
    );
  }
}
