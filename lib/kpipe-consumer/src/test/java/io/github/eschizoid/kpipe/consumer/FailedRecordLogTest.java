package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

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

/// Each log line about a failed record names its topic, partition and offset, with the offset as
/// Kafka's tools take it. Without a dead-letter topic nothing else says where the record is.
class FailedRecordLogTest {

  private final List<String> lines = new CopyOnWriteArrayList<>();
  private final Logger logger = Logger.getLogger("io.github.eschizoid.kpipe.consumer");
  private final Handler handler = new Handler() {
    @Override
    public void publish(final LogRecord record) {
      if (record.getMessage().contains("ailed")) lines.add(record.getMessage());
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
}
