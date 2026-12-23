package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchSink;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// A backpressure pause always ends, in every processing mode: whatever the consumer is waiting
/// for is work it holds itself, so it gets through any backlog.
class BackpressureLivenessTest {

  private static final String TOPIC = "backlog";
  private static final int POLL = 500;

  /// The backlog is larger than the default high watermark, and nothing about the consumer is
  /// configured but its mode.
  @ParameterizedTest
  @EnumSource(ProcessingMode.class)
  void aBacklogAboveTheHighWatermarkIsProcessed(final ProcessingMode mode) throws Exception {
    final var backlog = (int) BackpressureController.DEFAULT_HIGH_WATERMARK + 4 * POLL;
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withTopic(TOPIC)
        .withPipeline(TestPipelines.identity())
        .withProcessingMode(mode)
        .withConsumer(() -> seeded(backlog, POLL))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().processed() == backlog,
        Duration.ofSeconds(30),
        "the whole backlog processed"
      );

      assertTrue(consumer.health().healthy());
    }
  }

  /// A batch larger than the high watermark can never fill, because the pause stops the fetches
  /// that would fill it. The held buffer is flushed instead of waiting out `maxAge`, which is an
  /// hour here, and no batch outgrows the watermark by more than one poll.
  @ParameterizedTest
  @EnumSource(ProcessingMode.class)
  void aBatchLargerThanTheHighWatermarkIsFlushedByThePause(final ProcessingMode mode) throws Exception {
    final var backlog = 400;
    final var high = 50;
    final var poll = 10;
    final var batches = new CopyOnWriteArrayList<Integer>();
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withBatchPipeline(
          TOPIC,
          TestPipelines.identity(),
          BatchSink.ofVoid(batch -> batches.add(batch.size())),
          new BatchPolicy(10 * backlog, Duration.ofHours(1))
        )
        .withProcessingMode(mode)
        .withBackpressure(high, 5)
        .withPollTimeout(Duration.ofMillis(5))
        .withConsumer(() -> seeded(backlog, poll))
        .build()
    ) {
      consumer.start();
      // What is left once the backlog is fetched stays below the watermark and waits for its age.
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().received() == backlog && consumer.metrics().inFlight() < high,
        Duration.ofSeconds(30),
        "the whole backlog fetched and flushed down below the watermark"
      );

      assertTrue(consumer.metrics().records().processed() > backlog - high);
      batches.forEach(size -> assertTrue(size < high + poll, () -> "batch of " + size));
      assertEquals(0L, consumer.metrics().records().failed());
    }
  }

  private static MockConsumer<byte[], byte[]> seeded(final int count, final int maxPollRecords) {
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
    final var partition = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(partition));
    mock.updateBeginningOffsets(Map.of(partition, 0L));
    mock.updateEndOffsets(Map.of(partition, (long) count));
    mock.setMaxPollRecords(maxPollRecords);
    for (int i = 0; i < count; i++) mock.addRecord(
      new ConsumerRecord<>(TOPIC, 0, i, ("k" + (i % 100)).getBytes(UTF_8), "v".getBytes(UTF_8))
    );
    return mock;
  }

  private static Properties props() {
    final var p = new Properties();
    p.put("bootstrap.servers", "localhost:9092");
    p.put("group.id", "backlog");
    p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    return p;
  }
}
