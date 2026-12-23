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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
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

  /// One record that never finishes keeps its place in flight and nothing more: the buffers are
  /// flushed around it.
  @ParameterizedTest
  @EnumSource(value = ProcessingMode.class, names = { "PARALLEL", "KEY_ORDERED" })
  void aStuckRecordDoesNotKeepTheBuffersFromFlushing(final ProcessingMode mode) throws Exception {
    final var backlog = 400;
    final var high = 50;
    final var release = new CountDownLatch(1);
    final var first = new AtomicBoolean(true);
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withBatchPipeline(
          TOPIC,
          TestPipelines.sideEffect(value -> {
            if (first.getAndSet(false)) await(release);
            return value;
          }),
          BatchSink.ofVoid(_ -> {}),
          new BatchPolicy(10 * backlog, Duration.ofHours(1))
        )
        .withProcessingMode(mode)
        .withBackpressure(high, 25)
        .withPollTimeout(Duration.ofMillis(5))
        .withConsumer(() -> seeded(backlog, 10))
        .build()
    ) {
      try {
        consumer.start();
        TestAwaits.pollUntil(
          () -> consumer.metrics().records().processed() > backlog - high,
          Duration.ofSeconds(30),
          "the backlog flushed around the stuck record"
        );
      } finally {
        release.countDown();
      }
    }
  }

  /// The records are still being processed when the pause starts, so the flush becomes possible
  /// only when a worker finishes. That worker wakes the poll loop: waiting out the poll timeout at
  /// each pause would take longer than this test allows.
  @ParameterizedTest
  @EnumSource(value = ProcessingMode.class, names = { "PARALLEL", "KEY_ORDERED" })
  void theLastWorkerToFinishWakesThePollLoopToFlush(final ProcessingMode mode) throws Exception {
    final var backlog = 400;
    final var high = 50;
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withBatchPipeline(
          TOPIC,
          TestPipelines.sideEffect(value -> {
            LockSupport.parkNanos(Duration.ofMillis(5).toNanos());
            return value;
          }),
          BatchSink.ofVoid(_ -> {}),
          new BatchPolicy(10 * backlog, Duration.ofHours(1))
        )
        .withProcessingMode(mode)
        .withBackpressure(high, 5)
        .withPollTimeout(Duration.ofSeconds(20))
        .withConsumer(() -> seeded(backlog, 50))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().processed() > backlog - high,
        Duration.ofSeconds(15),
        "the backlog flushed without waiting out a poll timeout"
      );
    }
  }

  /// While one topic's flush is stuck in its sink, the records it took still count in flight and no
  /// other flush can release them. They are above the low watermark on their own, so no flush can
  /// end the pause, and the other topic fills its batches instead of sending its sink each record
  /// as it finishes.
  @ParameterizedTest
  @EnumSource(value = ProcessingMode.class, names = { "PARALLEL", "KEY_ORDERED" })
  void aFlushInProgressDoesNotBreakUpAnotherTopicsBatches(final ProcessingMode mode) throws Exception {
    final var stuckRecords = 60;
    final var otherRecords = 100;
    final var release = new CountDownLatch(1);
    final var batches = new CopyOnWriteArrayList<Integer>();
    final var mock = unsubscribed();
    final var stuck = new TopicPartition("stuck", 0);
    final var other = new TopicPartition("other", 0);
    mock.assign(List.of(stuck, other));
    mock.updateBeginningOffsets(Map.of(stuck, 0L, other, 0L));
    for (int i = 0; i < stuckRecords; i++) mock.addRecord(numbered("stuck", i));
    for (int i = 0; i < otherRecords; i++) mock.addRecord(numbered("other", i));
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withBatchPipeline(
          "stuck",
          TestPipelines.identity(),
          BatchSink.ofVoid(_ -> await(release)),
          new BatchPolicy(stuckRecords, Duration.ofHours(1))
        )
        .withBatchPipeline(
          "other",
          TestPipelines.sideEffect(value -> {
            // One record finishes at a time, so a flush per finished record would show.
            LockSupport.parkNanos(Duration.ofMillis(200 + 5L * Integer.parseInt(new String(value, UTF_8))).toNanos());
            return value;
          }),
          BatchSink.ofVoid(batch -> batches.add(batch.size())),
          new BatchPolicy(50, Duration.ofHours(1))
        )
        .withProcessingMode(mode)
        .withBackpressure(stuckRecords + otherRecords, stuckRecords - 10)
        .withPollTimeout(Duration.ofMillis(5))
        .withConsumer(() -> mock)
        .build()
    ) {
      try {
        consumer.start();
        TestAwaits.pollUntil(
          () -> consumer.metrics().records("other").processed() == otherRecords,
          Duration.ofSeconds(30),
          "the other topic delivered while the first one's sink is stuck"
        );

        assertEquals(List.of(50, 50), batches);
        assertEquals(1L, consumer.metrics().backpressure().pauses());
      } finally {
        release.countDown();
      }
    }
  }

  /// Keys name their topic, because KEY_ORDERED queues records with equal keys together across
  /// topics.
  private static ConsumerRecord<byte[], byte[]> numbered(final String topic, final int i) {
    return new ConsumerRecord<>(topic, 0, i, (topic + i).getBytes(UTF_8), Integer.toString(i).getBytes(UTF_8));
  }

  private static void await(final CountDownLatch latch) {
    try {
      latch.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static MockConsumer<byte[], byte[]> unsubscribed() {
    return new MockConsumer<>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}
    };
  }

  private static MockConsumer<byte[], byte[]> seeded(final int count, final int maxPollRecords) {
    final var mock = unsubscribed();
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
