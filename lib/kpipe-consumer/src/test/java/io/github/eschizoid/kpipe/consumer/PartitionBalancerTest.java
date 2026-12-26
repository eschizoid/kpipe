package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/// Which partitions the next poll skips, given the records in flight and the records left to read.
class PartitionBalancerTest {

  private static final int POLL_SIZE = 10;
  private static final int LIMIT = 100;
  private static final TopicPartition FIRST = new TopicPartition("orders", 0);
  private static final TopicPartition SECOND = new TopicPartition("orders", 1);
  private static final TopicPartition OTHER_TOPIC = new TopicPartition("payments", 0);

  private long inFlight = LIMIT - POLL_SIZE;
  private final AtomicInteger completions = new AtomicInteger();
  private final PartitionBalancer balancer = new PartitionBalancer(
    POLL_SIZE,
    LIMIT,
    () -> inFlight,
    completions::incrementAndGet
  );
  private final MockConsumer<byte[], byte[]> kafka = new MockConsumer<>("earliest");

  @BeforeEach
  void everyPartitionHasRecordsLeft() {
    assign(FIRST, SECOND, OTHER_TOPIC);
    recordsLeft(FIRST, 100);
    recordsLeft(SECOND, 100);
    recordsLeft(OTHER_TOPIC, 100);
  }

  @Test
  void aPartitionOnePollAheadOfTheLeastLoadedIsSkipped() {
    start(FIRST, POLL_SIZE);

    assertEquals(List.of(FIRST), balancer.ahead(kafka));
  }

  /// Skipping a partition with slow records while there is room for more would leave it unused.
  @Test
  void nothingIsSkippedWhileTheNextPollCannotFillTheLimit() {
    inFlight = LIMIT - POLL_SIZE - 1;
    start(FIRST, LIMIT - POLL_SIZE - 1);

    assertEquals(List.of(), balancer.ahead(kafka));
  }

  @Test
  void aPartitionLessThanOnePollAheadIsNotSkipped() {
    start(FIRST, POLL_SIZE - 1);

    assertEquals(List.of(), balancer.ahead(kafka));
  }

  @Test
  void theLeadCountsFromTheLeastLoadedPartitionNotFromZero() {
    start(FIRST, 2 * POLL_SIZE - 1);
    start(SECOND, POLL_SIZE);
    start(OTHER_TOPIC, POLL_SIZE);

    assertEquals(List.of(), balancer.ahead(kafka));
  }

  @Test
  void aPartitionReadToItsEndHoldsBackNoOther() {
    start(FIRST, 3 * POLL_SIZE);
    start(SECOND, 3 * POLL_SIZE);
    recordsLeft(OTHER_TOPIC, 0);

    assertEquals(List.of(), balancer.ahead(kafka));
  }

  @Test
  void nothingIsSkippedWhenNoPartitionHasRecordsLeft() {
    start(FIRST, POLL_SIZE);
    recordsLeft(FIRST, 0);
    recordsLeft(SECOND, 0);
    recordsLeft(OTHER_TOPIC, 0);

    assertEquals(List.of(), balancer.ahead(kafka));
  }

  @Test
  void aFinishedRecordIsNoLongerCountedAndReportsItsCompletion() {
    final var callbacks = start(FIRST, POLL_SIZE);

    callbacks.getFirst().run();

    assertEquals(List.of(), balancer.ahead(kafka));
    assertEquals(1, completions.get());
  }

  @Test
  void theSamePartitionNumberInAnotherTopicIsCountedOnItsOwn() {
    start(FIRST, POLL_SIZE / 2);
    start(OTHER_TOPIC, POLL_SIZE / 2);

    assertEquals(List.of(), balancer.ahead(kafka));

    start(OTHER_TOPIC, POLL_SIZE / 2);

    assertEquals(List.of(OTHER_TOPIC), balancer.ahead(kafka));
  }

  @Test
  void aPartitionThatWasTakenAwayIsNeitherSkippedNorRemembered() {
    start(FIRST, POLL_SIZE);
    assign(SECOND, OTHER_TOPIC);

    assertEquals(List.of(), balancer.ahead(kafka));

    assign(FIRST, SECOND, OTHER_TOPIC);
    start(FIRST, POLL_SIZE - 1);

    assertEquals(List.of(), balancer.ahead(kafka));
  }

  private void assign(final TopicPartition... partitions) {
    kafka.assign(List.of(partitions));
    for (final var partition : partitions) kafka.updateBeginningOffsets(Map.of(partition, 0L));
  }

  private void recordsLeft(final TopicPartition partition, final long count) {
    kafka.updateEndOffsets(Map.of(partition, count));
  }

  private List<Runnable> start(final TopicPartition partition, final int count) {
    return IntStream.range(0, count)
      .mapToObj(offset ->
        balancer.started(
          new ConsumerRecord<>(partition.topic(), partition.partition(), offset, new byte[0], new byte[0])
        )
      )
      .toList();
  }
}
