package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.ExtendWith;
import org.pastalab.fray.junit.junit5.FrayTestExtension;
import org.pastalab.fray.junit.junit5.annotations.FrayTest;

/// Races between workers that mark offsets without a lock, the consumer thread that tracks them,
/// and a commit that reads the frontier.
///
/// Each test fails when the step it covers is broken:
///
/// - taking the stack of finished offsets with a read and a separate write, instead of one swap,
///   loses a mark in [#aMarkIsNotLostWhileTheStackIsTaken];
/// - pushing without a compare-and-set loses a mark in [#twoMarksAtOnceBothCount];
/// - tracking an offset again without emptying the stack first counts an old mark in
///   [#anOldMarkNeverCountsForAnOffsetTrackedAgain].
@ExtendWith(FrayTestExtension.class)
@Tag("FrayTest")
class PartitionOffsetsFrayTest {

  private static final String TOPIC = "fray-topic";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

  @FrayTest(iterations = 500)
  void twoMarksAtOnceBothCount() {
    final var offsets = tracked(1L, 2L, 3L);

    FrayScenarios.runConcurrently(() -> offsets.markProcessed(1L), () -> offsets.markProcessed(2L));

    assertEquals(OptionalLong.of(3L), offsets.read().frontier());
    assertEquals(1, offsets.read().pendingCount());
  }

  /// Two marks land around a read that takes the stack. A lost mark would leave its offset pending
  /// for good and hold the frontier there.
  @FrayTest(iterations = 1_000)
  void aMarkIsNotLostWhileTheStackIsTaken() {
    final var offsets = tracked(1L, 2L);

    FrayScenarios.runConcurrently(
      () -> {
        offsets.markProcessed(1L);
        offsets.markProcessed(2L);
      },
      offsets::read
    );

    assertEquals(OptionalLong.of(3L), offsets.read().frontier());
  }

  /// Offset 1 is marked twice and then tracked again, while other threads mark and read. Neither
  /// mark may count for the new record, so the frontier stays at 1.
  @FrayTest(iterations = 1_000)
  void anOldMarkNeverCountsForAnOffsetTrackedAgain() {
    final var offsets = tracked(1L, 2L);
    offsets.markProcessed(1L);
    offsets.markProcessed(1L);

    FrayScenarios.runConcurrently(() -> offsets.track(1L), () -> offsets.markProcessed(2L), offsets::read);

    assertEquals(OptionalLong.of(1L), offsets.read().frontier());
    assertEquals(1, offsets.read().pendingCount());
  }

  /// Offset 1 is unfinished while 2 finishes and 3 arrives. No reading may pass 1.
  @FrayTest(iterations = 1_000)
  void noReadingPassesAnUnfinishedOffset() {
    final var offsets = tracked(1L, 2L);
    final var seen = new AtomicReference<OptionalLong>();

    FrayScenarios.runConcurrently(
      () -> offsets.markProcessed(2L),
      () -> offsets.track(3L),
      () -> seen.set(offsets.read().frontier())
    );

    assertEquals(OptionalLong.of(1L), seen.get());
  }

  /// An offset is tracked while its partition is removed, and is either gone with the rest or the
  /// only one there. The offset that finished before the removal leaves nothing behind.
  @FrayTest(iterations = 1_000)
  void aRemovalLeavesNothingOfWhatWasTrackedBefore() {
    final var ledger = new OffsetLedger();
    ledger.track(TOPIC, 0, 10L);
    ledger.track(TOPIC, 0, 11L);
    ledger.markProcessed(TOPIC, 0, 11L);

    FrayScenarios.runConcurrently(
      () -> ledger.track(TOPIC, 0, 20L),
      () -> ledger.markProcessed(TOPIC, 0, 10L),
      () -> ledger.removePartitions(List.of(PARTITION))
    );

    final var frontier = ledger.frontier(PARTITION);
    assertTrue(frontier.isEmpty() || frontier.getAsLong() == 20L, () -> "the frontier is " + frontier);
  }

  private static PartitionOffsets tracked(final long... offsets) {
    final var partition = new PartitionOffsets(PARTITION);
    for (final var offset : offsets) partition.track(offset);
    return partition;
  }
}
