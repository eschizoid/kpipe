package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.ExtendWith;
import org.pastalab.fray.junit.junit5.FrayTestExtension;
import org.pastalab.fray.junit.junit5.annotations.FrayTest;

/// Offset-manager read-path races.
///
/// The manager is never started in these scenarios. `start()` schedules a periodic commit task
/// on a `ScheduledThreadPoolExecutor` that lives until the manager is closed, and Fray does not
/// finish an iteration while any thread is still live, so a started manager wedges exploration
/// on the first schedule. Tracking and marking only skip their work once the manager reaches
/// `STOPPED`, so an unstarted manager in `CREATED` exercises the full read/write race.
@ExtendWith(FrayTestExtension.class)
@Tag("FrayTest")
class OffsetManagerFrayTest {

  private static final String TOPIC = "fray-topic";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

  /// A read races the removal that empties the pending window. It sees 100 still pending, or the
  /// window drained and the commit point behind it, and never a moment in between.
  @FrayTest(iterations = 500)
  void frontierReadNeverThrowsWhileTheWindowDrains() {
    final var manager = newManager();
    manager.trackOffset(record(100L));
    final var observed = new AtomicLong(Long.MIN_VALUE);

    FrayScenarios.runConcurrently(
      () -> manager.markOffsetProcessed(record(100L)),
      () -> observed.set(manager.getPartitionState(PARTITION).nextOffsetToCommit())
    );

    final var seen = observed.get();
    assertTrue(
      seen == 100L || seen == 101L,
      () -> "frontier read observed " + seen + ", which is neither the pending offset nor the commit point after it"
    );
  }

  /// A commit reads the frontier while records arrive and finish out of order. Offset 99 is done
  /// and 100 never finishes, so no commit point may pass 100. Reading the pending window before
  /// 100 is tracked and the highest finished offset after 101 is marked would give 102.
  @FrayTest(iterations = 1_000)
  void commitPointNeverPassesARecordTrackedDuringTheRead() {
    final var manager = newManager();
    manager.trackOffset(record(99L));
    manager.markOffsetProcessed(record(99L));
    final var observed = new AtomicLong(Long.MIN_VALUE);

    FrayScenarios.runConcurrently(
      () -> {
        manager.trackOffset(record(100L));
        manager.trackOffset(record(101L));
        manager.markOffsetProcessed(record(101L));
      },
      () -> observed.set(manager.getPartitionState(PARTITION).nextOffsetToCommit())
    );

    assertEquals(100L, observed.get());
  }

  /// A commit reads the frontier while the partition is revoked with 100 unfinished and 101 done.
  /// It sees 100, or nothing once the partition is gone. Seeing the pending window gone and the
  /// highest finished offset still there would give 102.
  @FrayTest(iterations = 1_000)
  void commitPointNeverPassesAnUnfinishedRecordDuringARevoke() {
    final var manager = newManager();
    final var rebalanceListener = manager.createRebalanceListener();
    manager.trackOffset(record(100L));
    manager.trackOffset(record(101L));
    manager.markOffsetProcessed(record(101L));
    final var observed = new AtomicLong(Long.MIN_VALUE);

    FrayScenarios.runConcurrently(
      () -> rebalanceListener.onPartitionsRevoked(List.of(PARTITION)),
      () -> observed.set(manager.getPartitionState(PARTITION).nextOffsetToCommit())
    );

    final var seen = observed.get();
    assertTrue(seen == 100L || seen == -1L, () -> "the read observed " + seen);
  }

  /// Two workers retire offsets on both sides of a permanent gap. Offset 100 is tracked and never
  /// marked, so it is the lowest pending offset for the whole scenario; the workers track and
  /// retire 101 and 102 around it. The commit point must stay pinned at 100 under every schedule.
  ///
  /// This is the at-least-once guarantee stated as an invariant: committing 102 because it
  /// finished would silently discard offset 100 on the next restart, since Kafka resumes from the
  /// committed position and never revisits earlier offsets.
  @FrayTest(iterations = 500)
  void commitPointHoldsAtTheGapWhenTheSuccessorRetires() {
    assertGapHolds(101L, 102L);
  }

  /// The same invariant with both retiring offsets above the gap's immediate successor, so the
  /// pending window has a hole at 101 as well. The frontier rule is "lowest still-pending offset",
  /// not "highest contiguous run", and this pins that distinction.
  @FrayTest(iterations = 500)
  void commitPointHoldsAtTheGapWhenNonAdjacentOffsetsRetire() {
    assertGapHolds(102L, 103L);
  }

  /// A partition revoke races a worker that finishes a record from that partition. Offsets 100 and
  /// 101 are in flight when the revoke starts; the worker marks 101, and 100 never finishes.
  ///
  /// Once the revoke has run, this member no longer owns the partition and must have nothing to
  /// commit for it, whichever side of the revoke the mark lands on. A mark before the revoke is
  /// cleared with the rest of the partition; a mark after it must not bring the partition back,
  /// or the next commit would write 102 for a partition another member owns, past offset 100. The
  /// revoke therefore drops the pending window and the highest finished offset at once.
  @FrayTest(iterations = 500)
  void lateMarkAfterRevokeLeavesNothingToCommit() {
    final var manager = newManager();
    final var rebalanceListener = manager.createRebalanceListener();
    manager.trackOffset(record(100L));
    manager.trackOffset(record(101L));

    FrayScenarios.runConcurrently(
      () -> rebalanceListener.onPartitionsRevoked(List.of(PARTITION)),
      () -> manager.markOffsetProcessed(record(101L))
    );

    final var state = manager.getPartitionState(PARTITION);
    final var seen = state.nextOffsetToCommit();
    final var pending = state.pendingCount() > 0;
    assertTrue(
      seen == -1L && !pending,
      () ->
        "revoke left commit point " +
        seen +
        " with pending=" +
        pending +
        "; a revoked partition must have nothing to commit, or a late mark resurrected it"
    );
  }

  /// Tracks offset 100 and leaves it pending, then has two workers track and retire `first` and
  /// `second` concurrently. The commit frontier must remain at 100 throughout.
  ///
  /// @param first  offset the first worker tracks and retires
  /// @param second offset the second worker tracks and retires
  private static void assertGapHolds(final long first, final long second) {
    final var manager = newManager();
    // Tracked and never marked: the permanent gap that pins the commit point.
    manager.trackOffset(record(100L));

    FrayScenarios.runConcurrently(
      () -> {
        manager.trackOffset(record(first));
        manager.markOffsetProcessed(record(first));
      },
      () -> {
        manager.trackOffset(record(second));
        manager.markOffsetProcessed(record(second));
      }
    );

    assertEquals(
      100L,
      manager.getPartitionState(PARTITION).nextOffsetToCommit(),
      "the commit point advanced past offset 100, which is still pending"
    );
  }

  private static KafkaOffsetManager newManager() {
    final var consumer = new MockConsumer<byte[], byte[]>(OffsetResetStrategy.EARLIEST);
    return KafkaOffsetManager.builder(consumer)
      .withCommitExecutor(offsets -> CompletableFuture.completedFuture(null))
      .build();
  }

  private static ConsumerRecord<byte[], byte[]> record(final long offset) {
    return new ConsumerRecord<>(TOPIC, 0, offset, "k".getBytes(UTF_8), "v".getBytes(UTF_8));
  }
}
