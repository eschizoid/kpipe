package io.github.eschizoid.kpipe.consumer;

import java.util.Arrays;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.common.TopicPartition;

/// The offsets of one partition that are being processed, and the **commit-frontier rule** that
/// follows from them.
///
/// **Marking takes no lock.** Every worker of a partition marks its records here, so a lock would
/// make them wait for each other. A worker instead pushes the offset onto [#finished], a linked
/// stack, with one compare-and-set. Whoever holds this object's monitor takes the whole stack at
/// once and removes its offsets from [#pending]. Every reader does so first, and [#track] does so
/// once every [#TRACKS_PER_DRAIN] records of this partition. The stack therefore holds at most the
/// offsets that were pending after the last drain and those tracked since, plus
/// repeated marks and late ones from an earlier assignment.
///
/// **An offset on the stack still counts as pending** until the stack is taken. The window can
/// therefore hold more than is being processed, but a reading takes the stack first and never
/// passes a record that is still being processed. The window and the highest finished offset change
/// only under the monitor, so a reading takes both from the same moment.
///
/// **A mark counts only for an offset that is pending.** An offset above the highest tracked one is
/// not, so [#markProcessed] drops it. [#track] takes the stack before it tracks an offset at or
/// below the highest tracked one, so a mark that was made before cannot count for it. A mark made
/// while the offset is being tracked again may count.
final class PartitionOffsets {

  private static final int TRACKS_PER_DRAIN = 512;

  /// A finished offset on the stack.
  private static final class Finished {

    private final long offset;
    private Finished next;

    private Finished(final long offset) {
      this.offset = offset;
    }
  }

  /// The state of the partition at one moment.
  ///
  /// @param lowestPending    the lowest offset still being processed
  /// @param highestPending   the highest offset still being processed
  /// @param pendingCount     how many offsets are still being processed
  /// @param highestProcessed the highest finished offset
  record Reading(
    OptionalLong lowestPending,
    OptionalLong highestPending,
    int pendingCount,
    OptionalLong highestProcessed
  ) {
    static final Reading EMPTY = new Reading(OptionalLong.empty(), OptionalLong.empty(), 0, OptionalLong.empty());

    /// The commit-frontier rule: the lowest pending offset if there is one, since a commit must not
    /// pass a record that is still being processed; otherwise the offset after the highest finished
    /// one, which is the next offset Kafka should deliver; otherwise nothing.
    ///
    /// @return the offset to commit, or empty if nothing is tracked
    OptionalLong frontier() {
      if (lowestPending.isPresent()) return lowestPending;
      return highestProcessed.isPresent() ? OptionalLong.of(highestProcessed.getAsLong() + 1) : OptionalLong.empty();
    }
  }

  private final TopicPartition partition;
  private final AtomicReference<Finished> finished = new AtomicReference<>();

  /// Written under the monitor, read by workers without it.
  private volatile long highestTracked = Long.MIN_VALUE;

  // The fields below are guarded by this object's monitor.
  private final PendingOffsetSet pending = new PendingOffsetSet();
  private OptionalLong highestProcessed = OptionalLong.empty();
  private long[] batch = new long[TRACKS_PER_DRAIN];
  private int tracksSinceDrain;

  PartitionOffsets(final TopicPartition partition) {
    this.partition = partition;
  }

  TopicPartition partition() {
    return partition;
  }

  /// Adds an offset that is about to be processed.
  ///
  /// @param offset the offset
  synchronized void track(final long offset) {
    final var highest = highestTracked;
    if (offset <= highest || ++tracksSinceDrain >= TRACKS_PER_DRAIN) drain();
    pending.add(offset);
    if (offset > highest) highestTracked = offset;
  }

  /// Marks an offset as finished. Does nothing if the offset is not pending.
  ///
  /// @param offset the offset
  void markProcessed(final long offset) {
    if (offset > highestTracked) return;
    final var mark = new Finished(offset);
    do {
      mark.next = finished.get();
    } while (!finished.compareAndSet(mark.next, mark));
  }

  synchronized Reading read() {
    drain();
    return new Reading(pending.lowest(), pending.highest(), pending.size(), highestProcessed);
  }

  private void drain() {
    tracksSinceDrain = 0;
    var count = 0;
    for (var mark = finished.getAndSet(null); mark != null; mark = mark.next) {
      if (count == batch.length) batch = Arrays.copyOf(batch, count * 2);
      batch[count++] = mark.offset;
    }
    Arrays.sort(batch, 0, count);
    final var highestRemoved = pending.removeAll(batch, count);
    if (highestRemoved.isEmpty()) return;
    if (highestProcessed.isEmpty() || highestRemoved.getAsLong() > highestProcessed.getAsLong()) {
      highestProcessed = highestRemoved;
    }
  }
}
