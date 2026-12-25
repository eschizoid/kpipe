package io.github.eschizoid.kpipe.consumer;

import java.util.Arrays;
import java.util.OptionalLong;

/// A sorted set of offsets, kept as primitive `long`s in one array. [PartitionOffsets] holds the
/// offsets of a partition that are not finished in it.
///
/// The offsets are in `offsets[head, tail)`, ascending and without duplicates. Kafka delivers the
/// offsets of a partition in ascending order and the oldest ones tend to finish first, so the two
/// common operations are cheap: adding a new highest offset writes at `tail`, and removing the
/// lowest ones only moves `head`. The array never shrinks.
///
/// Not thread-safe.
final class PendingOffsetSet {

  private static final int INITIAL_CAPACITY = 16;

  private long[] offsets = new long[INITIAL_CAPACITY];
  private int head;
  private int tail;

  /// Adds `offset`. An offset that is already present is not added again.
  ///
  /// @param offset the offset to add
  void add(final long offset) {
    if (head == tail) head = tail = 0;
    if (head == tail || offset > offsets[tail - 1]) {
      makeRoomAtTail();
      offsets[tail++] = offset;
      return;
    }
    if (Arrays.binarySearch(offsets, head, tail, offset) >= 0) return;
    makeRoomAtTail();
    final var insertion = -Arrays.binarySearch(offsets, head, tail, offset) - 1;
    System.arraycopy(offsets, insertion, offsets, insertion + 1, tail - insertion);
    offsets[insertion] = offset;
    tail++;
  }

  /// Removes every offset of a batch that is present, in one pass over the offsets up to the
  /// batch's highest.
  ///
  /// @param batch offsets in ascending order; duplicates and absent offsets are ignored
  /// @param count how many elements of `batch` to use
  /// @return the highest offset that was removed, or empty if none was present
  OptionalLong removeAll(final long[] batch, final int count) {
    if (count == 0 || head == tail) return OptionalLong.empty();
    final var last = Arrays.binarySearch(offsets, head, tail, batch[count - 1]);
    // Offsets that stay are moved up against the ones above the batch, which do not move.
    var read = last >= 0 ? last : -last - 2;
    var write = read;
    var highestRemoved = OptionalLong.empty();
    for (var next = count - 1; next >= 0 && read >= head; read--) {
      final var offset = offsets[read];
      while (next >= 0 && batch[next] > offset) next--;
      if (next >= 0 && batch[next] == offset) {
        if (highestRemoved.isEmpty()) highestRemoved = OptionalLong.of(offset);
      } else {
        offsets[write--] = offset;
      }
    }
    final var untouched = read - head + 1;
    if (write != read) System.arraycopy(offsets, head, offsets, write - untouched + 1, untouched);
    head = write - untouched + 1;
    return highestRemoved;
  }

  int size() {
    return tail - head;
  }

  /// @return the lowest offset, or empty if the set is
  OptionalLong lowest() {
    return head == tail ? OptionalLong.empty() : OptionalLong.of(offsets[head]);
  }

  /// @return the highest offset, or empty if the set is
  OptionalLong highest() {
    return head == tail ? OptionalLong.empty() : OptionalLong.of(offsets[tail - 1]);
  }

  /// Makes sure `tail` is inside the array. Moving the offsets down is worth it only if that frees
  /// at least half of the array; with less, every few adds would copy them all again.
  private void makeRoomAtTail() {
    if (tail < offsets.length) return;
    final var target = head >= offsets.length / 2 ? offsets : new long[offsets.length * 2];
    System.arraycopy(offsets, head, target, 0, tail - head);
    tail -= head;
    head = 0;
    offsets = target;
  }
}
