package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.OptionalLong;
import java.util.TreeSet;
import java.util.stream.LongStream;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

/// The deterministic tests fix the edges of the array window: shifting, growing and compacting. The
/// property runs random batches against a `TreeSet<Long>` and compares everything observable after
/// each step.
class PendingOffsetSetTest {

  @Test
  void anEmptySetHasNothingToReportOrRemove() {
    final var set = new PendingOffsetSet();

    assertHolds(set);
    assertEquals(OptionalLong.empty(), remove(set, 42L));
  }

  @Test
  void addingAnOffsetTwiceKeepsOne() {
    final var set = setOf(100L, 200L, 300L);
    set.add(100L);
    set.add(200L);
    set.add(300L);

    assertHolds(set, 100L, 200L, 300L);
  }

  @Test
  void anOffsetBelowTheOthersOrBetweenThemIsPutInOrder() {
    final var set = new PendingOffsetSet();
    for (var i = 63L; i >= 0; i -= 2) set.add(i);
    for (var i = 0L; i < 64; i += 2) set.add(i);

    assertHolds(set, LongStream.range(0, 64).toArray());
  }

  @Test
  void anInsertIntoAFullArrayWithRoomAtTheFrontKeepsTheOrder() {
    final var set = new PendingOffsetSet();
    for (var i = 0L; i < 32; i += 2) set.add(i);
    remove(set, LongStream.range(0, 20).toArray());
    set.add(25L);

    assertHolds(set, 20L, 22L, 24L, 25L, 26L, 28L, 30L);
  }

  @Test
  void aBatchRemovesWhatIsPresentAndReportsTheHighest() {
    final var set = setOf(10L, 11L, 12L, 13L, 14L, 15L);

    assertEquals(OptionalLong.of(14L), remove(set, 5L, 11L, 11L, 12L, 14L, 99L));
    assertHolds(set, 10L, 13L, 15L);
  }

  @Test
  void aBatchWithNothingPresentChangesNothing() {
    final var set = setOf(10L, 20L, 30L);

    assertEquals(OptionalLong.empty(), remove(set, 5L));
    assertEquals(OptionalLong.empty(), remove(set, 15L, 25L));
    assertEquals(OptionalLong.empty(), remove(set, 35L));
    assertHolds(set, 10L, 20L, 30L);
  }

  @Test
  void onlyTheFirstElementsOfTheBatchCount() {
    final var set = setOf(1L, 2L, 3L);

    assertEquals(OptionalLong.of(1L), set.removeAll(new long[] { 1L, 2L, 3L }, 1));
    assertHolds(set, 2L, 3L);
  }

  @Test
  void aSetThatWasEmptiedCanBeUsedAgain() {
    final var set = setOf(1L, 2L);
    remove(set, 1L, 2L);
    assertHolds(set);

    set.add(1L);
    assertHolds(set, 1L);
  }

  @Test
  void aWindowThatMovesForwardStaysCorrect() {
    final var set = setOf(0L, 1L, 2L);
    for (var i = 3L; i < 10_000; i++) {
      set.add(i);
      assertEquals(OptionalLong.of(i - 3), remove(set, i - 3));
      assertHolds(set, i - 2, i - 1, i);
    }
  }

  @Test
  void negativeOffsetsAreOrderedToo() {
    assertHolds(setOf(3L, -1L, -5L), -5L, -1L, 3L);
  }

  private record Step(boolean add, List<Long> offsets) {}

  /// A small range of offsets makes duplicates and absent offsets common, and up to 200 steps of up
  /// to 40 offsets make the array grow and compact.
  @Provide
  Arbitrary<List<Step>> steps() {
    final var offsets = Arbitraries.longs().between(0L, 200L).list().ofMinSize(1).ofMaxSize(40);
    return Combinators.combine(Arbitraries.of(true, false), offsets).as(Step::new).list().ofMinSize(1).ofMaxSize(200);
  }

  @Property(tries = 500)
  void behavesLikeASortedSet(@ForAll("steps") final List<Step> steps) {
    final var set = new PendingOffsetSet();
    final var expected = new TreeSet<Long>();

    for (final var step : steps) {
      if (step.add()) {
        step.offsets().forEach(set::add);
        expected.addAll(step.offsets());
      } else {
        final var highest = step.offsets().stream().filter(expected::contains).mapToLong(Long::longValue).max();
        assertEquals(highest, remove(set, step.offsets().stream().mapToLong(Long::longValue).sorted().toArray()));
        step.offsets().forEach(expected::remove);
      }
      assertEquals(expected.size(), set.size());
      assertEquals(expected.stream().mapToLong(Long::longValue).min(), set.lowest());
      assertEquals(expected.stream().mapToLong(Long::longValue).max(), set.highest());
    }
    assertHolds(set, expected.stream().mapToLong(Long::longValue).toArray());
  }

  private static PendingOffsetSet setOf(final long... offsets) {
    final var set = new PendingOffsetSet();
    for (final var offset : offsets) set.add(offset);
    return set;
  }

  private static OptionalLong remove(final PendingOffsetSet set, final long... sorted) {
    return set.removeAll(sorted, sorted.length);
  }

  /// Checks the whole content by taking the lowest offset out until nothing is left, and puts it
  /// back.
  private static void assertHolds(final PendingOffsetSet set, final long... offsets) {
    assertEquals(offsets.length, set.size());
    for (final var offset : offsets) {
      assertEquals(OptionalLong.of(offset), set.lowest());
      assertEquals(OptionalLong.of(offsets[offsets.length - 1]), set.highest());
      remove(set, offset);
    }
    assertEquals(OptionalLong.empty(), set.lowest());
    assertEquals(OptionalLong.empty(), set.highest());
    for (final var offset : offsets) set.add(offset);
  }
}
