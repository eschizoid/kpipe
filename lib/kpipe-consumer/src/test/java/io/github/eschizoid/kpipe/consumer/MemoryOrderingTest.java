package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledOnOs;

/// What one thread wrote is visible to the thread it hands work to, on a CPU that reorders memory
/// accesses. An x86 CPU never shows a write before an earlier one, so these tests mean the most on
/// arm64, where CI runs them with many more rounds. Fray, which covers thread interleavings, does
/// not model reordering at all.
class MemoryOrderingTest {

  private static final String TOPIC = "orders";
  private static final int ROUNDS = Integer.getInteger("kpipe.memoryOrderingRounds", 200);
  /// Without its synchronization the pause goes wrong far less often than a plain hand-over, so it
  /// takes more rounds to see it. An x86 CPU shows it as well, and more often than an arm64 one,
  /// so the normal build is what guards it.
  private static final int PAUSE_ROUNDS = Math.max(10_000, 10 * ROUNDS);
  private static final int STATES_PER_ROUND = 1_000;
  /// Long enough for the other thread to wake up at the start of a round.
  private static final int SPINS = 10_000;

  /// What a record's processing leaves behind. The tests write and read it with plain accesses,
  /// which order nothing.
  private static final class Effect {

    final AtomicInteger value = new AtomicInteger();
    /// Wider than a cache line, which is 128 bytes on some arm64 CPUs, so that two effects never
    /// share one.
    private final long[] padding = new long[32];
  }

  /// Shows that this machine and this harness can catch a reordering: the same hand-over without
  /// any synchronization has to go wrong. If it never does, the tests below prove nothing here. It
  /// runs only where the number of rounds is set, which is the arm64 CI job: with few rounds, or
  /// next to other tests, it can miss the reordering on a machine that does reorder.
  @Test
  @EnabledOnOs(architectures = "aarch64")
  @EnabledIfSystemProperty(named = "kpipe.memoryOrderingRounds", matches = "\\d+")
  void aPlainHandOverIsSeenOutOfOrder() throws Exception {
    final class State {

      final Effect effect = new Effect();
      final Effect announcement = new Effect();
      boolean stale;
    }

    // Opaque accesses, unlike plain ones, are not reordered by the compiler here. What goes wrong
    // is the CPU's doing.
    final var broken = race(
      ROUNDS,
      _ -> new State(),
      state -> {
        state.effect.value.setOpaque(1);
        state.announcement.value.setOpaque(1);
      },
      state -> {
        cache(state.effect);
        await(() -> state.announcement.value.getOpaque() == 1);
        final var announced = state.announcement.value.getOpaque();
        state.stale = announced == 1 && state.effect.value.getOpaque() == 0;
      },
      state -> state.stale
    );

    System.out.println("plain hand-over: " + broken + " of " + (long) ROUNDS * STATES_PER_ROUND + " out of order");
    assertTrue(broken > 0, "no reordering seen, so the other tests of this class cannot fail here");
  }

  /// A commit that passes a record happens after everything the record's processing wrote.
  @Test
  void aCommitThatPassesARecordSeesWhatItDid() throws Exception {
    final var partition = new TopicPartition(TOPIC, 0);

    final class State {

      final OffsetLedger ledger = new OffsetLedger();
      final Effect effect = new Effect();
      boolean stale;

      State() {
        ledger.track(TOPIC, 0, 0L);
      }
    }

    final var broken = race(
      ROUNDS,
      _ -> new State(),
      state -> {
        state.effect.value.setPlain(1);
        state.ledger.markProcessed(TOPIC, 0, 0L);
      },
      state -> {
        cache(state.effect);
        final var passed = await(() -> state.ledger.frontier(partition).equals(OptionalLong.of(1L)));
        state.stale = passed && state.effect.value.getPlain() == 0;
      },
      state -> state.stale
    );

    assertEquals(0, broken);
  }

  /// A record that finishes while the consumer pauses either sees the pause and wakes the consumer,
  /// or is seen by the consumer, which then does not pause. If each missed the other, the consumer
  /// would wait with nothing in flight.
  @Test
  void aPauseAndTheLastRecordNeverMissEachOther() throws Exception {
    final class State {

      final AtomicLong inFlight = new AtomicLong(1);
      final ConsumerHealthController health = new ConsumerHealthController(
        new BackpressureController(1, 0, inFlight::get),
        null,
        null,
        new ConsumerHealthController.PauseLifecycleHook() {
          @Override
          public void onPause() {}

          @Override
          public void onResume() {}
        },
        ConsumerHealthController.HealthMetricsObserver.NOOP
      );
      /// How long the record runs on once the consumer begins to pause. It differs from
      /// state to state, so that some records finish just as the pause is held.
      final int delay;
      boolean woken;

      State(final int index) {
        delay = index;
      }
    }

    final var logger = Logger.getLogger(ConsumerHealthController.class.getName());
    final var level = logger.getLevel();
    logger.setLevel(Level.OFF);
    try {
      final var broken = race(
        PAUSE_ROUNDS,
        State::new,
        state -> state.health.tickBackpressure(),
        state -> {
          // Takes the pause flag into this CPU's cache, so that the write that sets it is
          // slow.
          if (state.health.heldByBackpressure()) Thread.onSpinWait();
          for (int i = 0; i < state.delay; i++) state.inFlight.getOpaque();
          state.inFlight.decrementAndGet();
          state.woken = state.health.backpressureDrained();
        },
        state -> state.health.heldByBackpressure() && !state.woken
      );

      assertEquals(0, broken);
    } finally {
      logger.setLevel(level);
    }
  }

  /// Records with the same key run one after the other, on different threads, so code that keeps
  /// something per key needs no synchronization of its own.
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aRecordSeesWhatTheOneBeforeItDidForItsKey() throws Exception {
    final var keys = 8;
    final var records = ROUNDS * STATES_PER_ROUND;
    final var perKey = IntStream.range(0, keys)
      .mapToObj(_ -> new Effect())
      .toArray(Effect[]::new);
    final var consumerRecords = IntStream.range(0, keys)
      .mapToObj(key -> new ConsumerRecord<>(TOPIC, 0, key, new byte[] { (byte) key }, new byte[0]))
      .toList();
    try (final var dispatcher = new KeyOrderedDispatcher(keys)) {
      for (int i = 0; i < records; i++) {
        final var effect = perKey[i % keys];
        dispatcher.dispatch(
          consumerRecords.get(i % keys),
          () -> effect.value.setPlain(effect.value.getPlain() + 1),
          () -> {}
        );
        // Lets queues run empty, so that a key keeps moving to a new thread.
        while (dispatcher.drainableCount() > keys) Thread.onSpinWait();
      }
      TestAwaits.pollUntil(() -> dispatcher.drainableCount() == 0, Duration.ofSeconds(60), "every record ran");

      for (final var effect : perKey) assertEquals(records / keys, effect.value.getPlain());
    }
  }

  /// Brings `effect` into this CPU's cache with its old value. The other CPU then has to take the
  /// cache line away before its write counts, which gives a later write time to overtake it.
  private static void cache(final Effect effect) {
    if (effect.value.getOpaque() != 0) Thread.onSpinWait();
  }

  /// Spins until `condition` holds, for a bounded number of tries.
  ///
  /// @return whether it held
  private static boolean await(final BooleanSupplier condition) {
    for (int i = 0; i < SPINS; i++) if (condition.getAsBoolean()) return true;
    return false;
  }

  /// One state and whether the thread running `second` has reached it.
  private record Slot<S>(S state, AtomicInteger reached) {}

  /// Runs `first` and `second` at the same time on each of many fresh states and counts the states
  /// that end up `broken`. `first` waits at each state until the other thread is there. That wait
  /// uses opaque accesses, so it orders none of the accesses to the state itself.
  private static <S> long race(
    final int rounds,
    final IntFunction<S> newState,
    final Consumer<S> first,
    final Consumer<S> second,
    final Predicate<S> broken
  ) throws Exception {
    var count = 0L;
    final var start = new CyclicBarrier(2);
    for (int round = 0; round < rounds; round++) {
      final var slots = IntStream.range(0, STATES_PER_ROUND)
        .mapToObj(i -> new Slot<>(newState.apply(i), new AtomicInteger()))
        .toList();
      final var other = CompletableFuture.runAsync(
        () ->
          walk(start, slots, slot -> {
            slot.reached().setOpaque(1);
            second.accept(slot.state());
          }),
        r -> Thread.ofPlatform().daemon().start(r)
      );
      walk(start, slots, slot -> {
        await(() -> slot.reached().getOpaque() == 1);
        first.accept(slot.state());
      });
      other.get(60, TimeUnit.SECONDS);
      count += slots.stream().map(Slot::state).filter(broken).count();
    }
    return count;
  }

  private static <T> void walk(final CyclicBarrier start, final Iterable<T> slots, final Consumer<T> action) {
    try {
      start.await(60, TimeUnit.SECONDS);
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
    for (final var slot : slots) action.accept(slot);
  }
}
