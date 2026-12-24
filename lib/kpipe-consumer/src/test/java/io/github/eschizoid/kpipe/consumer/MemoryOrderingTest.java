package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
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
  private static final int STATES_PER_ROUND = 1_000;

  /// What a record's processing leaves behind, as plain memory. It is an object of its own so that
  /// it does not share a cache line with whatever announces it.
  private static final class Effect {

    int value;
    /// Wider than a cache line, which is 128 bytes on some arm64 CPUs.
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

    final var broken = race(
      _ -> new State(),
      state -> {
        state.effect.value = 1;
        state.announcement.value = 1;
      },
      state -> {
        final var announced = state.announcement.value;
        final var effect = state.effect.value;
        state.stale = announced == 1 && effect == 0;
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
      _ -> new State(),
      state -> {
        state.effect.value = 1;
        state.ledger.markProcessed(TOPIC, 0, 0L);
      },
      state -> {
        final var frontier = state.ledger.frontier(partition);
        final var effect = state.effect.value;
        state.stale = frontier.equals(OptionalLong.of(1L)) && effect == 0;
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
      boolean woken;
    }

    final var logger = Logger.getLogger(ConsumerHealthController.class.getName());
    final var level = logger.getLevel();
    logger.setLevel(Level.OFF);
    try {
      final var broken = race(
        _ -> new State(),
        state -> state.health.tickBackpressure(),
        state -> {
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
        dispatcher.dispatch(consumerRecords.get(i % keys), () -> effect.value++, () -> {});
        // Lets queues run empty, so that a key keeps moving to a new thread.
        while (dispatcher.drainableCount() > keys) Thread.onSpinWait();
      }
      TestAwaits.pollUntil(() -> dispatcher.drainableCount() == 0, Duration.ofSeconds(60), "every record ran");

      for (final var effect : perKey) assertEquals(records / keys, effect.value);
    }
  }

  /// Runs `first` and `second` at the same time on each of many fresh states and counts the states
  /// that end up `broken`. Each thread walks the same array, which keeps the two close together
  /// without a barrier per state that would order their memory accesses.
  private static <S> long race(
    final IntFunction<S> newState,
    final Consumer<S> first,
    final Consumer<S> second,
    final Predicate<S> broken
  ) throws Exception {
    var count = 0L;
    final var start = new CyclicBarrier(2);
    for (int round = 0; round < ROUNDS; round++) {
      final var states = IntStream.range(0, STATES_PER_ROUND).mapToObj(newState).toList();
      final var other = CompletableFuture.runAsync(
        () -> walk(start, states, second),
        r -> Thread.ofPlatform().daemon().start(r)
      );
      walk(start, states, first);
      other.get(60, TimeUnit.SECONDS);
      count += states.stream().filter(broken).count();
    }
    return count;
  }

  private static <S> void walk(final CyclicBarrier start, final Iterable<S> states, final Consumer<S> action) {
    try {
      start.await(60, TimeUnit.SECONDS);
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
    for (final var state : states) action.accept(state);
  }
}
