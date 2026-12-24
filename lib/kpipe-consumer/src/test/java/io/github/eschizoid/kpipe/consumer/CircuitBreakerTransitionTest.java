package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Delayed;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/// Deterministic state-machine transition tests for the circuit breaker, driven directly through
/// [ConsumerHealthController] with a recording hook (pause-lifecycle + metrics-observer) and a
/// hand-controlled
/// scheduler. No Kafka, no `MockConsumer`, no timing-based `awaitCondition` — every transition is
/// driven by an explicit `recordOutcome(...)` call or by firing the captured probe task by hand, so
/// these assertions are race-free.
///
/// `CircuitBreakerControllerTest` pins the pure `shouldTrip` predicate;
/// `KPipeCircuitBreakerIntegrationTest`
/// drives the happy-path CLOSED → OPEN → HALF_OPEN → CLOSED cycle end-to-end through a live
/// consumer.
/// This file fills the edges neither pins deterministically:
///
///   * HALF_OPEN → OPEN on a failed probe (window restarts, a fresh probe is scheduled).
///   * HALF_OPEN → CLOSED on a successful probe (the window is genuinely reset, not merely
/// re-read).
///   * the trip-rate boundary at the state-machine level (exactly at vs just below threshold).
///   * window-not-full: no trip before `windowSize` samples regardless of failure rate.
///   * the one-shot OPEN → HALF_OPEN probe is a single scheduled task, fired exactly once.
class CircuitBreakerTransitionTest {

  /// Records every hook callback so a test can assert on the exact transition sequence. The
  /// CB-relevant
  /// counters are the ones the state machine drives; pause/resume bookkeeping is recorded too
  /// because a
  /// trip must pause and a successful probe must resume.
  private static class RecordingHook
    implements ConsumerHealthController.PauseLifecycleHook, ConsumerHealthController.HealthMetricsObserver
  {

    final AtomicInteger pauses = new AtomicInteger();
    final AtomicInteger resumes = new AtomicInteger();
    final AtomicInteger trips = new AtomicInteger();
    final List<CircuitBreakerState> stateChanges = new ArrayList<>();

    @Override
    public void onPause() {
      pauses.incrementAndGet();
    }

    @Override
    public void onResume() {
      resumes.incrementAndGet();
    }

    @Override
    public void onBackpressurePause() {}

    @Override
    public void onBackpressureRelease() {}

    @Override
    public void onCircuitBreakerStateChange(final CircuitBreakerState state) {
      if (state == CircuitBreakerState.OPEN) trips.incrementAndGet();
      stateChanges.add(state);
    }
  }

  /// A scheduler that does NOT run anything on its own. It captures each submitted task plus the
  /// delay
  /// so a test can assert how many probe timers were armed and fire them by hand,
  /// deterministically.
  private static final class CapturingScheduler implements ScheduledExecutorService {

    final List<Runnable> scheduled = new ArrayList<>();
    final List<Long> delaysMs = new ArrayList<>();
    int cancelCount = 0;

    /// Fires the most-recently-scheduled task (the live probe) exactly once.
    void fireLatest() {
      scheduled.getLast().run();
    }

    @Override
    public ScheduledFuture<?> schedule(final Runnable command, final long delay, final TimeUnit unit) {
      scheduled.add(command);
      delaysMs.add(unit.toMillis(delay));
      return new NoopFuture();
    }

    private final class NoopFuture implements ScheduledFuture<Object> {

      @Override
      public long getDelay(final TimeUnit unit) {
        return 0;
      }

      @Override
      public int compareTo(final Delayed o) {
        return 0;
      }

      @Override
      public boolean cancel(final boolean mayInterruptIfRunning) {
        cancelCount++;
        return true;
      }

      @Override
      public boolean isCancelled() {
        return false;
      }

      @Override
      public boolean isDone() {
        return false;
      }

      @Override
      public Object get() {
        return null;
      }

      @Override
      public Object get(final long timeout, final TimeUnit unit) {
        return null;
      }
    }

    // ── Unused ScheduledExecutorService surface ─────────────────────────────
    @Override
    public <V> ScheduledFuture<V> schedule(final Callable<V> c, final long d, final TimeUnit u) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(final Runnable c, final long i, final long p, final TimeUnit u) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(final Runnable c, final long i, final long d, final TimeUnit u) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void shutdown() {}

    @Override
    public List<Runnable> shutdownNow() {
      return List.of();
    }

    @Override
    public boolean isShutdown() {
      return false;
    }

    @Override
    public boolean isTerminated() {
      return false;
    }

    @Override
    public boolean awaitTermination(final long timeout, final TimeUnit unit) {
      return true;
    }

    @Override
    public <T> Future<T> submit(final Callable<T> task) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> Future<T> submit(final Runnable task, final T result) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Future<?> submit(final Runnable task) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> List<Future<T>> invokeAll(final Collection<? extends Callable<T>> tasks) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> List<Future<T>> invokeAll(
      final Collection<? extends Callable<T>> tasks,
      final long timeout,
      final TimeUnit unit
    ) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> T invokeAny(final Collection<? extends Callable<T>> tasks) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> T invokeAny(final Collection<? extends Callable<T>> tasks, final long timeout, final TimeUnit unit) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void execute(final Runnable command) {
      throw new UnsupportedOperationException();
    }
  }

  /// Builds a controller wired to the supplied hook + scheduler. windowSize=4, threshold=0.5 keeps
  /// the
  /// arithmetic obvious: a full window of 4 needs 2 failures to hit exactly 50%.
  private static ConsumerHealthController newController(final RecordingHook hook, final CapturingScheduler scheduler) {
    final var cb = new CircuitBreakerController(0.5, 4, Duration.ofMillis(300));
    return new ConsumerHealthController(null, cb, scheduler, hook, hook);
  }

  /// Drives the breaker CLOSED → OPEN by feeding a full window of failures, then asserts the trip
  /// happened. Shared setup for the HALF_OPEN tests.
  private static void tripToOpen(final ConsumerHealthController hc) {
    for (int i = 0; i < 4; i++) outcome(hc, false);
    assertSame(CircuitBreakerState.OPEN, hc.circuitBreakerState(), "full window of failures must trip to OPEN");
  }

  @Test
  void halfOpenProbeFailureReturnsToOpenAndReschedules() {
    final var hook = new RecordingHook();
    final var scheduler = new CapturingScheduler();
    final var hc = newController(hook, scheduler);

    tripToOpen(hc);
    assertEquals(1, scheduler.scheduled.size(), "trip arms exactly one probe timer");
    assertEquals(1, hook.trips.get());

    // Fire the probe timer: OPEN → HALF_OPEN, consumer resumes.
    scheduler.fireLatest();
    assertSame(CircuitBreakerState.HALF_OPEN, hc.circuitBreakerState());

    // The probe record fails → HALF_OPEN → OPEN. Window restarts and a fresh probe is scheduled.
    outcome(hc, false);
    assertSame(CircuitBreakerState.OPEN, hc.circuitBreakerState(), "failed probe must drop back to OPEN");
    assertEquals(2, hook.trips.get(), "a re-trip from HALF_OPEN counts as a trip");
    assertEquals(2, scheduler.scheduled.size(), "a re-trip arms a second probe timer");
  }

  @Test
  void halfOpenProbeSuccessReturnsToClosedAndResetsWindow() {
    final var hook = new RecordingHook();
    final var scheduler = new CapturingScheduler();
    final var hc = newController(hook, scheduler);

    tripToOpen(hc);
    scheduler.fireLatest();
    assertSame(CircuitBreakerState.HALF_OPEN, hc.circuitBreakerState());

    // The probe record succeeds → HALF_OPEN → CLOSED.
    outcome(hc, true);
    assertSame(CircuitBreakerState.CLOSED, hc.circuitBreakerState(), "successful probe must close the breaker");

    // Prove the window was genuinely reset, not merely re-read: a single fresh failure must NOT
    // re-trip
    // even though the pre-reset window was saturated with failures. Three failures fill only 3 of
    // the
    // 4 reset slots, so shouldTrip's full-window guard holds and no second trip fires.
    outcome(hc, false);
    outcome(hc, false);
    outcome(hc, false);
    assertSame(CircuitBreakerState.CLOSED, hc.circuitBreakerState(), "window must be reset after close, not stale");
    assertEquals(1, hook.trips.get(), "no re-trip until the fresh window fills");
  }

  /// A record dispatched before the trip says how the downstream system was then.
  @Test
  void onlyAProbeDecidesWhileHalfOpen() {
    final var scheduler = new CapturingScheduler();
    final var hc = newController(new RecordingHook(), scheduler);
    final var earlier = record();
    assertTrue(hc.admit(earlier));
    tripToOpen(hc);
    assertFalse(hc.admit(record()), "nothing goes through while OPEN");
    scheduler.fireLatest();
    final var probe = record();
    assertTrue(hc.admit(probe));

    hc.recordOutcome(earlier, false);
    hc.recordOutcome(earlier, true);
    hc.recordFinished(earlier);
    assertSame(CircuitBreakerState.HALF_OPEN, hc.circuitBreakerState());
    assertFalse(hc.admit(record()), "the probe is still running");

    hc.recordOutcome(probe, true);
    assertSame(CircuitBreakerState.CLOSED, hc.circuitBreakerState());
    assertTrue(hc.admit(record()));
  }

  @Test
  void aProbeWithoutAnOutcomeMakesRoomForTheNext() {
    final var scheduler = new CapturingScheduler();
    final var hc = newController(new RecordingHook(), scheduler);
    tripToOpen(hc);
    scheduler.fireLatest();
    final var filtered = record();
    assertTrue(hc.admit(filtered));
    assertTrue(hc.awaitingProbe());

    hc.recordFiltered();
    hc.recordFinished(filtered);

    assertSame(CircuitBreakerState.HALF_OPEN, hc.circuitBreakerState());
    assertFalse(hc.awaitingProbe());
    assertTrue(hc.admit(record()));
  }

  /// Filtered records are part of the failure rate: the first failure is one record in four.
  @Test
  void aFilteredRecordCountsAsASuccessWhileClosed() {
    final var hc = newController(new RecordingHook(), new CapturingScheduler());

    for (int i = 0; i < 3; i++) hc.recordFiltered();
    outcome(hc, false);

    assertSame(CircuitBreakerState.CLOSED, hc.circuitBreakerState());
    outcome(hc, false);
    assertSame(CircuitBreakerState.OPEN, hc.circuitBreakerState());
  }

  /// The state changes first and the pause follows, so the poll loop has to see the state.
  @Test
  void anOpenBreakerIsVisibleBeforeItsPause() {
    final var controller = new AtomicReference<ConsumerHealthController>();
    final var openWithoutPause = new AtomicInteger();
    final var hook = new RecordingHook() {
      @Override
      public void onCircuitBreakerStateChange(final CircuitBreakerState state) {
        super.onCircuitBreakerStateChange(state);
        final var hc = controller.get();
        if (state == CircuitBreakerState.OPEN && hc.breakerOpen() && !hc.isPaused()) openWithoutPause.incrementAndGet();
      }
    };
    controller.set(newController(hook, new CapturingScheduler()));

    tripToOpen(controller.get());

    assertEquals(1, openWithoutPause.get());
  }

  /// A probe that is still running from an earlier half-open phase can fail the moment the next
  /// one begins, while the timer is still logging it. The pause it takes must stay, and the
  /// observer must hear of the two changes in their order, because it times the open state.
  @Test
  void aProbeCanFailWhileTheTimerIsStillLoggingTheTransition() {
    final var scheduler = new CapturingScheduler();
    final var hook = new RecordingHook();
    final var breaker = new CircuitBreakerController(0.5, 4, Duration.ofNanos(1));
    final var hc = new ConsumerHealthController(null, breaker, scheduler, hook, hook);
    tripToOpen(hc);
    scheduler.fireLatest();
    final var slowProbe = record();
    assertTrue(hc.admit(slowProbe));
    outcome(hc, false);
    assertEquals(2, hook.trips.get());

    final var logger = Logger.getLogger(ConsumerHealthController.class.getName());
    final var failsTheProbe = new Handler() {
      @Override
      public void publish(final LogRecord record) {
        if (record.getMessage().startsWith("Circuit breaker probing")) hc.recordOutcome(slowProbe, false);
      }

      @Override
      public void flush() {}

      @Override
      public void close() {}
    };
    logger.addHandler(failsTheProbe);
    try {
      scheduler.fireLatest();
    } finally {
      logger.removeHandler(failsTheProbe);
    }

    assertSame(CircuitBreakerState.OPEN, hc.circuitBreakerState());
    assertTrue(hc.isHeldBy(PauseSource.CIRCUIT_BREAKER));
    assertEquals(
      List.of(CircuitBreakerState.HALF_OPEN, CircuitBreakerState.OPEN),
      hook.stateChanges.subList(hook.stateChanges.size() - 2, hook.stateChanges.size())
    );
  }

  @Test
  void tripFiresExactlyAtThresholdWithFullWindow() {
    final var hook = new RecordingHook();
    final var scheduler = new CapturingScheduler();
    final var hc = newController(hook, scheduler);

    // Window of 4: 2 successes then 2 failures → failureRate exactly 0.5 on the 4th (full) sample.
    outcome(hc, true);
    outcome(hc, true);
    outcome(hc, false);
    assertSame(CircuitBreakerState.CLOSED, hc.circuitBreakerState(), "1/4 failure rate must not trip");
    outcome(hc, false);
    assertSame(CircuitBreakerState.OPEN, hc.circuitBreakerState(), "exactly-at-threshold full window must trip");
    assertEquals(1, hook.trips.get());
  }

  @Test
  void noTripJustBelowThresholdWithFullWindow() {
    final var hook = new RecordingHook();
    final var scheduler = new CapturingScheduler();
    final var hc = newController(hook, scheduler);

    // Window of 4: 3 successes, 1 failure → 0.25 failure rate, below the 0.5 threshold. Even with
    // the
    // window full, the breaker must stay CLOSED.
    outcome(hc, true);
    outcome(hc, true);
    outcome(hc, true);
    outcome(hc, false);
    assertSame(CircuitBreakerState.CLOSED, hc.circuitBreakerState(), "0.25 failure rate must not trip a 0.5 breaker");
    assertEquals(0, hook.trips.get());
    assertTrue(scheduler.scheduled.isEmpty(), "no trip → no probe timer armed");
  }

  @Test
  void neverTripsBeforeWindowFillsEvenAtFullFailureRate() {
    final var hook = new RecordingHook();
    final var scheduler = new CapturingScheduler();
    final var hc = newController(hook, scheduler);

    // 3 failures into a window of 4 — 100% failure rate, but the window is not yet full.
    outcome(hc, false);
    outcome(hc, false);
    outcome(hc, false);
    assertSame(CircuitBreakerState.CLOSED, hc.circuitBreakerState(), "must not trip before windowSize samples");
    assertEquals(0, hook.trips.get());

    // The 4th failure fills the window and crosses the threshold → trip.
    outcome(hc, false);
    assertSame(CircuitBreakerState.OPEN, hc.circuitBreakerState(), "trip fires only once the window is full");
    assertEquals(1, hook.trips.get());
  }

  @Test
  void openToHalfOpenProbeIsOneShotAndFiresExactlyOnce() {
    final var hook = new RecordingHook();
    final var scheduler = new CapturingScheduler();
    final var hc = newController(hook, scheduler);

    tripToOpen(hc);

    // A single probe timer is armed at exactly openDuration; not a repeating tick.
    assertEquals(1, scheduler.scheduled.size(), "trip schedules exactly one probe task");
    assertEquals(300L, scheduler.delaysMs.getLast(), "probe delay equals the configured openDuration");
    assertNotNull(scheduler.scheduled.getLast());

    // While OPEN, in-flight outcomes are ignored — only the probe timer leaves OPEN.
    outcome(hc, true);
    outcome(hc, false);
    assertSame(CircuitBreakerState.OPEN, hc.circuitBreakerState(), "outcomes while OPEN must not move the state");
    assertEquals(1, scheduler.scheduled.size(), "no extra probe armed by OPEN-state outcomes");

    // Firing the single probe task transitions OPEN → HALF_OPEN and resumes exactly once.
    final var resumesBefore = hook.resumes.get();
    scheduler.fireLatest();
    assertSame(CircuitBreakerState.HALF_OPEN, hc.circuitBreakerState());
    assertEquals(resumesBefore + 1, hook.resumes.get(), "probe fire resumes the consumer once");
    assertEquals(
      1,
      hook.stateChanges
        .stream()
        .filter(s -> s == CircuitBreakerState.HALF_OPEN)
        .count(),
      "the probe enters HALF_OPEN exactly once"
    );

    // Re-firing the same one-shot task is a clean no-op (lost CAS): no second HALF_OPEN entry, no
    // second resume — the breaker is no longer OPEN.
    scheduler.fireLatest();
    assertSame(CircuitBreakerState.HALF_OPEN, hc.circuitBreakerState(), "re-firing the one-shot probe is a no-op");
    assertEquals(resumesBefore + 1, hook.resumes.get(), "one-shot probe must not resume twice");
  }

  @Test
  void disabledBreakerIgnoresOutcomes() {
    final var hook = new RecordingHook();
    final var scheduler = new CapturingScheduler();
    // No CircuitBreakerController → breaker disabled. recordOutcome must be a clean no-op.
    final var hc = new ConsumerHealthController(null, null, scheduler, hook, hook);

    for (int i = 0; i < 50; i++) outcome(hc, false);

    assertSame(CircuitBreakerState.CLOSED, hc.circuitBreakerState(), "disabled breaker stays CLOSED");
    assertEquals(0, hook.trips.get());
    assertTrue(scheduler.scheduled.isEmpty(), "disabled breaker never schedules a probe");
  }

  @Test
  void fullCycleClosedOpenHalfOpenClosedRecordsStateSequence() {
    final var hook = new RecordingHook();
    final var scheduler = new CapturingScheduler();
    final var hc = newController(hook, scheduler);

    tripToOpen(hc); // CLOSED → OPEN
    scheduler.fireLatest(); // OPEN → HALF_OPEN
    outcome(hc, true); // HALF_OPEN → CLOSED

    assertEquals(
      List.of(CircuitBreakerState.OPEN, CircuitBreakerState.HALF_OPEN, CircuitBreakerState.CLOSED),
      hook.stateChanges,
      "the recovery cycle must emit OPEN, HALF_OPEN, CLOSED in order"
    );
    // shutdown() cancels the probe future; after a successful close the future was nulled, so
    // shutdown
    // is a clean no-op rather than cancelling a stale handle.
    final var cancelsBefore = scheduler.cancelCount;
    hc.shutdown();
    assertEquals(cancelsBefore, scheduler.cancelCount, "no pending probe to cancel after a clean close");
  }

  /// Takes one record through the breaker as the consumer does: admitted, given an outcome, and
  /// finished.
  private static void outcome(final ConsumerHealthController health, final boolean success) {
    final var record = record();
    health.admit(record);
    health.recordOutcome(record, success);
    health.recordFinished(record);
  }

  private static ConsumerRecord<byte[], byte[]> record() {
    return new ConsumerRecord<>("t", 0, 0L, null, null);
  }
}
