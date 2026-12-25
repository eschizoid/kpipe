package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.text.MessageFormat;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/// Contract tests for [ConsumerHealthController]. Covers the pause-arbitration bitmask
/// (formerly tested as `PauseCoordinator`), the CB state machine end-to-end (trip → probe →
/// recover), and the backpressure tick dispatch.
class ConsumerHealthControllerTest {

  private ScheduledExecutorService scheduler;
  private RecordingHook hook;

  @BeforeEach
  void setUp() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
    hook = new RecordingHook();
  }

  @AfterEach
  void tearDown() {
    scheduler.shutdownNow();
  }

  // ─────────────────────────── Pause arbitration ────────────────────────────

  @Test
  void requestPauseReturnsTrueOnlyOnTransition() {
    final var health = new ConsumerHealthController(null, null, scheduler, hook, hook);

    assertTrue(health.requestPause(PauseSource.MANUAL), "first request causes transition");
    assertFalse(health.requestPause(PauseSource.MANUAL), "second request idempotent");
    assertFalse(
      health.requestPause(PauseSource.BACKPRESSURE),
      "additional source while already paused does not transition"
    );
  }

  @Test
  void releasePauseTransitionsOnlyOnLastRelease() {
    final var health = new ConsumerHealthController(null, null, scheduler, hook, hook);
    health.requestPause(PauseSource.MANUAL);
    health.requestPause(PauseSource.BACKPRESSURE);

    assertFalse(health.releasePause(PauseSource.MANUAL), "release with another holder pending must not transition");
    assertTrue(health.isPaused(), "still paused because BACKPRESSURE still holds");
    assertTrue(
      health.releasePause(PauseSource.BACKPRESSURE),
      "release of the last holder causes the resume transition"
    );
    assertFalse(health.isPaused());
  }

  @Test
  void pauseSourcesReflectsHeldSet() {
    final var health = new ConsumerHealthController(null, null, scheduler, hook, hook);
    health.requestPause(PauseSource.MANUAL);
    health.requestPause(PauseSource.CIRCUIT_BREAKER);

    assertEquals(EnumSet.of(PauseSource.MANUAL, PauseSource.CIRCUIT_BREAKER), health.pauseSources());
  }

  @Test
  void pauseHookRejectedAsNull() {
    assertThrows(IllegalArgumentException.class, () -> new ConsumerHealthController(null, null, scheduler, null, hook));
  }

  @Test
  void metricsObserverRejectedAsNull() {
    assertThrows(IllegalArgumentException.class, () -> new ConsumerHealthController(null, null, scheduler, hook, null));
  }

  // ─────────────────────────── Circuit breaker ──────────────────────────────

  @Test
  void cbControllerRequiresSchedulerWhenConfigured() {
    final var cb = new CircuitBreakerController(0.5, 10, Duration.ofMillis(500));
    assertThrows(IllegalArgumentException.class, () -> new ConsumerHealthController(null, cb, null, hook, hook));
  }

  @Test
  void recordOutcomeNoopWhenCircuitBreakerDisabled() {
    final var health = new ConsumerHealthController(null, null, scheduler, hook, hook);
    outcome(health, false);
    assertEquals(CircuitBreakerState.CLOSED, health.circuitBreakerState());
    assertEquals(0, hook.trips);
  }

  @Test
  void breakerTripsAndPausesWhenThresholdCrossed() {
    final var cb = new CircuitBreakerController(0.5, 4, Duration.ofMillis(500));
    final var health = new ConsumerHealthController(null, cb, scheduler, hook, hook);

    outcome(health, false);
    outcome(health, false);
    assertEquals(CircuitBreakerState.CLOSED, health.circuitBreakerState(), "window not full yet");
    outcome(health, false);
    outcome(health, false);
    assertEquals(CircuitBreakerState.OPEN, health.circuitBreakerState(), "100% failures over full window trips");

    assertTrue(health.isHeldBy(PauseSource.CIRCUIT_BREAKER));
    assertEquals(1, hook.pauseCalls, "trip fires onPause exactly once");
    assertEquals(1, hook.trips);
  }

  @Test
  void openIgnoresIncomingOutcomes() {
    final var cb = new CircuitBreakerController(0.5, 2, Duration.ofMillis(500));
    final var health = new ConsumerHealthController(null, cb, scheduler, hook, hook);
    outcome(health, false);
    outcome(health, false);
    assertEquals(CircuitBreakerState.OPEN, health.circuitBreakerState());

    // In-flight successes arriving after the trip must not unwedge OPEN — only the probe timer
    // does.
    outcome(health, true);
    outcome(health, true);
    assertEquals(CircuitBreakerState.OPEN, health.circuitBreakerState());
  }

  @Test
  void probeFiresAfterOpenDurationAndHalfOpens() throws InterruptedException {
    final var cb = new CircuitBreakerController(0.5, 2, Duration.ofMillis(150));
    final var health = new ConsumerHealthController(null, cb, scheduler, hook, hook);

    outcome(health, false);
    outcome(health, false);
    assertEquals(CircuitBreakerState.OPEN, health.circuitBreakerState());

    // Probe is scheduled 150ms out; wait for it to fire by latching on the resume hook signal.
    // A bare sleep budget can be exceeded under loaded CI by GC pauses or scheduling jitter.
    assertTrue(hook.awaitResumeCall(Duration.ofSeconds(5)), "probe should have fired and called onResume");
    assertEquals(CircuitBreakerState.HALF_OPEN, health.circuitBreakerState(), "probe should have fired");
    assertEquals(1, hook.resumeCalls, "probe fires onResume exactly once");
  }

  @Test
  void halfOpenSuccessClosesBreaker() throws InterruptedException {
    final var cb = new CircuitBreakerController(0.5, 2, Duration.ofMillis(100));
    final var health = new ConsumerHealthController(null, cb, scheduler, hook, hook);

    outcome(health, false);
    outcome(health, false);
    assertTrue(hook.awaitResumeCall(Duration.ofSeconds(5)), "probe should have fired and called onResume");
    assertEquals(CircuitBreakerState.HALF_OPEN, health.circuitBreakerState());

    outcome(health, true);
    assertEquals(CircuitBreakerState.CLOSED, health.circuitBreakerState());
  }

  @Test
  void halfOpenFailureTripsBreakerAgain() throws InterruptedException {
    final var cb = new CircuitBreakerController(0.5, 2, Duration.ofMillis(100));
    final var health = new ConsumerHealthController(null, cb, scheduler, hook, hook);

    outcome(health, false);
    outcome(health, false);
    assertTrue(hook.awaitResumeCall(Duration.ofSeconds(5)), "probe should have fired and called onResume");
    assertEquals(CircuitBreakerState.HALF_OPEN, health.circuitBreakerState());

    outcome(health, false);
    assertEquals(CircuitBreakerState.OPEN, health.circuitBreakerState());
    assertEquals(2, hook.trips, "the half-open failure should fire another trip");
  }

  @Test
  void shutdownCancelsPendingProbe() throws InterruptedException {
    final var cb = new CircuitBreakerController(0.5, 2, Duration.ofMillis(200));
    final var health = new ConsumerHealthController(null, cb, scheduler, hook, hook);
    outcome(health, false);
    outcome(health, false);
    assertEquals(CircuitBreakerState.OPEN, health.circuitBreakerState());

    health.shutdown();
    Thread.sleep(400);
    assertEquals(CircuitBreakerState.OPEN, health.circuitBreakerState(), "probe should have been cancelled");
  }

  // ─────────────────────────── Backpressure ─────────────────────────────────

  @Test
  void tickBackpressureNoopWhenDisabled() {
    final var health = new ConsumerHealthController(null, null, scheduler, hook, hook);
    health.tickBackpressure();
    assertEquals(0, hook.pauseCalls);
  }

  @Test
  void pauseArbitrationIsTestableWithoutAMetricsFake() {
    // The payoff of splitting the old 7-method Hook into PauseLifecycleHook +
    // HealthMetricsObserver:
    // a test that cares only about pause arbitration supplies a focused 2-method PauseLifecycleHook
    // recorder and the shared no-op HealthMetricsObserver — two DISTINCT adapters, wired
    // independently, with no obligation to stub the five metric callbacks.
    final var pauses = new AtomicInteger();
    final var resumes = new AtomicInteger();
    final ConsumerHealthController.PauseLifecycleHook pauseOnly = new ConsumerHealthController.PauseLifecycleHook() {
      @Override
      public void onPause() {
        pauses.incrementAndGet();
      }

      @Override
      public void onResume() {
        resumes.incrementAndGet();
      }
    };

    final var inflight = new AtomicInteger(0);
    final var bp = new BackpressureController(10, 3, inflight::get);
    final var health = new ConsumerHealthController(
      bp,
      null,
      scheduler,
      pauseOnly,
      ConsumerHealthController.HealthMetricsObserver.NOOP
    );

    inflight.set(15);
    health.tickBackpressure();
    assertEquals(1, pauses.get(), "pause fires through the PauseLifecycleHook alongside a no-op metrics observer");
    assertTrue(health.isPaused());

    inflight.set(2);
    health.tickBackpressure();
    assertEquals(1, resumes.get(), "resume fires through the PauseLifecycleHook");
    assertFalse(health.isPaused());
  }

  @Test
  void aConsumerThatKeepsPausingLogsOncePerIntervalAndCountsEveryPause() {
    try (var log = new BackpressureLogProbe()) {
      log.pause();
      log.resume();
      for (var cycle = 0; cycle < 4; cycle++) {
        log.pause();
        log.resume();
      }
      assertEquals(5, hook.backpressurePauses, "every pause is counted in the metrics");
      assertEquals(2, log.lines.size(), log.lines::toString);
      assertTrue(
        log.lines.getFirst().startsWith("WARNING Backpressure triggered: consumer paused"),
        log.lines::toString
      );
      assertTrue(log.lines.getLast().startsWith("INFO Backpressure resolved: resuming"), log.lines::toString);

      log.clock.addAndGet(BackpressureLog.INTERVAL.toNanos());
      log.pause();
      assertEquals(3, log.lines.size(), log.lines::toString);
      assertTrue(log.lines.getLast().contains("pauses since the last such line: 5"), log.lines::toString);
    }
  }

  @Test
  void aPauseThatLastsIsLoggedEveryIntervalEvenWhenItsStartWasNot() {
    try (var log = new BackpressureLogProbe()) {
      log.pause();
      log.resume();
      log.pause();
      assertEquals(2, log.lines.size(), "the second pause starts inside the interval");

      log.clock.addAndGet(BackpressureLog.INTERVAL.toNanos());
      log.health.tickBackpressure();
      log.health.tickBackpressure();
      assertEquals(3, log.lines.size(), log.lines::toString);
      assertEquals(
        "WARNING Backpressure triggered: consumer paused for 30,000 ms (in-flight=10, resumes at 9, " +
          "pauses since the last such line: 1)",
        log.lines.getLast()
      );

      log.clock.addAndGet(BackpressureLog.INTERVAL.toNanos());
      log.health.tickBackpressure();
      assertEquals(4, log.lines.size(), log.lines::toString);
      assertTrue(log.lines.getLast().contains("paused for 60,000 ms"), log.lines::toString);

      log.resume();
      assertEquals("INFO Backpressure resolved: resuming consumer (paused for 60,000 ms)", log.lines.getLast());
    }
  }

  @Test
  void pausesThatStopAreStillCountedInTheLog() {
    try (var log = new BackpressureLogProbe()) {
      for (var cycle = 0; cycle < 4; cycle++) {
        log.pause();
        log.resume();
      }
      log.clock.addAndGet(BackpressureLog.INTERVAL.toNanos());
      log.health.tickBackpressure();
      log.health.tickBackpressure();
      assertEquals(3, log.lines.size(), log.lines::toString);
      assertEquals(
        "WARNING Backpressure triggered and resolved (pauses since the last such line: 3)",
        log.lines.getLast()
      );

      log.pause();
      log.resume();
      assertEquals(3, log.lines.size(), "a pause that was not logged has no end to log");
    }
  }

  @Test
  void theEndOfALoggedPauseNamesTheSourcesThatStillHoldIt() {
    try (var log = new BackpressureLogProbe()) {
      log.pause();
      log.health.requestPause(PauseSource.MANUAL);
      log.resume();
      assertEquals(
        "INFO Backpressure resolved (paused for 0 ms), other sources still hold the pause: [MANUAL]",
        log.lines.getLast()
      );
    }
  }

  /// A controller that pauses at 10 records and resumes at 9, on a clock the test moves, and the
  /// lines its backpressure log writes.
  private final class BackpressureLogProbe extends Handler implements AutoCloseable {

    private final List<String> lines = new CopyOnWriteArrayList<>();
    private final AtomicLong clock = new AtomicLong(1);
    private final AtomicInteger inFlight = new AtomicInteger();
    private final ConsumerHealthController health = new ConsumerHealthController(
      new BackpressureController(10, 9, inFlight::get),
      null,
      scheduler,
      hook,
      hook,
      clock::get
    );
    private final Logger logger = Logger.getLogger(BackpressureLog.class.getName());

    BackpressureLogProbe() {
      logger.addHandler(this);
    }

    void pause() {
      inFlight.set(10);
      health.tickBackpressure();
    }

    void resume() {
      inFlight.set(9);
      health.tickBackpressure();
    }

    @Override
    public void publish(final LogRecord record) {
      final var format = new MessageFormat(record.getMessage(), Locale.ROOT);
      lines.add(record.getLevel() + " " + format.format(record.getParameters()));
    }

    @Override
    public void flush() {}

    @Override
    public void close() {
      logger.removeHandler(this);
    }
  }

  @Test
  void tickBackpressureDispatchesPauseAndResume() {
    final var inflight = new AtomicInteger(0);
    final var bp = new BackpressureController(10, 3, inflight::get);
    final var health = new ConsumerHealthController(bp, null, scheduler, hook, hook);

    // Below high watermark — no action.
    inflight.set(5);
    health.tickBackpressure();
    assertEquals(0, hook.pauseCalls);

    // Crosses the high watermark — pause fired.
    inflight.set(15);
    health.tickBackpressure();
    assertEquals(1, hook.pauseCalls);
    assertTrue(health.isPaused());
    assertEquals(1, hook.backpressurePauses);

    // Still over the low watermark — no resume.
    inflight.set(8);
    health.tickBackpressure();
    assertEquals(0, hook.resumeCalls);
    assertTrue(health.isPaused());

    // Drops at or below the low watermark — resume fires.
    inflight.set(2);
    health.tickBackpressure();
    assertEquals(1, hook.resumeCalls);
    assertFalse(health.isPaused());
  }

  @Test
  void tickBackpressureResumesWhenInFlightDrainsInsidePauseWindow() {
    final var inflight = new AtomicInteger(15);
    final var bp = new BackpressureController(10, 3, inflight::get);
    final var health = new ConsumerHealthController(bp, null, scheduler, hook, hook);
    // Simulate every in-flight record completing between the PAUSE decision and the pause bit
    // becoming visible: those completions all read the pause mask before the BACKPRESSURE bit
    // was set, so none of them unparks the consumer thread. Without the post-pause re-check the
    // controller stays paused and the isPaused assertion below fails fast (this test asserts the
    // guard's outcome — it does not itself park a thread); in a real consumer the paused loop
    // keeps polling and re-ticks, so without the guard the miss costs fetch-nothing poll cycles
    // rather than stranding the consumer. With the guard the pause is taken and released inside
    // the same tick, so the next pass finds no source holding a pause and no poll runs paused.
    hook.backpressurePauseAction = () -> inflight.set(0);

    health.tickBackpressure();

    assertFalse(health.isPaused(), "tick must not leave the consumer paused with zero in-flight records");
    assertEquals(1, hook.pauseCalls);
    assertEquals(1, hook.resumeCalls);
    assertEquals(1, hook.backpressurePauses, "the pause edge itself must still be counted");
    assertEquals(1, hook.backpressureReleases, "the immediate release must be counted");
  }

  @Test
  void tickBackpressureResumeIgnoredWhenBackpressureDoesNotHoldThePause() {
    final var inflight = new AtomicInteger(0);
    final var bp = new BackpressureController(10, 3, inflight::get);
    final var health = new ConsumerHealthController(bp, null, scheduler, hook, hook);
    // MANUAL holds the pause and backpressure never paused. The metric sits at/below the low
    // watermark, so the raw check() answer is RESUME; releasing here would count a backpressure
    // release with no pause behind it and log a misleading "backpressure resolved" line on every
    // tick.
    health.requestPause(PauseSource.MANUAL);

    health.tickBackpressure();

    assertTrue(health.isPaused(), "manual pause must survive the tick");
    assertTrue(health.isHeldBy(PauseSource.MANUAL));
    assertEquals(0, hook.resumeCalls, "no resume side effects when backpressure does not hold the pause");
    assertEquals(0, hook.backpressureReleases, "no backpressure release may be counted");
  }

  // ─────────────────────────── Concurrency ──────────────────────────────────

  @Test
  void recordOutcomeUnderContention() throws InterruptedException {
    // Verify the internal window keeps totals consistent under heavy concurrent writes — the
    // sliding-window invariant we used to test directly on the deleted CircuitBreakerStats class.
    final var cb = new CircuitBreakerController(0.99, 1000, Duration.ofSeconds(30));
    final var health = new ConsumerHealthController(null, cb, scheduler, hook, hook);
    final var totalWrites = 50_000;
    final var done = new CountDownLatch(totalWrites);

    for (int i = 0; i < totalWrites; i++) {
      final var idx = i;
      Thread.ofVirtual().start(() -> {
        try {
          outcome(health, idx % 3 != 0);
        } finally {
          done.countDown();
        }
      });
    }

    assertTrue(done.await(20, TimeUnit.SECONDS));
    // Threshold is 0.99 with mostly successes (~67%) — must not trip.
    assertEquals(CircuitBreakerState.CLOSED, health.circuitBreakerState());
  }

  private static final class RecordingHook
    implements ConsumerHealthController.PauseLifecycleHook, ConsumerHealthController.HealthMetricsObserver
  {

    int pauseCalls;
    int resumeCalls;
    int backpressurePauses;
    int backpressureReleases;
    int trips;
    Runnable backpressurePauseAction = () -> {};
    private final CountDownLatch resumeLatch = new CountDownLatch(1);

    /// Blocks until `onResume` has been invoked at least once, or `timeout` elapses. Used by
    /// circuit-breaker probe tests to fence on the probe actually firing rather than guessing a
    /// sleep budget — the latter flakes on a loaded CI runner when GC or VT-scheduling jitter
    /// pushes the probe past a fixed sleep.
    ///
    /// @param timeout maximum time to block
    /// @return true if `onResume` was observed within the timeout
    boolean awaitResumeCall(final Duration timeout) throws InterruptedException {
      return resumeLatch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void onPause() {
      pauseCalls++;
    }

    @Override
    public void onResume() {
      resumeCalls++;
      resumeLatch.countDown();
    }

    @Override
    public void onBackpressurePause() {
      backpressurePauses++;
      backpressurePauseAction.run();
    }

    @Override
    public void onBackpressureRelease() {
      backpressureReleases++;
    }

    @Override
    public void onCircuitBreakerStateChange(final CircuitBreakerState state) {
      if (state == CircuitBreakerState.OPEN) trips++;
    }
  }

  /// Takes one record through the breaker as the consumer does: admitted, given an outcome, and
  /// finished.
  private static void outcome(final ConsumerHealthController health, final boolean success) {
    final var record = new ConsumerRecord<byte[], byte[]>("t", 0, 0L, null, null);
    health.admit(record);
    health.recordOutcome(record, success);
    health.recordFinished(record);
  }
}
