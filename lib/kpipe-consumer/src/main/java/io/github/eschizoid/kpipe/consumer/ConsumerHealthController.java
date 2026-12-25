package io.github.eschizoid.kpipe.consumer;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/// Host-level health controller. Composes pause arbitration, backpressure watermarks, and
/// circuit-breaker orchestration behind a single façade.
///
/// [BackpressureController] and [CircuitBreakerController] remain the user-facing decision
/// modules — stateless records with pure boolean methods, easy to unit-test in isolation. This
/// controller is package-private; callers configure behaviour through the builder.
///
/// Owns the pause bitmask, the CB state machine (`AtomicReference<CircuitBreakerState>`), the
/// trip timestamp, the probe-timer `ScheduledFuture`, and the rolling success/failure window.
/// Side effects (`kafkaConsumer.pause`, `LockSupport.unpark`) stay on [KPipeConsumer]; pause and
/// resume transitions are signalled through the [PauseLifecycleHook] and metric events through
/// the [HealthMetricsObserver], both supplied at construction.
///
/// Surface used by [KPipeConsumer]:
///
///   * [#requestPause] / [#releasePause] for MANUAL pause; returns the "you caused the transition"
///     boolean so the caller can decide whether to wake the consumer thread.
///   * [#admit] before each record is dispatched: the breaker lets every record through while
///     `CLOSED`, none while `OPEN`, and one probe at a time while `HALF_OPEN`.
///   * [#recordOutcome] for per-record success/failure; drives the CB state machine and fires the
///     pause callbacks itself when CB transitions cross. [#recordFinished] follows for every
///     record, whether or not it had an outcome.
///   * [#tickBackpressure] runs on every pass of the poll loop; drives the BP bitmask and fires the
///     pause callbacks.
///   * [#shutdown] cancels any pending probe timer on consumer close.
final class ConsumerHealthController {

  private static final Logger LOGGER = System.getLogger(ConsumerHealthController.class.getName());

  /// Signals the edges of the arbitrated pause set: empty to non-empty, and back. KPipeConsumer
  /// wakes its consumer thread on both, and that thread applies the pause to Kafka. Kept narrow so
  /// unit tests can substitute a recording fake.
  interface PauseLifecycleHook {
    /// Invoked when an arbitrary source transitions the consumer into the paused state.
    void onPause();

    /// Invoked when the *last* held source releases the pause and the consumer resumes.
    void onResume();

    /// Invoked when a circuit-breaker probe has finished, so the consumer can fetch again.
    default void onProbeFinished() {}
  }

  /// Pure metric fan-out for backpressure and circuit-breaker events; KPipeConsumer feeds its
  /// `ConsumerCounters` from them, and those keep their own clock for pause and open time. These
  /// callbacks observe health transitions; they never touch Kafka consumer state, which is
  /// [PauseLifecycleHook]'s job, so a caller that records no metrics can pass [#NOOP] alongside a
  /// real hook.
  interface HealthMetricsObserver {
    /// A no-op observer: drops every event. For callers wiring pause arbitration without metrics.
    HealthMetricsObserver NOOP = new HealthMetricsObserver() {
      @Override
      public void onBackpressurePause() {}

      @Override
      public void onBackpressureRelease() {}

      @Override
      public void onCircuitBreakerStateChange(final CircuitBreakerState state) {}
    };

    /// Invoked when backpressure first crosses the high watermark and requests a pause.
    void onBackpressurePause();

    /// Invoked when backpressure releases its hold.
    void onBackpressureRelease();

    /// Invoked on every circuit-breaker state transition; a change to `OPEN` is a trip.
    ///
    /// @param state the new state
    void onCircuitBreakerStateChange(CircuitBreakerState state);
  }

  // ── Pause arbitration ────────────────────────────────────────────────────
  private final AtomicInteger pauseMask = new AtomicInteger(0);

  // ── Backpressure (decision module, nullable = disabled) ──────────────────
  private final BackpressureController backpressure;
  private volatile long backpressurePauseStartNanos;

  /// The least time between two logged backpressure pauses. A consumer that stays at its limit
  /// pauses again after every poll, far too often to log each one.
  static final Duration PAUSE_LOG_INTERVAL = Duration.ofSeconds(30);

  /// Reads a monotonic clock in nanoseconds. Only the pause log reads it.
  private final LongSupplier nanoClock;

  // The four fields below are used on the consumer thread only.
  private long pauseLoggedAtNanos;
  private long pausesSinceLogged;
  private boolean pauseEverLogged;
  /// Whether the pause that is held now was logged, so its release is logged too.
  private boolean pauseLogged;

  // ── Circuit breaker (decision module + state machine, nullable = disabled) ─
  private final CircuitBreakerController cbController;
  private final SlidingWindow cbWindow;
  private final AtomicReference<CircuitBreakerState> cbState = new AtomicReference<>(CircuitBreakerState.CLOSED);
  private final AtomicLong cbOpenedAtNanos = new AtomicLong(0L);
  private volatile ScheduledFuture<?> cbProbeFuture;
  /// Probes that have not finished. `ConsumerRecord` has identity equality, so a record that is
  /// fetched again is a different probe.
  private final Set<ConsumerRecord<?, ?>> probes = ConcurrentHashMap.newKeySet();
  /// When the last probe was admitted. Used on the consumer thread only.
  private long lastProbeNanos;
  private final ScheduledExecutorService scheduler;

  private final PauseLifecycleHook pauseHook;
  private final HealthMetricsObserver metricsObserver;

  /// Constructs the controller. `scheduler` is only required when `cbController` is non-null —
  /// it is used to schedule the OPEN → HALF_OPEN probe timer.
  ///
  /// @param backpressure the backpressure decision module, or `null` to disable backpressure
  /// @param cbController the circuit-breaker decision module, or `null` to disable the breaker
  /// @param scheduler       a scheduled executor used to fire the OPEN → HALF_OPEN probe; required
  ///                        iff `cbController` is non-null
  /// @param pauseHook       pause/resume lifecycle callbacks; must be non-null
  /// @param metricsObserver backpressure + circuit-breaker metric callbacks; must be non-null
  /// @throws IllegalArgumentException if `cbController` is non-null and `scheduler` is null, or
  ///         if `pauseHook` or `metricsObserver` is null
  ConsumerHealthController(
    final BackpressureController backpressure,
    final CircuitBreakerController cbController,
    final ScheduledExecutorService scheduler,
    final PauseLifecycleHook pauseHook,
    final HealthMetricsObserver metricsObserver
  ) {
    this(backpressure, cbController, scheduler, pauseHook, metricsObserver, System::nanoTime);
  }

  /// Test seam: supplies the clock that spaces out the backpressure pause log.
  ConsumerHealthController(
    final BackpressureController backpressure,
    final CircuitBreakerController cbController,
    final ScheduledExecutorService scheduler,
    final PauseLifecycleHook pauseHook,
    final HealthMetricsObserver metricsObserver,
    final LongSupplier nanoClock
  ) {
    this.nanoClock = nanoClock;
    this.backpressure = backpressure;
    this.cbController = cbController;
    this.cbWindow = cbController != null ? new SlidingWindow(cbController.windowSize()) : null;
    this.scheduler = scheduler;
    this.pauseHook = pauseHook;
    this.metricsObserver = metricsObserver;
    if (cbController != null && scheduler == null) {
      throw new IllegalArgumentException("scheduler is required when a CircuitBreakerController is configured");
    }
    if (pauseHook == null) throw new IllegalArgumentException("pauseHook cannot be null");
    if (metricsObserver == null) throw new IllegalArgumentException("metricsObserver cannot be null");
  }

  // ─────────────────────────── Pause API ────────────────────────────────────

  /// Adds `source` to the held set.
  ///
  /// @param source the pause source acquiring the hold
  /// @return `true` iff this call caused the transition from "no sources holding" to "at least
  ///     one source holding", so the caller should wake the consumer thread. Idempotent.
  boolean requestPause(final PauseSource source) {
    return pauseMask.getAndUpdate(m -> m | bit(source)) == 0;
  }

  /// Removes `source` from the held set.
  ///
  /// @param source the pause source releasing its hold
  /// @return `true` iff this call caused the transition from "at least one source holding" to
  ///     "no sources holding", so the caller should wake the consumer thread. Idempotent.
  boolean releasePause(final PauseSource source) {
    final var prev = pauseMask.getAndUpdate(m -> m & ~bit(source));
    return prev != 0 && (prev & ~bit(source)) == 0;
  }

  boolean isPaused() {
    return pauseMask.get() != 0;
  }

  boolean isHeldBy(final PauseSource source) {
    return (pauseMask.get() & bit(source)) != 0;
  }

  /// The sources holding the pause, from one read of the mask, so the set is never torn.
  ///
  /// @return a new set of the holding sources; empty when not paused
  Set<PauseSource> pauseSources() {
    final var m = pauseMask.get();
    final var set = EnumSet.noneOf(PauseSource.class);
    for (final var s : PauseSource.values()) if ((m & bit(s)) != 0) set.add(s);
    return set;
  }

  private static int bit(final PauseSource source) {
    return 1 << source.ordinal();
  }

  // ─────────────────────────── Backpressure API ─────────────────────────────

  /// Runs the backpressure decision against the records in flight and dispatches the result.
  /// On PAUSE it records the pause start and fires `onBackpressurePause` and, when backpressure is
  /// the first holder, `onPause`. On RESUME it fires `onBackpressureRelease` and, when backpressure
  /// was the last holder, `onResume`.
  void tickBackpressure() {
    if (backpressure == null) return;
    switch (backpressure.check(isPaused())) {
      case PAUSE -> {
        logPause();
        metricsObserver.onBackpressurePause();
        backpressurePauseStartNanos = System.nanoTime();
        if (requestPause(PauseSource.BACKPRESSURE)) pauseHook.onPause();
        // Lost-wakeup guard. The PAUSE decision above came from a metric read taken BEFORE
        // `requestPause` published the BACKPRESSURE bit, but a load drop only unparks the consumer
        // thread when it observes that bit after lowering the load. Load drops are record
        // completions and batch flushes, which lower a buffered count. Every drop inside that
        // window skipped the unpark, and when the load drains all the way down in there (routine
        // for PARALLEL mode with fast records), no later drop arrives to wake the consumer, which
        // then waits out a full poll timeout with nothing in flight. Re-checking with the bit
        // visible closes the window: either the metric is already at or below the low watermark
        // (release now), or some load was still outstanding at this read and the drop that removes
        // it is guaranteed to see the bit and unpark. Both reads and the bit are volatile, so the
        // total order of the flag and count accesses makes this Dekker-style handshake sound.
        // ConsumerHealthControllerTest's drain-inside-the-pause-window case is the gate on this
        // re-check. The mutually blind interleaving, where both reads precede both writes, is a
        // cycle in any interleaving, so no test can produce it without a tool that models
        // reordering.
        if (backpressure.check(true) == BackpressureController.Action.RESUME) releaseBackpressure();
      }
      case RESUME -> {
        // Only release when backpressure actually holds the pause. `check` answers RESUME for
        // "paused and metric at/below the low watermark" regardless of WHICH source paused the
        // consumer — during a MANUAL or circuit-breaker pause with an idle pipeline this arm
        // would otherwise fire on every tick, counting a backpressure release that had no pause
        // behind it and logging a misleading "backpressure resolved" line each time.
        if (isHeldBy(PauseSource.BACKPRESSURE)) releaseBackpressure();
      }
      case NONE -> {
      }
    }
  }

  /// Releases the backpressure hold: fires the release callback and — when backpressure
  /// was the last holder — the resume callback. Shared by the regular RESUME tick and the
  /// post-pause lost-wakeup guard above.
  private void releaseBackpressure() {
    final long duration = Math.max(1, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - backpressurePauseStartNanos));
    metricsObserver.onBackpressureRelease();
    final var resumes = releasePause(PauseSource.BACKPRESSURE);
    if (pauseLogged) {
      if (resumes) {
        LOGGER.log(Level.INFO, "Backpressure resolved: resuming consumer (paused for {0} ms)", duration);
      } else {
        LOGGER.log(
          Level.INFO,
          "Backpressure resolved (paused for {0} ms), other sources still hold the pause: {1}",
          duration,
          pauseSources()
        );
      }
    }
    if (resumes) pauseHook.onResume();
  }

  /// Logs a backpressure pause, at most once per [#PAUSE_LOG_INTERVAL]. The line that is logged
  /// carries the number of pauses since the one before it, so none goes unreported.
  private void logPause() {
    final var now = nanoClock.getAsLong();
    pausesSinceLogged++;
    pauseLogged = !pauseEverLogged || now - pauseLoggedAtNanos >= PAUSE_LOG_INTERVAL.toNanos();
    if (!pauseLogged) return;
    pauseEverLogged = true;
    LOGGER.log(
      Level.WARNING,
      "Backpressure triggered: pausing consumer (in-flight={0}, pauses since the last such line: {1})",
      backpressure.inFlight().getAsLong(),
      pausesSinceLogged
    );
    pauseLoggedAtNanos = now;
    pausesSinceLogged = 0;
  }

  /// Whether backpressure holds the pause.
  boolean heldByBackpressure() {
    return backpressure != null && isHeldBy(PauseSource.BACKPRESSURE);
  }

  /// Whether a backpressure hold has drained to the low watermark, so the next
  /// [#tickBackpressure] releases it. Safe on any thread: it reads counters and never touches the
  /// Kafka consumer.
  boolean backpressureDrained() {
    return heldByBackpressure() && backpressure.check(true) == BackpressureController.Action.RESUME;
  }

  /// Whether a backpressure hold would end if `inFlight` records were left in flight.
  ///
  /// @param inFlight a number of records in flight
  /// @return `true` when backpressure holds the pause and `inFlight` is at or below the low
  /// watermark
  boolean backpressureWouldEndAt(final long inFlight) {
    return heldByBackpressure() && inFlight <= backpressure.lowWatermark();
  }

  // ─────────────────────────── Circuit breaker API ──────────────────────────

  /// Whether `record` may be dispatched now. While `HALF_OPEN` a record that is let through becomes
  /// a probe, and the next one waits until it has finished. A probe that takes longer than
  /// `openDuration` does not hold up the next one, so a record that never finishes cannot stop the
  /// consumer for good. Called on the consumer thread only.
  ///
  /// @param record the record about to be dispatched
  /// @return `false` when the record must be fetched again later
  boolean admit(final ConsumerRecord<?, ?> record) {
    if (cbController == null) return true;
    return switch (cbState.get()) {
      case CLOSED -> true;
      case OPEN -> false;
      case HALF_OPEN -> {
        if (probeRunning()) yield false;
        lastProbeNanos = System.nanoTime();
        yield probes.add(record);
      }
    };
  }

  /// Whether the breaker is `HALF_OPEN` and no further probe may start yet, so there is nothing to
  /// fetch. Called on the consumer thread only.
  boolean awaitingProbe() {
    return cbState.get() == CircuitBreakerState.HALF_OPEN && probeRunning();
  }

  /// Whether the breaker is `OPEN`. The state changes before the `CIRCUIT_BREAKER` pause is held,
  /// so a poll loop that looked at the pause alone would fetch records only to put them back.
  boolean breakerOpen() {
    return cbState.get() == CircuitBreakerState.OPEN;
  }

  private boolean probeRunning() {
    return !probes.isEmpty() && System.nanoTime() - lastProbeNanos < cbController.openDuration().toNanos();
  }

  /// Whether the breaker is `HALF_OPEN` with a probe that has not finished.
  boolean probing() {
    return cbState.get() == CircuitBreakerState.HALF_OPEN && !probes.isEmpty();
  }

  /// Reports that nothing more will happen to `record`. A probe can finish without an outcome, for
  /// example when it is filtered or is a bad record; the breaker then stays `HALF_OPEN` and the
  /// next record is the probe.
  ///
  /// @param record a record that was admitted
  void recordFinished(final ConsumerRecord<?, ?> record) {
    if (cbController == null || probes.isEmpty()) return;
    if (probes.remove(record)) pauseHook.onProbeFinished();
  }

  /// Records that a record was filtered before it reached its sink. It counts as a success in the
  /// window, but it does not close a `HALF_OPEN` breaker, because the sink was not called.
  void recordFiltered() {
    if (cbController != null && cbState.get() == CircuitBreakerState.CLOSED) cbWindow.record(true);
  }

  /// Records a per-record outcome and drives the CB state machine:
  ///
  ///   * `CLOSED + failure` (threshold crossed) → `OPEN` (CAS, pause, schedule probe)
  ///   * `HALF_OPEN + a probe's success` → `CLOSED` (CAS, window reset)
  ///   * `HALF_OPEN + a probe's failure` → `OPEN` (CAS, pause, restart probe)
  ///
  /// Outcomes that arrive while `OPEN` (in-flight remnants from before the trip) are ignored —
  /// only the probe timer leaves `OPEN`, and feeding them into stats would skew the window the
  /// breaker uses to re-evaluate later. So are remnants that arrive while `HALF_OPEN`: they say how
  /// the downstream system was when they started, not how it is now.
  ///
  /// @param record  the record the outcome belongs to
  /// @param success `true` for a successful record, `false` for a failure
  void recordOutcome(final ConsumerRecord<?, ?> record, final boolean success) {
    if (cbController == null) return;
    final var current = cbState.get();
    if (current == CircuitBreakerState.OPEN) return;
    if (current == CircuitBreakerState.HALF_OPEN && !probes.contains(record)) return;
    cbWindow.record(success);

    if (current == CircuitBreakerState.CLOSED) {
      if (!success && cbController.shouldTrip(cbWindow.totalSamples(), cbWindow.failureRate())) {
        if (cbState.compareAndSet(CircuitBreakerState.CLOSED, CircuitBreakerState.OPEN)) trip();
      }
    } else {
      // HALF_OPEN — the only remaining state after the OPEN early-return.
      final var target = success ? CircuitBreakerState.CLOSED : CircuitBreakerState.OPEN;
      if (cbState.compareAndSet(CircuitBreakerState.HALF_OPEN, target)) {
        if (success) close();
        else trip();
      }
    }
  }

  CircuitBreakerState circuitBreakerState() {
    return cbState.get();
  }

  /// The failures in the circuit breaker's window, or `0` when no breaker is configured. A test
  /// seam: a breaker that trips on one failure cannot tell one failure from two.
  long circuitBreakerFailures() {
    return cbWindow == null ? 0 : cbWindow.failures();
  }

  /// Cancels the in-flight probe timer if any. Called from KPipeConsumer.close() so a pending
  /// probe doesn't fire after the consumer thread has exited.
  void shutdown() {
    final var f = cbProbeFuture;
    if (f != null) f.cancel(false);
  }

  // ─────────────────────────── Internal CB choreography ─────────────────────

  /// Transitions the breaker into OPEN: stamp the trip timestamp, fire the trip + pause callbacks,
  /// schedule the probe timer. Called on CLOSED → OPEN and HALF_OPEN → OPEN transitions.
  private void trip() {
    cbOpenedAtNanos.set(System.nanoTime());
    LOGGER.log(
      Level.WARNING,
      "Circuit breaker tripped: pausing consumer (failureRate={0}, openDuration={1})",
      cbWindow.failureRate(),
      cbController.openDuration()
    );
    metricsObserver.onCircuitBreakerStateChange(CircuitBreakerState.OPEN);
    if (requestPause(PauseSource.CIRCUIT_BREAKER)) pauseHook.onPause();
    final var existing = cbProbeFuture;
    if (existing != null) existing.cancel(false);
    try {
      cbProbeFuture = scheduler.schedule(
        this::tryHalfOpen,
        cbController.openDuration().toMillis(),
        TimeUnit.MILLISECONDS
      );
    } catch (final RejectedExecutionException e) {
      // Shutdown race: the scheduler is already closed. Propagating would crash the worker that
      // recorded the outcome; the breaker stays OPEN, which is moot on a dying consumer. Log so a
      // non-shutdown rejection (misconfigured shared scheduler) is still visible.
      LOGGER.log(
        Level.WARNING,
        "Could not schedule the circuit-breaker probe — if this is not a shutdown, the breaker " +
          "stays OPEN and the consumer remains paused until restart",
        e
      );
    }
  }

  /// One-shot probe-timer callback: lets go of the pause, moves OPEN to HALF_OPEN and fires the
  /// resume callback; the probe's outcome drives the final transition. Only this timer leaves
  /// `OPEN`, so nothing else moves the state in between. The pause goes first because a probe that
  /// is still running from an earlier half-open phase can fail as soon as the state is `HALF_OPEN`,
  /// and the pause it then takes must stay. The observer hears of `HALF_OPEN` before the state says
  /// so for the same reason: no probe can decide until then, so it never hears of the next `OPEN`
  /// first.
  private void tryHalfOpen() {
    if (!breakerOpen()) return;
    // This timer has fired, so a later `trip` or `shutdown` has nothing to cancel.
    cbProbeFuture = null;
    final var resumed = releasePause(PauseSource.CIRCUIT_BREAKER);
    final var openedAt = cbOpenedAtNanos.get();
    final var openMs = openedAt == 0L ? 0L : TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - openedAt);
    metricsObserver.onCircuitBreakerStateChange(CircuitBreakerState.HALF_OPEN);
    cbState.set(CircuitBreakerState.HALF_OPEN);
    LOGGER.log(Level.INFO, "Circuit breaker probing: open for {0} ms, letting one record through", openMs);
    if (resumed) pauseHook.onResume();
  }

  /// Transitions the breaker back to CLOSED after a successful probe. Resets stats so the next trip
  /// cycle starts with a fresh window.
  private void close() {
    LOGGER.log(Level.INFO, "Circuit breaker closed: probe succeeded, resuming normal operation");
    cbWindow.reset();
    cbOpenedAtNanos.set(0L);
    metricsObserver.onCircuitBreakerStateChange(CircuitBreakerState.CLOSED);
  }

  // ─────────────────────────── Sliding window ───────────────────────────────

  /// Count-based sliding window of success/failure outcomes.
  ///
  /// Each `record` claims a unique slot via `head.getAndIncrement`, then atomically swaps the
  /// slot. Counters are kept in sync by decrementing the evicted outcome and incrementing the new
  /// one, so `failureRate()` is `O(1)` regardless of window size.
  // Package-private (not private) so the Fray suite drives the real window directly rather than
  // a replica — same approach as the other package-private internals under test.
  static final class SlidingWindow {

    private static final long EMPTY = 0L;
    private static final long SUCCESS = 1L;
    private static final long FAILURE = 2L;

    private final AtomicLongArray slots;
    private final AtomicLong head = new AtomicLong(0);
    private final AtomicLong successes = new AtomicLong(0);
    private final AtomicLong failures = new AtomicLong(0);

    SlidingWindow(final int windowSize) {
      if (windowSize <= 0) throw new IllegalArgumentException("windowSize must be positive, got " + windowSize);
      this.slots = new AtomicLongArray(windowSize);
    }

    void record(final boolean success) {
      final long outcome = success ? SUCCESS : FAILURE;
      final var idx = (int) (head.getAndIncrement() % slots.length());
      final var prev = slots.getAndSet(idx, outcome);
      if (prev == SUCCESS) successes.decrementAndGet();
      else if (prev == FAILURE) failures.decrementAndGet();
      if (outcome == SUCCESS) successes.incrementAndGet();
      else failures.incrementAndGet();
    }

    long totalSamples() {
      return successes.get() + failures.get();
    }

    long failures() {
      return failures.get();
    }

    double failureRate() {
      // Snapshot both counters once — re-reading `failures` here after `totalSamples()` could
      // produce a ratio > 1.0 when a failure arrived between the two reads.
      final var f = failures.get();
      final var s = successes.get();
      final var total = f + s;
      return total == 0 ? 0.0 : (double) f / total;
    }

    void reset() {
      for (int i = 0; i < slots.length(); i++) slots.set(i, EMPTY);
      head.set(0);
      successes.set(0);
      failures.set(0);
    }
  }
}
