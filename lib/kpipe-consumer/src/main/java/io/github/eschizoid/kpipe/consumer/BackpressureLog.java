package io.github.eschizoid.kpipe.consumer;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.function.LongSupplier;

/// Logs backpressure pauses at most once per [#INTERVAL], because a consumer that stays at its
/// limit pauses after almost every poll.
///
/// Two things hold whatever the timing of the pauses:
///
/// * A pause that lasts is logged within one interval and again every interval until it ends, and
///   the last line never says that backpressure ended while it holds the consumer.
/// * Every pause is counted in a line, at the latest on the first tick after the interval.
///
/// Used on the consumer thread only.
final class BackpressureLog {

  static final Duration INTERVAL = Duration.ofSeconds(30);

  private static final Logger LOGGER = System.getLogger(BackpressureLog.class.getName());

  private final LongSupplier nanoClock;
  private long pausesNotLogged;
  private long loggedAtNanos;
  private boolean everLogged;
  /// Whether the last line says that the consumer is paused, so the end of the pause is logged too.
  private boolean saysPaused;

  /// @param nanoClock a monotonic clock in nanoseconds
  BackpressureLog(final LongSupplier nanoClock) {
    this.nanoClock = nanoClock;
  }

  /// Counts a pause. [#tick] logs it.
  void paused() {
    pausesNotLogged++;
  }

  /// Logs what is due. Called at the end of every backpressure tick.
  ///
  /// @param held             whether backpressure holds a pause now
  /// @param pausedSinceNanos when that pause started, on the same clock; ignored when none is held
  /// @param backpressure     the watermarks and the records in flight
  void tick(final boolean held, final long pausedSinceNanos, final BackpressureController backpressure) {
    if (!held && pausesNotLogged == 0) return;
    final var now = nanoClock.getAsLong();
    if (everLogged && now - loggedAtNanos < INTERVAL.toNanos()) return;
    if (held) {
      LOGGER.log(
        Level.WARNING,
        "Backpressure triggered: consumer paused for {0} ms (in-flight={1}, resumes at {2}, pauses since the last such line: {3})",
        Duration.ofNanos(now - pausedSinceNanos).toMillis(),
        backpressure.inFlight().getAsLong(),
        backpressure.lowWatermark(),
        pausesNotLogged
      );
    } else {
      LOGGER.log(
        Level.WARNING,
        "Backpressure triggered and resolved (pauses since the last such line: {0})",
        pausesNotLogged
      );
    }
    saysPaused = held;
    everLogged = true;
    loggedAtNanos = now;
    pausesNotLogged = 0;
  }

  /// Logs the end of a pause, when the last line says that the consumer is paused.
  ///
  /// @param pausedFor how long the pause lasted
  /// @param health    the pause sources that are left
  void released(final Duration pausedFor, final ConsumerHealthController health) {
    if (!saysPaused) return;
    saysPaused = false;
    if (health.isPaused()) {
      LOGGER.log(
        Level.INFO,
        "Backpressure resolved (paused for {0} ms), other sources still hold the pause: {1}",
        pausedFor.toMillis(),
        health.pauseSources()
      );
    } else {
      LOGGER.log(Level.INFO, "Backpressure resolved: resuming consumer (paused for {0} ms)", pausedFor.toMillis());
    }
  }
}
