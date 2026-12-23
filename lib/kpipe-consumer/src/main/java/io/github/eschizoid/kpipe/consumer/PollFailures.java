package io.github.eschizoid.kpipe.consumer;

import java.time.Duration;
import java.util.function.LongSupplier;

/// Tracks a run of failed Kafka polls: how long to wait before the next one, and whether the run
/// has lasted long enough to call the consumer unhealthy.
///
/// An empty poll does not end a run. A client whose access to a topic is denied can return empty
/// polls between the ones that throw, so a run ends when a poll returns records, or once
/// [#QUIET_PERIOD] passes without a failure.
///
/// The consumer thread reports the polls; any thread may read [#persistent].
final class PollFailures {

  static final Duration FIRST_DELAY = Duration.ofMillis(100);
  static final Duration MAX_DELAY = Duration.ofSeconds(10);
  static final Duration UNHEALTHY_AFTER = Duration.ofSeconds(30);
  /// Longer than [#MAX_DELAY], so a run cannot lapse while the consumer waits to retry, and
  /// shorter than [#UNHEALTHY_AFTER], so a single failure never makes the consumer unhealthy.
  static final Duration QUIET_PERIOD = Duration.ofSeconds(20);

  private record Run(long firstNanos, long lastNanos, Duration delay) {}

  private final LongSupplier clock;
  private volatile Run run;

  /// @param clock a monotonic clock in nanoseconds
  PollFailures(final LongSupplier clock) {
    this.clock = clock;
  }

  /// Records a failed poll.
  ///
  /// @return how long to wait before polling again
  Duration failed() {
    final var now = clock.getAsLong();
    final var previous = run;
    if (previous == null) {
      run = new Run(now, now, FIRST_DELAY);
      return FIRST_DELAY;
    }
    final var doubled = previous.delay().multipliedBy(2);
    final var delay = doubled.compareTo(MAX_DELAY) > 0 ? MAX_DELAY : doubled;
    run = new Run(previous.firstNanos(), now, delay);
    return delay;
  }

  /// Records a poll that returned.
  ///
  /// @param records whether it returned any record
  /// @return `true` when it ended a run of failures
  boolean returned(final boolean records) {
    final var current = run;
    if (current == null) return false;
    if (!records && clock.getAsLong() - current.lastNanos() < QUIET_PERIOD.toNanos()) return false;
    run = null;
    return true;
  }

  /// Whether polls have been failing for at least [#UNHEALTHY_AFTER].
  boolean persistent() {
    final var current = run;
    return current != null && clock.getAsLong() - current.firstNanos() >= UNHEALTHY_AFTER.toNanos();
  }
}
