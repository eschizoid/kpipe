package io.github.eschizoid.kpipe.consumer;

import java.time.Duration;
import java.util.function.LongSupplier;

/// Tracks a run of failed Kafka polls: how long to wait before the next one, when to log, and
/// whether the run has lasted long enough to call the consumer unhealthy.
///
/// A poll that returns proves little. A client that is denied one topic returns records from the
/// others, and on the classic protocol it throws once and then returns empty polls. So a run ends
/// only through [#end], which the consumer calls once [#quiet] holds and it has checked what
/// failed.
///
/// The consumer thread reports the polls; any thread may read [#persistent].
final class PollFailures {

  static final Duration FIRST_DELAY = Duration.ofMillis(100);
  static final Duration MAX_DELAY = Duration.ofSeconds(10);
  static final Duration UNHEALTHY_AFTER = Duration.ofSeconds(30);
  static final Duration LOG_INTERVAL = Duration.ofSeconds(10);
  /// Longer than [#MAX_DELAY], so a run is not quiet just because the consumer waits to retry.
  static final Duration QUIET_PERIOD = Duration.ofSeconds(20);

  /// What to do after a failed poll.
  ///
  /// @param delay how long to wait before polling again
  /// @param log whether to log the failure; the ones between two log lines are only counted
  record Retry(Duration delay, boolean log) {}

  private record Run(long firstNanos, long lastNanos) {}

  private final LongSupplier clock;
  private final Duration maxDelay;
  private volatile Run run;
  private Duration delay = Duration.ZERO;
  private long loggedNanos;
  /// Whether a poll has returned since the last failure.
  private boolean returned;
  private long failedNanos;

  /// @param clock a monotonic clock in nanoseconds
  /// @param maxPollInterval the consumer's `max.poll.interval.ms`. The delay stays at or below a
  ///     third of it, so waiting does not get the consumer removed from its group.
  PollFailures(final LongSupplier clock, final Duration maxPollInterval) {
    this.clock = clock;
    final var third = maxPollInterval.dividedBy(3);
    this.maxDelay = third.compareTo(MAX_DELAY) < 0 ? third : MAX_DELAY;
  }

  /// Records a failed poll.
  Retry failed() {
    final var now = clock.getAsLong();
    final var previous = run;
    final var log = previous == null || now - loggedNanos >= LOG_INTERVAL.toNanos();
    if (log) loggedNanos = now;
    run = new Run(previous == null ? now : previous.firstNanos(), now);
    final var next = delay.isZero() ? FIRST_DELAY : delay.multipliedBy(2);
    delay = next.compareTo(maxDelay) > 0 ? maxDelay : next;
    returned = false;
    failedNanos = now;
    return new Retry(delay, log);
  }

  /// Records a poll that returned. With records, the delay starts over, so one failing topic does
  /// not slow the others down. The run goes on either way.
  ///
  /// @param records whether the poll returned any record
  void returned(final boolean records) {
    returned = true;
    if (records) delay = Duration.ZERO;
  }

  /// Whether a run is open, polls return again, and none has failed for [#QUIET_PERIOD].
  boolean quiet() {
    final var current = run;
    return current != null && returned && clock.getAsLong() - current.lastNanos() >= QUIET_PERIOD.toNanos();
  }

  /// Keeps a quiet run open, because what failed is still failing or has only just been retried.
  void extend() {
    run = new Run(run.firstNanos(), clock.getAsLong());
  }

  /// The time since a poll last threw. Unlike [#quiet], [#extend] does not change it.
  Duration sinceFailure() {
    return Duration.ofNanos(clock.getAsLong() - failedNanos);
  }

  /// Ends the run.
  void end() {
    run = null;
    delay = Duration.ZERO;
  }

  /// Whether the failures in the open run span at least [#UNHEALTHY_AFTER]. One failure spans no
  /// time, however long the poll after it takes.
  boolean persistent() {
    final var current = run;
    return current != null && current.lastNanos() - current.firstNanos() >= UNHEALTHY_AFTER.toNanos();
  }
}
