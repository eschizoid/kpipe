package io.github.eschizoid.kpipe.consumer;

import java.util.Objects;
import java.util.function.LongSupplier;

/// Decides when a consumer pauses and resumes fetching, from the number of records it holds.
///
/// The signal is records in flight, in every [ProcessingMode]: handed to a worker and not
/// finished, plus buffered for a batch flush. It is a figure the consumer's own work brings down,
/// so a pause always ends. Consumer lag is not one: a paused consumer fetches nothing, so its lag
/// cannot fall, and a pause on lag would never end. Lag is a metric, in [MetricsSnapshot#lag()].
///
/// Two watermarks decide it:
///
/// * **High watermark** — at or above it, a running consumer pauses
/// * **Low watermark** — at or below it, a paused consumer resumes
///
/// A running consumer below the high watermark still polls, so the records in flight can pass it by
/// up to one poll. The gap down to the low watermark is how many records must finish before the
/// consumer fetches again, so it is also capacity that stays unused while the consumer waits. A gap
/// of one poll keeps the consumer near its limit: it resumes as soon as there is room for the
/// records the next poll returns. A wider gap leaves fewer records in flight on
/// average, and in `KEY_ORDERED` mode fewer keys with a record to run.
///
/// @param highWatermark records in flight at or above which the consumer pauses
/// @param lowWatermark records in flight at or below which it resumes; less than `highWatermark`
/// @param inFlight reads the current number of records in flight; called from any thread
public record BackpressureController(long highWatermark, long lowWatermark, LongSupplier inFlight) {
  /// Default high watermark, at which the consumer pauses.
  public static final long DEFAULT_HIGH_WATERMARK = 10_000;
  /// Default low watermark, at which the consumer resumes: one poll of Kafka's default
  /// `max.poll.records` (500) below the high watermark.
  public static final long DEFAULT_LOW_WATERMARK = 9_500;

  /// The action that the consumer should take based on the records in flight.
  public enum Action {
    /// Indicates the consumer should pause fetching new messages.
    PAUSE,
    /// Indicates the consumer should resume fetching messages.
    RESUME,
    /// Indicates no action is needed.
    NONE,
  }

  /// Checks the watermarks.
  ///
  /// @throws IllegalArgumentException if a watermark is out of range
  /// @throws NullPointerException if `inFlight` is null
  public BackpressureController {
    if (highWatermark <= 0) throw new IllegalArgumentException("highWatermark must be positive, got " + highWatermark);
    if (lowWatermark < 0) throw new IllegalArgumentException("lowWatermark cannot be negative, got " + lowWatermark);
    if (lowWatermark >= highWatermark) throw new IllegalArgumentException(
      "lowWatermark (%d) must be less than highWatermark (%d)".formatted(lowWatermark, highWatermark)
    );
    Objects.requireNonNull(inFlight, "inFlight");
  }

  /// Determines the action to take for the records in flight right now.
  ///
  /// @param currentlyPaused whether the consumer is currently paused
  /// @return the action to take: [Action#PAUSE], [Action#RESUME], or [Action#NONE]
  public Action check(final boolean currentlyPaused) {
    final long current = inFlight.getAsLong();
    if (!currentlyPaused && current >= highWatermark) return Action.PAUSE;
    if (currentlyPaused && current <= lowWatermark) return Action.RESUME;
    return Action.NONE;
  }
}
