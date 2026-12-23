package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class PollFailuresTest {

  private static final Duration KAFKA_DEFAULT_POLL_INTERVAL = Duration.ofMinutes(5);

  /// Close to overflow, because a monotonic clock may start anywhere.
  private long now = Long.MAX_VALUE - Duration.ofSeconds(5).toNanos();
  private final PollFailures failures = new PollFailures(() -> now, KAFKA_DEFAULT_POLL_INTERVAL);

  private void pass(final Duration time) {
    now += time.toNanos();
  }

  private static List<Long> delays(final PollFailures failures, final int count) {
    return Stream.generate(() -> failures.failed().delay().toMillis())
      .limit(count)
      .toList();
  }

  @Test
  void theDelayDoublesUpToItsLimit() {
    assertEquals(List.of(100L, 200L, 400L, 800L, 1_600L, 3_200L, 6_400L, 10_000L, 10_000L), delays(failures, 9));
  }

  @Test
  void theDelayStaysBelowAShortPollInterval() {
    final var shortInterval = new PollFailures(() -> now, Duration.ofSeconds(3));

    assertEquals(List.of(100L, 200L, 400L, 800L, 1_000L, 1_000L), delays(shortInterval, 6));
  }

  @Test
  void failuresPersistOnceTheySpanTheLimit() {
    assertFalse(failures.persistent());
    failures.failed();
    pass(PollFailures.UNHEALTHY_AFTER.minusNanos(1));
    failures.failed();
    assertFalse(failures.persistent());

    pass(Duration.ofNanos(1));
    failures.failed();
    assertTrue(failures.persistent());
  }

  @Test
  void oneFailureNeverPersists() {
    failures.failed();
    pass(Duration.ofMinutes(10));

    assertFalse(failures.persistent());
  }

  /// One denied topic among others: its failures alternate with records from the rest.
  @Test
  void deliveredRecordsRestartTheDelayButNotTheRun() {
    for (int i = 0; i < 40; i++) {
      assertEquals(PollFailures.FIRST_DELAY, failures.failed().delay());
      failures.returned(true);
      pass(Duration.ofSeconds(1));
    }

    assertTrue(failures.persistent());
  }

  @Test
  void aRunLogsItsFirstFailureAndThenOncePerInterval() {
    final var logged = Stream.generate(() -> {
      final var log = failures.failed().log();
      pass(Duration.ofSeconds(1));
      return log;
    })
      .limit(21)
      .filter(log -> log)
      .count();

    assertEquals(3, logged, "at 0, 10 and 20 seconds");
  }

  @Test
  void aRunIsQuietAfterAWhileAndEndsWhenTold() {
    assertFalse(failures.quiet(), "no run is open");
    failures.failed();
    pass(PollFailures.UNHEALTHY_AFTER);
    failures.failed();
    pass(PollFailures.QUIET_PERIOD);
    assertFalse(failures.quiet(), "no poll has returned since the failure");
    failures.returned(false);
    assertTrue(failures.quiet());
    assertTrue(failures.persistent(), "quiet is not over");

    failures.extend();
    assertFalse(failures.quiet());

    failures.end();
    assertFalse(failures.persistent());
    assertEquals(new PollFailures.Retry(PollFailures.FIRST_DELAY, true), failures.failed(), "a new run starts over");
  }
}
