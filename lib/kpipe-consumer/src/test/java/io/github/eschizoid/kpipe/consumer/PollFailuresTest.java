package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class PollFailuresTest {

  /// Close to overflow, because a monotonic clock may start anywhere.
  private long now = Long.MAX_VALUE - Duration.ofSeconds(5).toNanos();
  private final PollFailures failures = new PollFailures(() -> now);

  private void pass(final Duration time) {
    now += time.toNanos();
  }

  @Test
  void theDelayDoublesUpToItsLimit() {
    final var delays = Stream.generate(failures::failed).limit(9).map(Duration::toMillis).toList();

    assertEquals(List.of(100L, 200L, 400L, 800L, 1_600L, 3_200L, 6_400L, 10_000L, 10_000L), delays);
  }

  @Test
  void failuresPersistOnceTheyHaveLasted() {
    assertFalse(failures.persistent());
    failures.failed();
    pass(PollFailures.UNHEALTHY_AFTER.minusNanos(1));
    failures.failed();
    assertFalse(failures.persistent());

    pass(Duration.ofNanos(1));
    assertTrue(failures.persistent());
  }

  @Test
  void aPollWithRecordsEndsTheRun() {
    failures.failed();
    failures.failed();

    assertTrue(failures.returned(true));
    assertFalse(failures.returned(true), "there is no run left to end");
    assertEquals(PollFailures.FIRST_DELAY, failures.failed(), "the delay starts over");
  }

  /// A client that is denied access can return empty polls between the ones that throw.
  @Test
  void emptyPollsBetweenFailuresDoNotEndTheRun() {
    for (int second = 0; second < 30; second += 10) {
      failures.failed();
      pass(PollFailures.MAX_DELAY);
      assertFalse(failures.returned(false));
    }

    assertTrue(failures.persistent());
  }

  @Test
  void anEmptyPollEndsTheRunAfterAQuietPeriod() {
    failures.failed();
    pass(PollFailures.QUIET_PERIOD);

    assertTrue(failures.returned(false));
    pass(PollFailures.UNHEALTHY_AFTER);
    assertFalse(failures.persistent());
  }
}
