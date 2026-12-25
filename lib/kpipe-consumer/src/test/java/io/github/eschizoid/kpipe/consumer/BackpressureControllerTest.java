package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.consumer.BackpressureController.Action;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class BackpressureControllerTest {

  /// A consumer at its limit fetches again when there is room for one more poll. Kafka's default
  /// poll is 500 records.
  @Test
  void theDefaultConsumerResumesOnePollBelowItsLimit() {
    final var inFlight = new AtomicLong(BackpressureController.DEFAULT_HIGH_WATERMARK);
    final var controller = new BackpressureController(
      BackpressureController.DEFAULT_HIGH_WATERMARK,
      BackpressureController.DEFAULT_LOW_WATERMARK,
      inFlight::get
    );
    assertEquals(Action.PAUSE, controller.check(false));

    inFlight.set(BackpressureController.DEFAULT_HIGH_WATERMARK - 499);
    assertEquals(Action.NONE, controller.check(true), "no room for a whole poll yet");

    inFlight.set(BackpressureController.DEFAULT_HIGH_WATERMARK - 500);
    assertEquals(Action.RESUME, controller.check(true));
  }

  @Test
  void shouldRejectInvalidWatermarks() {
    assertThrows(IllegalArgumentException.class, () -> new BackpressureController(0, 0, () -> 0L));
    assertThrows(IllegalArgumentException.class, () -> new BackpressureController(1000, -1, () -> 0L));
    assertThrows(IllegalArgumentException.class, () -> new BackpressureController(1000, 1000, () -> 0L));
    assertThrows(IllegalArgumentException.class, () -> new BackpressureController(500, 1000, () -> 0L));
    assertThrows(NullPointerException.class, () -> new BackpressureController(1000, 700, null));
  }

  @Test
  void shouldIncludeOffendingValueInWatermarkMessages() {
    final var highThrown = assertThrows(IllegalArgumentException.class, () ->
      new BackpressureController(-7, 0, () -> 0L)
    );
    assertTrue(highThrown.getMessage().contains("got -7"), () -> "msg was: " + highThrown.getMessage());

    final var lowThrown = assertThrows(IllegalArgumentException.class, () ->
      new BackpressureController(1000, -3, () -> 0L)
    );
    assertTrue(lowThrown.getMessage().contains("got -3"), () -> "msg was: " + lowThrown.getMessage());
  }

  @ParameterizedTest(name = "value={0}, paused={1} → {2}")
  @CsvSource(
    {
      // Pause: not paused, value reaches or exceeds high watermark
      "1000, false, PAUSE",
      "1500, false, PAUSE",
      // Resume: paused, value at or below low watermark
      "700,  true,  RESUME",
      "0,    true,  RESUME",
      // Hold: below high watermark when not paused
      "999,  false, NONE",
      // Hold: between watermarks when paused
      "701,  true,  NONE",
      "850,  true,  NONE",
      // Hold: already paused, value still above high watermark (no double-pause)
      "1500, true,  NONE",
    }
  )
  void checkReturnsCorrectAction(final long metricValue, final boolean paused, final Action expected) {
    assertEquals(expected, new BackpressureController(1000, 700, () -> metricValue).check(paused));
  }

  @Test
  void eachCheckReadsTheRecordsInFlightAgain() {
    final var inFlight = new AtomicLong(1000);
    final var controller = new BackpressureController(1000, 700, inFlight::get);
    assertEquals(Action.PAUSE, controller.check(false));

    inFlight.set(700);
    assertEquals(Action.RESUME, controller.check(true));
  }
}
