package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.OptionalLong;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class PartitionOffsetsTest {

  private final PartitionOffsets offsets = new PartitionOffsets(new TopicPartition("orders", 0));

  @Test
  void aMarkBeforeTheOffsetIsTrackedDoesNotCount() {
    offsets.track(1L);
    offsets.markProcessed(2L);
    offsets.track(2L);
    offsets.markProcessed(1L);

    assertEquals(OptionalLong.of(2L), offsets.read().frontier());
  }

  /// The second mark of 1 is still waiting to be taken when 1 is tracked again.
  @Test
  void aSecondMarkDoesNotCountForAnOffsetTrackedAgainLater() {
    offsets.track(1L);
    offsets.track(2L);
    offsets.markProcessed(1L);
    offsets.markProcessed(1L);
    offsets.track(1L);
    offsets.markProcessed(2L);

    assertEquals(OptionalLong.of(1L), offsets.read().frontier());
    assertEquals(1, offsets.read().pendingCount());
  }

  @Test
  void aSecondMarkDoesNotCountForTheHighestOffsetTrackedAgainLater() {
    offsets.track(1L);
    offsets.markProcessed(1L);
    offsets.markProcessed(1L);
    offsets.track(1L);

    assertEquals(OptionalLong.of(1L), offsets.read().frontier());
    assertEquals(1, offsets.read().pendingCount());
  }

  @Test
  void theHighestFinishedOffsetNeverGoesBack() {
    for (var offset = 1L; offset <= 3; offset++) offsets.track(offset);
    offsets.markProcessed(3L);
    assertEquals(OptionalLong.of(3L), offsets.read().highestProcessed());

    offsets.markProcessed(1L);
    offsets.markProcessed(2L);
    assertEquals(OptionalLong.of(3L), offsets.read().highestProcessed());
    assertEquals(OptionalLong.of(4L), offsets.read().frontier());
  }

  /// More records than one drain takes finish while none is tracked or read.
  @Test
  void anyNumberOfMarksCanWaitForAReader() {
    final var records = 10_000;
    for (var offset = 0L; offset < records; offset++) offsets.track(offset);
    for (var offset = records - 1L; offset > 0; offset--) offsets.markProcessed(offset);

    assertEquals(OptionalLong.of(0L), offsets.read().frontier());
    assertEquals(1, offsets.read().pendingCount());

    offsets.markProcessed(0L);
    assertEquals(OptionalLong.of(records), offsets.read().frontier());
  }
}
