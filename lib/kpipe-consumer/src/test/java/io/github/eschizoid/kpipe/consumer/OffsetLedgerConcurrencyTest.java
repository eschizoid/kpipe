package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/// The commit frontier while records are tracked and finished on other threads. With an
/// [OffsetStore] the periodic commit reads it on a thread of its own, so it can read at any point
/// between two changes.
class OffsetLedgerConcurrencyTest {

  private static final String TOPIC = "orders";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

  /// Two records are tracked and the second one finishes first. Until the first one is done, no
  /// frontier may pass it.
  @Test
  void theFrontierNeverPassesARecordThatIsStillRunning() throws Exception {
    final var ledger = new OffsetLedger();
    final var firstUnfinished = new AtomicLong(0);
    final var running = new AtomicBoolean(true);
    final var passed = new AtomicLong();
    final var reader = Thread.ofPlatform().start(() -> {
      while (running.get()) {
        // Every record below this one has finished, so a frontier read afterwards may
        // reach it, and
        // anything above it only once it has moved on.
        final var frontier = ledger.frontier(PARTITION).orElse(0L);
        if (frontier > firstUnfinished.get()) passed.incrementAndGet();
      }
    });

    for (long offset = 0; offset < 2_000_000; offset += 2) {
      ledger.track(TOPIC, 0, offset);
      ledger.track(TOPIC, 0, offset + 1);
      ledger.markProcessed(TOPIC, 0, offset + 1);
      firstUnfinished.set(offset + 2);
      ledger.markProcessed(TOPIC, 0, offset);
    }
    running.set(false);
    reader.join();

    assertEquals(0, passed.get());
  }
}
