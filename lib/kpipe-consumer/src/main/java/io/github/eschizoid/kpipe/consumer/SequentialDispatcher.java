package io.github.eschizoid.kpipe.consumer;

import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/// Sequential dispatcher: runs the per-record pipeline inline on the calling thread (the
/// consumer thread). One record at a time, in offset order per partition. No executor, no
/// worker pool, no buffering.
///
/// `drainableCount()` is 0 or 1. Running each record before the next poll already limits what the
/// consumer holds, so on a per-record route backpressure has nothing to add; on a batch route the
/// buffered records are what it counts. Shutdown correctness is preserved by
/// `KPipeConsumer.close()`'s `thread.join` on the consumer thread.
final class SequentialDispatcher implements Dispatcher {

  private final AtomicLong inFlight = new AtomicLong(0);

  @Override
  public void dispatch(
    final ConsumerRecord<byte[], byte[]> record,
    final Runnable processTask,
    final Runnable onComplete
  ) {
    inFlight.incrementAndGet();
    try {
      processTask.run();
    } finally {
      inFlight.decrementAndGet();
      onComplete.run();
    }
  }

  @Override
  public long drainableCount() {
    return inFlight.get();
  }

  @Override
  public void close() {
    // No resources to release.
  }
}
