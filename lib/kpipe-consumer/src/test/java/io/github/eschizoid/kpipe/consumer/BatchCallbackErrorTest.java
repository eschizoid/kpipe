package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchSink;
import io.github.eschizoid.kpipe.tracing.Tracer;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/// A flush hands each record of the batch its own outcome callback. A callback that throws an
/// `Error` for one record loses only that record's outcome; every other record still gets its
/// callback.
class BatchCallbackErrorTest {

  private static final String TOPIC = "callbacks";
  private static final int BATCH = 4;

  /// Callbacks that count their calls and throw an `AssertionError` on every call.
  private static final class ThrowingCallbacks implements BatchPipelineWrapper.BatchCallbacks {

    final AtomicInteger processed = new AtomicInteger();
    final AtomicInteger failed = new AtomicInteger();
    final AtomicInteger unmarked = new AtomicInteger();

    @Override
    public void markProcessed(final ConsumerRecord<byte[], byte[]> record, final Tracer.SpanScope span) {
      processed.incrementAndGet();
      throw new AssertionError("callback bug");
    }

    @Override
    public void onBatchFailure(
      final ConsumerRecord<byte[], byte[]> record,
      final Exception cause,
      final int retries,
      final Tracer.SpanScope span
    ) {
      failed.incrementAndGet();
      throw new AssertionError("callback bug");
    }

    @Override
    public void leftUnmarked(final ConsumerRecord<byte[], byte[]> record, final Tracer.SpanScope span) {
      unmarked.incrementAndGet();
    }
  }

  @Test
  void aSuccessCallbackThatThrowsAnErrorReachesEveryRecord() {
    final var callbacks = new ThrowingCallbacks();

    flushOneBatch(BatchSink.ofVoid(_ -> {}), callbacks);

    assertEquals(BATCH, callbacks.processed.get());
  }

  @Test
  void aFailureCallbackThatThrowsAnErrorReachesEveryRecord() {
    final var callbacks = new ThrowingCallbacks();

    flushOneBatch(
      BatchSink.ofVoid(_ -> {
        throw new StackOverflowError();
      }),
      callbacks
    );

    assertEquals(BATCH, callbacks.failed.get());
  }

  /// Neither flush gives its records an outcome, but each record still hears that it is over.
  @Test
  void aFlushTheJvmOrAnInterruptEndsReachesEveryRecord() {
    final var jvmFailure = new ThrowingCallbacks();
    assertThrows(OutOfMemoryError.class, () ->
      flushOneBatch(
        BatchSink.ofVoid(_ -> {
          throw new OutOfMemoryError("test");
        }),
        jvmFailure
      )
    );
    assertEquals(BATCH, jvmFailure.unmarked.get());

    final var interrupt = new ThrowingCallbacks();
    flushOneBatch(
      BatchSink.ofVoid(_ -> {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("interrupted");
      }),
      interrupt
    );
    assertTrue(Thread.interrupted());
    assertEquals(BATCH, interrupt.unmarked.get());
  }

  private static void flushOneBatch(final BatchSink<byte[]> sink, final ThrowingCallbacks callbacks) {
    final var scheduler = Executors.newSingleThreadScheduledExecutor();
    final var wrapper = new BatchPipelineWrapper<byte[]>(
      TOPIC,
      TestPipelines.identity(),
      sink,
      new BatchPolicy(BATCH, Duration.ofMinutes(1)),
      scheduler,
      callbacks
    );
    try {
      wrapper.start();
      for (int i = 0; i < BATCH; i++) {
        wrapper.enqueueAsConsumed(new ConsumerRecord<>(TOPIC, 0, i, new byte[0], new byte[0]), new byte[] { (byte) i });
      }
    } finally {
      scheduler.shutdownNow();
    }
  }
}
