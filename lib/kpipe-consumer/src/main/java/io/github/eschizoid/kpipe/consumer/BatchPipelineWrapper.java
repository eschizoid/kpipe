package io.github.eschizoid.kpipe.consumer;

import io.github.eschizoid.kpipe.pipeline.Pipeline;
import io.github.eschizoid.kpipe.record.RecordContext;
import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchResult;
import io.github.eschizoid.kpipe.sink.BatchSink;
import io.github.eschizoid.kpipe.tracing.Tracer;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/// Internal per-topic batch buffer. Owns a queue of `(record, value)` pairs and flushes either on
/// size or on age (whichever fires first), or on shutdown drain. The user [BatchSink] returns a
/// [BatchResult] naming per-record outcomes; succeeded records have their offsets marked
/// processed, failed records are routed through the caller-supplied [BatchCallbacks#onBatchFailure]
/// hook (DLQ + error handler). A failed record's offset is marked only once it is durably parked in
/// the DLQ (or no DLQ is configured); a failed DLQ send leaves it pending for reprocessing.
///
/// **Thread-safety.** A single [ReentrantLock] guards the buffer.
/// `enqueue` may be called from many virtual-thread workers at once
/// (parallel and key-ordered modes), or serialized on the consumer
/// thread (sequential mode); the lock makes both safe. `tick` runs on
/// the shared scheduler and `close` runs from the shutdown path. All
/// paths serialize through the same lock, so the buffer, the
/// `oldestEnqueueNanos` timestamp and the `bufferedCount` stay coherent.
///
/// **Backpressure participation.** The wrapper exposes a [#bufferedCount] gauge that the owning
/// consumer adds to its in-flight count. Without that addition, buffered records would be invisible
/// to the watermark check — a slow batch sink could let the buffer grow unbounded while the
/// consumer kept polling.
/// `bufferedCount` increments on each [#enqueue] call and decrements after every flush by the
/// snapshot size.
///
/// @param <T> deserialized value type
final class BatchPipelineWrapper<T> implements AutoCloseable {

  private static final Logger LOGGER = System.getLogger(BatchPipelineWrapper.class.getName());

  /// Hooks back into the owning consumer for offset bookkeeping and failure handling. Decouples
  /// the wrapper from `KPipeConsumer`'s package-private state for testability.
  interface BatchCallbacks {
    /// Mark a record's offset as successfully processed (after a successful batch flush). The
    /// callback owns `span` from here and closes it.
    void markProcessed(ConsumerRecord<byte[], byte[]> record, Tracer.SpanScope span);

    /// Handle a record that was part of a failed batch: increment error metrics, route to the DLQ
    /// if one is configured, and invoke the error handler. The offset is marked processed only if
    /// the record reaches a durable terminal state — successfully parked in the DLQ, or no DLQ is
    /// configured (log-and-advance). A failed DLQ send leaves the offset pending so the record is
    /// reprocessed on restart rather than silently dropped. `retries` is how many retries the
    /// record took before it was buffered. The callback owns `span` from here and closes it.
    void onBatchFailure(ConsumerRecord<byte[], byte[]> record, Exception cause, int retries, Tracer.SpanScope span);

    /// Handle a record that a flush left without an outcome, because the flush was interrupted or
    /// the JVM failed. Its offset stays unmarked, so it is redelivered. The callback owns `span`
    /// from here and closes it.
    default void leftUnmarked(final ConsumerRecord<byte[], byte[]> record, final Tracer.SpanScope span) {
      span.close();
    }

    /// Called after a flush's dispatch has lowered [#bufferedCount], on the thread that ran the
    /// flush. The owning consumer uses it to end an in-flight backpressure wait the flush drained.
    default void onBufferReleased() {}

    /// Whether the owning consumer has begun shutting down. An interruption seen in a sink's
    /// exception while the consumer is running came from the sink's own machinery, not from
    /// shutdown, and is an ordinary failure.
    default boolean consumerClosing() {
      return false;
    }
  }

  private final String topic;
  private final Pipeline<T> pipeline;
  private final BatchSink<T> sink;
  private final BatchPolicy policy;
  private final ScheduledExecutorService scheduler;
  private final BatchCallbacks callbacks;

  private final ReentrantLock lock = new ReentrantLock();
  private final List<Entry<T>> buffer = new ArrayList<>();
  private final AtomicLong bufferedCount = new AtomicLong(0);

  /// Dispatches handed out by [#flushLocked] that have not finished running. Decremented when the
  /// dispatch ends, whatever the outcome.
  ///
  /// The increment happens while the flush lock is still held, not when the dispatch starts. That
  /// is what makes a `close()` arriving after a flush released the lock — but before that flush's
  /// dispatch began — still see the work outstanding. Moving it into the dispatch narrows the
  /// window rather than closing it, and the window is too narrow for a racing test to enter
  /// reliably: `BatchCloseDrainFrayTest` gates it under Fray's controlled scheduler instead.
  private final AtomicInteger dispatchesInFlight = new AtomicInteger();

  private final ReentrantLock quiesceLock = new ReentrantLock();
  private final Condition dispatchesQuiesced = quiesceLock.newCondition();
  /// Set while a flush asked for by [#requestFlush] is queued or running, so repeated requests do
  /// not pile up behind a slow sink.
  private final AtomicBoolean flushRequested = new AtomicBoolean(false);
  /// The buffer's size, written under [#lock] and read without it. Unlike [#bufferedCount] it
  /// leaves out records a flush has already taken, which another flush could not release.
  private volatile int waiting;
  private long oldestEnqueueNanos;
  private ScheduledFuture<?> tickFuture;

  BatchPipelineWrapper(
    final String topic,
    final Pipeline<T> pipeline,
    final BatchSink<T> sink,
    final BatchPolicy policy,
    final ScheduledExecutorService scheduler,
    final BatchCallbacks callbacks
  ) {
    this.topic = topic;
    this.pipeline = pipeline;
    this.sink = sink;
    this.policy = policy;
    this.scheduler = scheduler;
    this.callbacks = callbacks;
  }

  Pipeline<T> pipeline() {
    return pipeline;
  }

  /// Schedules the periodic age-trigger tick. The tick fires at half the configured `maxAge`
  /// to bound flush-latency overshoot to ~50% of the policy.
  void start() {
    final var tickMs = Math.max(50L, policy.maxAge().toMillis() / 2);
    tickFuture = scheduler.scheduleWithFixedDelay(this::tick, tickMs, tickMs, TimeUnit.MILLISECONDS);
  }

  /// [#enqueue(ConsumerRecord, Object, RecordContext, int, Tracer.SpanScope)] with the record as it
  /// was consumed and no retries, so any `rekey` or `withHeader` is lost. For tests that drive the
  /// wrapper directly; the consumer buffers the current record.
  void enqueueAsConsumed(final ConsumerRecord<byte[], byte[]> record, final T value) {
    enqueue(record, value, new KafkaRecordContext(record), 0, Tracer.SpanScope.noop());
  }

  /// Adds `(record, value)` to the buffer, with `context` as the record a batch sink reads through
  /// [RecordContext#currentBatch()] and `retries` as the retries the record took before it was
  /// buffered, which a flush failure reports. `span` is the record's span; the flush outcome
  /// closes it, so a record's trace covers the time it waits in the buffer. If the new size meets
  /// the policy threshold, flushes inline. The caller must already have driven the pipeline
  /// (`pipeline.process(...)`) and only enqueue the `Passed` value; filtered records skip
  /// enqueueing entirely.
  ///
  /// `bufferedCount` is incremented before the lock is released so backpressure observes the
  /// new buffered record on its next check. The matching decrement happens in [#flushLocked] after
  /// the user sink returns.
  void enqueue(
    final ConsumerRecord<byte[], byte[]> record,
    final T value,
    final RecordContext context,
    final int retries,
    final Tracer.SpanScope span
  ) {
    Runnable dispatch = null;
    lock.lock();
    try {
      if (buffer.isEmpty()) oldestEnqueueNanos = System.nanoTime();
      buffer.add(new Entry<>(record, value, context, retries, span));
      waiting = buffer.size();
      bufferedCount.incrementAndGet();
      if (buffer.size() >= policy.maxSize()) dispatch = flushLocked();
    } finally {
      lock.unlock();
    }
    runDispatch(dispatch);
  }

  /// Returns the current count of records buffered in this wrapper across both completed and
  /// pending flushes. Used by [KPipeConsumer] to include buffered records in the watermark
  /// check.
  long bufferedCount() {
    return bufferedCount.get();
  }

  /// The records in the buffer, which a flush started now would take. [#bufferedCount] also counts
  /// those a running flush has taken.
  int waiting() {
    return waiting;
  }

  /// Whether [#requestFlush] would start a flush: records are waiting in the buffer, and no
  /// requested flush is queued or running.
  boolean flushable() {
    return waiting > 0 && !flushRequested.get();
  }

  /// Flushes the buffer on the scheduler's thread, whatever its size and age. Returns at once: the
  /// caller is the consumer thread, which has to keep polling while the sink runs. Does nothing
  /// unless the buffer is [#flushable].
  void requestFlush() {
    if (waiting == 0 || !flushRequested.compareAndSet(false, true)) return;
    try {
      scheduler.execute(this::runRequestedFlush);
    } catch (final RejectedExecutionException e) {
      // The scheduler stops only when the consumer closes, and close() flushes the buffer itself.
      flushRequested.set(false);
    }
  }

  private void runRequestedFlush() {
    try {
      flushNow();
    } catch (final Throwable t) {
      LOGGER.log(Level.ERROR, "Requested batch flush failed for topic " + topic, t);
      throw t;
    } finally {
      flushRequested.set(false);
      // Records buffered while this flush ran can be flushed only from here on.
      notifyReleased();
    }
  }

  private void flushNow() {
    final Runnable dispatch;
    lock.lock();
    try {
      dispatch = flushLocked();
    } finally {
      lock.unlock();
    }
    runDispatch(dispatch);
  }

  private void tick() {
    try {
      Runnable dispatch = null;
      lock.lock();
      try {
        if (buffer.isEmpty()) return;
        final var ageNanos = System.nanoTime() - oldestEnqueueNanos;
        if (ageNanos >= policy.maxAge().toNanos()) dispatch = flushLocked();
      } finally {
        lock.unlock();
      }
      // Outside the lock, but inside this try: an Error escaping the dispatch has to reach the
      // log below just as one from the flush does, or the operator loses the only line that
      // says this topic stopped age-flushing.
      runDispatch(dispatch);
    } catch (final Throwable t) {
      // In practice only one of the JVM's own failures reaches here. The other paths through
      // flushLocked are closed: the sink call and both callback loops catch everything else, a
      // null BatchResult is handled explicitly, and BatchResult's canonical constructor rejects
      // null collections and null elements while still inside the user's sink call. "In practice"
      // because System.Logger is pluggable through the LoggerFinder SPI, so a throwing
      // implementation would arrive here from the log calls themselves.
      //
      // The age comparison above is a subtler case. BatchPolicy does not bound maxAge, and
      // Duration.toNanos() overflows past roughly 292 years, so a large enough policy would throw
      // ArithmeticException on that line. What prevents it is that start() derives the tick period
      // from the same maxAge via toMillis(), which overflows three orders of magnitude later: any
      // value big enough to break toNanos() schedules the first tick centuries out, so this code
      // never runs. That coupling is load-bearing — a fixed tick period would open the path.
      //
      // The log is what an operator sees. The rethrow is a separate decision: a periodic task that
      // throws is cancelled and never rescheduled, so this permanently stops the age trigger for
      // this topic, and records then flush only on the size threshold and on shutdown drain. That
      // is the intended trade: the JVM itself has failed, and continuing to schedule flushes on it
      // is worse than letting a low-volume topic miss its age deadline.
      LOGGER.log(Level.ERROR, "Batch tick failed for topic " + topic, t);
      throw t;
    }
  }

  /// Caller must hold `lock`. Snapshots the buffer's values into a single pre-sized list, clears
  /// the buffer, drives the sink, and returns the per-record outcome dispatch for the caller to
  /// run **after releasing the lock** (or `null` when there was nothing to flush).
  ///
  /// The split is the point. `sink.apply` runs here, under the lock, because `BatchSink`'s
  /// contract promises implementers that flushes never overlap and so need not be thread-safe.
  /// The outcome dispatch carries no such promise and is the expensive half: `onBatchFailure`
  /// reaches a synchronous DLQ produce that waits for a broker ack, and a whole-batch failure
  /// performs one per record, serially. Holding the lock across that blocked every other worker
  /// enqueueing to this topic for the whole dispatch — measured at 221ms for a 20-record batch
  /// against a 10ms-per-record DLQ, and scaling with batch size times the produce timeout.
  ///
  /// `bufferedCount` still comes down only once the dispatch has run, so the gauge keeps counting
  /// records this wrapper still owns rather than dropping them the moment the sink returns.
  ///
  /// The buffer itself is reused — `ArrayList.clear()` keeps the backing array, so steady-state
  /// flushes don't reallocate the buffer. Only the per-flush snapshot list (used to walk records
  /// after `flush` has finished iterating values) is allocated fresh per cycle.
  private Runnable flushLocked() {
    final var size = buffer.size();
    if (size == 0) return null;
    final var snapshot = new ArrayList<>(buffer);
    final var values = new ArrayList<T>(size);
    final var contexts = new ArrayList<RecordContext>(size);
    for (final var entry : snapshot) {
      values.add(entry.value());
      contexts.add(entry.context());
    }
    buffer.clear();
    waiting = 0;

    final Runnable dispatch;
    try {
      dispatch = flush(snapshot, values, contexts);
    } catch (final Throwable t) {
      // `flush` catches everything the sink can raise except the JVM's own failures, so reaching
      // here means one of those. The records have already left the buffer, so the gauge has to
      // come down even though no dispatch will run for them.
      bufferedCount.addAndGet(-size);
      snapshot.forEach(this::leaveUnmarked);
      throw t;
    }
    dispatchesInFlight.incrementAndGet();
    return () -> {
      try {
        dispatch.run();
      } finally {
        bufferedCount.addAndGet(-size);
        releaseBuffer();
      }
    };
  }

  /// Reports the lowered `bufferedCount` and then marks the dispatch finished. The callback is
  /// guarded: if it threw, `dispatchesInFlight` would never return to zero and `close()` would
  /// wait in [#awaitDispatchesQuiesced] forever, and the exception would escape `enqueue` on a
  /// worker or cancel the age tick on the scheduler.
  private void releaseBuffer() {
    try {
      notifyReleased();
    } finally {
      dispatchFinished();
    }
  }

  private void notifyReleased() {
    try {
      callbacks.onBufferReleased();
    } catch (final RuntimeException e) {
      LOGGER.log(Level.WARNING, "onBufferReleased threw after a flush of topic " + topic, e);
    }
  }

  /// Runs a dispatch returned by [#flushLocked]. Callers invoke this after releasing `lock`. A
  /// dispatch reports outcomes for many records, and a size-triggered one runs on the thread of the
  /// record that filled the buffer, so it runs with no current record.
  private void runDispatch(final Runnable dispatch) {
    if (dispatch == null) return;
    RecordContext.callWithout(() -> {
      dispatch.run();
      return null;
    });
  }

  private void dispatchFinished() {
    if (dispatchesInFlight.decrementAndGet() > 0) return;
    quiesceLock.lock();
    try {
      dispatchesQuiesced.signalAll();
    } finally {
      quiesceLock.unlock();
    }
  }

  /// Blocks until no dispatch is running. Only `close()` calls this, and only after running its own
  /// flush, so what it waits for is a dispatch started by the age tick or by [#requestFlush].
  /// Neither is stopped by `close()` once it runs, and both release the flush lock before running
  /// their dispatch, so the lock alone does not hold `close()` back.
  ///
  /// The wait is unbounded, which is what it was before the dispatch moved out of the lock: back
  /// then `close()` blocked on `lock.lock()` for as long as the dispatch took. It is interruptible
  /// now, which that version was not.
  private void awaitDispatchesQuiesced() {
    quiesceLock.lock();
    try {
      while (dispatchesInFlight.get() > 0) dispatchesQuiesced.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      // Returning here leaves callbacks running while the consumer tears down around them, which
      // is worth a line in the log rather than a silent early return — the dispatcher logs the
      // same situation the same way.
      LOGGER.log(
        Level.WARNING,
        "Interrupted while draining batch outcome dispatches for topic {0}; {1} still in flight",
        topic,
        dispatchesInFlight.get()
      );
    } finally {
      quiesceLock.unlock();
    }
  }

  /// Calls the sink and classifies the [BatchResult], then returns the dispatch that will walk the
  /// snapshot exactly once. Logging any out-of-range indexes and building the synthetic failure for
  /// uncovered positions happen here, with the sink, because they are pure computation over the
  /// result — only the callbacks themselves are deferred. Sink-throw and null-result both fall back
  /// to whole-batch failure with a clear log line.
  private Runnable flush(final List<Entry<T>> snapshot, final List<T> values, final List<RecordContext> contexts) {
    final var size = snapshot.size();

    final BatchResult result;
    try {
      // A flush covers many records: none of them is current, and the sink reads them all through
      // RecordContext.currentBatch().
      result = RecordContext.callWithBatch(contexts, () -> sink.apply(values));
    } catch (final Exception e) {
      if (interruptedFlush(e)) return leaveUnmarked(snapshot, e);
      logBatchFailure("threw", size, e);
      return failAll(snapshot, e);
    } catch (final Error e) {
      final var failure = UncaughtErrorException.routing(e);
      logBatchFailure("threw", size, failure);
      return failAll(snapshot, failure);
    }
    if (result == null) {
      if (interruptedFlush(null)) return leaveUnmarked(snapshot, null);
      final var cause = new IllegalStateException(
        "BatchSink returned null BatchResult for topic " + topic + " (" + size + " records)"
      );
      logBatchFailure("returned null", size, cause);
      return failAll(snapshot, cause);
    }

    // BitSet is constant-time `set` / `get` on primitive int indexes — no boxing on the hot path,
    // unlike `HashSet<Integer>`. Sized exactly to the batch so all sets land in word 0 for small
    // batches.
    final var succeeded = new BitSet(size);
    for (final var i : result.succeededIndexes()) {
      if (i != null && i >= 0 && i < size) succeeded.set(i);
      else logOutOfRange("succeeded", i, size);
    }
    final var failedByIndex = result.failedByIndex();
    for (final var i : failedByIndex.keySet()) {
      if (i == null || i < 0 || i >= size) logOutOfRange("failed", i, size);
    }

    IllegalStateException violation = null;
    // First pass: count missing indexes without allocating a list. Build the list only on the
    // contract-violation path (rare); the common success path stays allocation-free.
    var missingCount = 0;
    for (int i = 0; i < size; i++) {
      if (!succeeded.get(i) && !failedByIndex.containsKey(i)) missingCount++;
    }
    if (missingCount > 0) {
      final var missing = new ArrayList<Integer>(missingCount);
      for (int i = 0; i < size; i++) {
        if (!succeeded.get(i) && !failedByIndex.containsKey(i)) missing.add(i);
      }
      violation = new IllegalStateException(
        "BatchSink for topic " +
          topic +
          " did not account for indexes " +
          missing +
          " in a batch of " +
          size +
          " — treating as failures to avoid silent data loss"
      );
      LOGGER.log(Level.WARNING, violation.getMessage(), violation);
    }
    final var coverageViolation = violation;
    final var interruption = failedByIndex.values().stream().filter(Interruptions::isInterruptionRelated).findFirst();
    final var interrupted = interruptedFlush(interruption.orElse(null));
    if (interrupted) logInterrupted(snapshot, interruption.orElse(null));

    return () -> {
      for (int i = 0; i < size; i++) {
        final var entry = snapshot.get(i);
        final var record = entry.record();
        final var retries = entry.retries();
        // Per-iteration guard: a throwing callback (a custom OffsetManager in markProcessed, or a
        // buggy hook) must not abort the loop and strand the REMAINING records with no outcome at
        // all — every record in the batch gets its callback attempt. The failing record's own
        // outcome is lost (logged at ERROR); its offset stays unmarked, so it is reprocessed rather
        // than dropped.
        try {
          if (succeeded.get(i)) {
            callbacks.markProcessed(record, entry.span());
            continue;
          }
          // An interrupted flush did not finish, so a record it did not report as succeeded may
          // never have reached the sink; it stays unmarked and is redelivered.
          if (interrupted) {
            leaveUnmarked(entry);
            continue;
          }
          final var perRecordCause = failedByIndex.get(i);
          callbacks.onBatchFailure(
            record,
            perRecordCause != null
              ? perRecordCause
              : (coverageViolation != null
                  ? coverageViolation
                  : new IllegalStateException("BatchSink contract violation at index " + i + " for topic " + topic)),
            retries,
            entry.span()
          );
        } catch (final Throwable callbackEx) {
          if (UncaughtErrorException.isJvmFailure(callbackEx)) throw callbackEx;
          if (callbackEx instanceof InterruptedException) Thread.currentThread().interrupt();
          LOGGER.log(
            Level.ERROR,
            "Batch outcome callback threw for " +
              RecordProcessor.position(record) +
              "; continuing with the remaining records (offset stays unmarked, record will be reprocessed)",
            callbackEx
          );
        }
      }
      if (interrupted) Thread.currentThread().interrupt();
    };
  }

  /// Whether a flush ended because its thread was interrupted: the thread's interrupt flag is
  /// set, as the usual idiom leaves it, or the consumer is shutting down and `cause` comes from an
  /// interruption. Outside shutdown, an interruption buried in a sink's exception is an ordinary
  /// failure, because the consumer thread itself was not interrupted.
  private boolean interruptedFlush(final Throwable cause) {
    if (Thread.currentThread().isInterrupted()) return true;
    return cause != null && callbacks.consumerClosing() && Interruptions.isInterruptionRelated(cause);
  }

  /// The dispatch for a flush its thread's interruption cut short. Every record stays unmarked, so
  /// it is redelivered instead of being failed and, with no DLQ, committed. The interrupt is
  /// restored for the thread running the dispatch.
  private Runnable leaveUnmarked(final List<Entry<T>> snapshot, final Throwable cause) {
    logInterrupted(snapshot, cause);
    return () -> {
      snapshot.forEach(this::leaveUnmarked);
      Thread.currentThread().interrupt();
    };
  }

  private void logInterrupted(final List<Entry<T>> snapshot, final Throwable cause) {
    final var lowestOffsetByPartition = new TreeMap<Integer, Long>();
    for (final var entry : snapshot) {
      lowestOffsetByPartition.merge(entry.record().partition(), entry.record().offset(), Math::min);
    }
    LOGGER.log(
      Level.WARNING,
      "Batch flush of " +
        snapshot.size() +
        " records for topic " +
        topic +
        " was interrupted; the records it did not report as succeeded stay unmarked and will be" +
        " redelivered (lowest offset per partition: " +
        lowestOffsetByPartition +
        ")",
      cause
    );
  }

  private Runnable failAll(final List<Entry<T>> snapshot, final Exception cause) {
    return () -> {
      for (final var entry : snapshot) {
        try {
          callbacks.onBatchFailure(entry.record(), cause, entry.retries(), entry.span());
        } catch (final Throwable callbackEx) {
          if (UncaughtErrorException.isJvmFailure(callbackEx)) throw callbackEx;
          if (callbackEx instanceof InterruptedException) Thread.currentThread().interrupt();
          LOGGER.log(
            Level.ERROR,
            "Batch failure callback threw for " +
              RecordProcessor.position(entry.record()) +
              "; continuing with the remaining records",
            callbackEx
          );
        }
      }
    };
  }

  private void logOutOfRange(final String kind, final Integer index, final int batchSize) {
    LOGGER.log(
      Level.WARNING,
      "BatchSink returned out-of-range {0} index {1} for topic {2} (batchSize={3})",
      kind,
      index,
      topic,
      batchSize
    );
  }

  private void logBatchFailure(final String kind, final int size, final Throwable cause) {
    LOGGER.log(
      Level.WARNING,
      "Batch sink {0} for topic {1} ({2} records); falling back to whole-batch failure: {3}",
      kind,
      topic,
      size,
      cause.getMessage()
    );
  }

  /// Must not be called from inside an outcome callback. The drain below waits on a counter that
  /// only the calling dispatch can decrement, so a re-entrant close blocks itself — where the old
  /// lock-held dispatch would simply have re-entered the reentrant lock on the same thread.
  @Override
  public void close() {
    if (tickFuture != null) tickFuture.cancel(false);
    // Both lines matter for the drain. The first flushes and runs its own dispatch; the second
    // waits out any dispatch the scheduler started, which the flush lock does not hold close()
    // back for.
    flushNow();
    awaitDispatchesQuiesced();
  }

  record Entry<T>(
    ConsumerRecord<byte[], byte[]> record,
    T value,
    RecordContext context,
    int retries,
    Tracer.SpanScope span
  ) {}

  private void leaveUnmarked(final Entry<T> entry) {
    callbacks.leftUnmarked(entry.record(), entry.span());
  }
}
