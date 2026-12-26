package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/// Pins the daemon-thread contract on the dispatchers' package-private thread-factory seams.
///
/// Both dispatchers interrupt workers that outlast the drain wait, but a task that ignores
/// interruption or is CPU-bound survives that, and only daemon status lets the JVM exit with one
/// still running. A non-daemon factory therefore turns a shutdown into a hang rather than an
/// error, which is the failure mode worth catching at construction — the constructor is the only
/// place able to see the factory at all.
class DispatcherThreadFactoryContractTest {

  @Test
  void keyOrderedRejectsANonDaemonFactory() {
    final var thrown = assertThrows(IllegalArgumentException.class, () ->
      new KeyOrderedDispatcher(2, Thread.ofPlatform().factory())
    );
    assertTrue(thrown.getMessage().contains("daemon"), "the message should name the violated contract");
  }

  @Test
  void parallelRejectsANonDaemonFactory() {
    final var thrown = assertThrows(IllegalArgumentException.class, () ->
      new ParallelDispatcher((_, _) -> {}, Duration.ofSeconds(1), Thread.ofPlatform().factory())
    );
    assertTrue(thrown.getMessage().contains("daemon"), "the message should name the violated contract");
  }

  @Test
  void daemonFactoriesAndTheProductionDefaultsAreAccepted() {
    assertDoesNotThrow(() -> new KeyOrderedDispatcher(2, Thread.ofPlatform().daemon().factory()).close());
    assertDoesNotThrow(() ->
      new ParallelDispatcher((_, _) -> {}, Duration.ofSeconds(1), Thread.ofPlatform().daemon().factory()).close()
    );
    // The production constructors pass a virtual-thread factory, and virtual threads are always
    // daemon — so the enforcement must not reject the path every consumer actually takes.
    assertDoesNotThrow(() -> new KeyOrderedDispatcher(2).close());
    assertDoesNotThrow(() -> new ParallelDispatcher((_, _) -> {}, Duration.ofSeconds(1)).close());
  }

  /// `ThreadFactory.newThread` is specified to return null when it declines to create a thread,
  /// so the probe must report that as a contract violation rather than dereference it. Without
  /// the guard the caller gets an opaque NullPointerException from inside a constructor.
  @Test
  void aFactoryThatRefusesToCreateAThreadIsRejectedClearly() {
    final ThreadFactory refuses = r -> null;

    final var fromKeyOrdered = assertThrows(IllegalArgumentException.class, () -> new KeyOrderedDispatcher(2, refuses));
    assertTrue(fromKeyOrdered.getMessage().contains("refused"), "the message should say the factory refused");

    final var fromParallel = assertThrows(IllegalArgumentException.class, () ->
      new ParallelDispatcher((_, _) -> {}, Duration.ofSeconds(1), refuses)
    );
    assertTrue(fromParallel.getMessage().contains("refused"), "the message should say the factory refused");
  }

  /// A null factory is a caller mistake worth naming, not an NPE thrown from inside a
  /// constructor several frames below where the argument was passed.
  @Test
  void aNullFactoryIsRejectedClearly() {
    final var fromKeyOrdered = assertThrows(IllegalArgumentException.class, () -> new KeyOrderedDispatcher(2, null));
    assertTrue(fromKeyOrdered.getMessage().contains("null"), "the message should name the null argument");

    final var fromParallel = assertThrows(IllegalArgumentException.class, () ->
      new ParallelDispatcher((_, _) -> {}, Duration.ofSeconds(1), null)
    );
    assertTrue(fromParallel.getMessage().contains("null"), "the message should name the null argument");
  }

  /// `ThreadFactory` is not required to hand back an unstarted thread, and a probe that runs work
  /// would both have side effects and leave the dispatcher not owning the thread's lifecycle.
  @Test
  void aFactoryReturningAStartedThreadIsRejected() {
    final ThreadFactory startsIt = r -> {
      final var t = Thread.ofPlatform().daemon().unstarted(r);
      t.start();
      return t;
    };

    assertThrows(IllegalArgumentException.class, () -> new KeyOrderedDispatcher(2, startsIt));
    assertThrows(IllegalArgumentException.class, () ->
      new ParallelDispatcher((_, _) -> {}, Duration.ofSeconds(1), startsIt)
    );
  }

  /// The factory returned by validation applies the same checks to every later thread, not only
  /// to the construction probe. A factory that passes once and then misbehaves would otherwise
  /// surface as an opaque failure at dispatch time.
  @Test
  void everyThreadTheFactoryLaterProducesIsValidated() {
    final var calls = new AtomicInteger();
    final ThreadFactory goodThenBad = r -> {
      if (calls.incrementAndGet() == 1) {
        return Thread.ofPlatform().daemon().unstarted(r);
      }
      return null;
    };

    final var dispatcher = new KeyOrderedDispatcher(2, goodThenBad);
    assertThrows(IllegalStateException.class, () -> dispatcher.dispatch(record(1L), () -> {}, () -> {}));
  }

  /// A worker whose `start` throws never drains its queue. The key must get a new worker for its
  /// next record, and the record that failed must not run or stay counted as in flight.
  @Test
  void aKeyWhoseWorkerFailsToStartGetsANewWorkerForTheNextRecord() throws InterruptedException {
    final var calls = new AtomicInteger();
    // The first call is the probe in the constructor.
    final ThreadFactory firstWorkerFailsToStart = r ->
      calls.incrementAndGet() == 2 ? new UnstartableThread(r) : Thread.ofPlatform().daemon().unstarted(r);
    final var dispatcher = new KeyOrderedDispatcher(2, firstWorkerFailsToStart);
    final var failedRuns = new AtomicInteger();
    final var nextRan = new CountDownLatch(1);

    assertThrows(RejectedExecutionException.class, () ->
      dispatcher.dispatch(record(1L), failedRuns::incrementAndGet, () -> {})
    );
    assertEquals(0L, dispatcher.drainableCount(), "the failed record is still counted as in flight");

    dispatcher.dispatch(record(2L), nextRan::countDown, () -> {});
    assertTrue(nextRan.await(5, TimeUnit.SECONDS), "the key has no worker for its next record");
    assertEquals(0, failedRuns.get(), "the record whose dispatch failed ran anyway");
    dispatcher.close();
  }

  private static final class UnstartableThread extends Thread {

    UnstartableThread(final Runnable task) {
      super(task);
      setDaemon(true);
    }

    @Override
    public void start() {
      throw new RejectedExecutionException("no thread available");
    }
  }

  private static ConsumerRecord<byte[], byte[]> record(final long offset) {
    return new ConsumerRecord<>(
      "contract-topic",
      0,
      offset,
      "k".getBytes(StandardCharsets.UTF_8),
      "v".getBytes(StandardCharsets.UTF_8)
    );
  }

  /// The parallel path must roll back the in-flight count when the factory violates its contract
  /// on a later call, and must surface the violation rather than reporting it as backpressure.
  ///
  /// `dispatch` increments the in-flight count before submitting, so any escape without a
  /// rollback strands it — and that count drives the backpressure watermark and the drain wait,
  /// leaving a consumer paused with nothing to resume it. The bad factory here returns a
  /// non-daemon thread rather than null, because the executor rejects a null-returning factory on
  /// its own and the assertions would then hold whether or not the guard exists.
  @Test
  void aParallelFactoryThatDeclinesLaterDoesNotStrandTheInFlightCount() {
    final var rejections = new AtomicInteger();
    final var calls = new AtomicInteger();
    final var dispatcher = new ParallelDispatcher(
      (r, e) -> rejections.incrementAndGet(),
      Duration.ofSeconds(1),
      // A non-daemon thread on the second call, not null: the JDK executor rejects a
      // null-returning factory by itself, so null would pass with or without the wrapper.
      r ->
        calls.incrementAndGet() == 1
          ? Thread.ofPlatform().daemon().unstarted(r)
          : Thread.ofPlatform().daemon(false).unstarted(r)
    );

    assertThrows(IllegalStateException.class, () -> dispatcher.dispatch(record(1L), () -> {}, () -> {}));

    assertEquals(0L, dispatcher.drainableCount(), "the in-flight count was stranded by the violation");
    assertEquals(0, rejections.get(), "a contract violation is not backpressure and must not be handled as it");
    dispatcher.close();
  }
}
