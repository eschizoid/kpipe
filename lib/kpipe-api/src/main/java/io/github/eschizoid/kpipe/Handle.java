package io.github.eschizoid.kpipe;

import io.github.eschizoid.kpipe.consumer.HealthSnapshot;
import io.github.eschizoid.kpipe.consumer.MetricsSnapshot;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/// Runtime handle for a started KPipe pipeline. Wraps the underlying `KPipeConsumer` and exposes
/// only the operations needed by facade users.
///
/// Implements [AutoCloseable] for try-with-resources usage; the default `close()` performs a
/// graceful shutdown with a 5-second timeout.
public interface Handle extends AutoCloseable {
  /// The consumer's health now: whether it runs, which sources hold a pause, the circuit
  /// breaker's state and whether its Kafka polls keep failing, each read once. `health().healthy()`
  /// is the answer for alerts and readiness probes; wire one with
  /// `HttpHealthServer.fromEnv(handle::health, "app")`.
  ///
  /// @return an immutable point-in-time health view
  HealthSnapshot health();

  /// The consumer's counters now: records received, processed, filtered and failed, in total and
  /// per topic, plus in-flight records, backpressure and circuit breaker figures.
  ///
  /// @return a snapshot of the counters
  MetricsSnapshot metrics();

  /// Waits up to `timeout` for the consumer to shut down.
  ///
  /// @param timeout maximum wait
  /// @return true if shutdown completed within the timeout
  boolean awaitShutdown(final Duration timeout);

  /// Blocks indefinitely until the consumer shuts down (typically via SIGTERM / SIGINT through
  /// the runner's shutdown hook). Returns when shutdown completes.
  ///
  /// @throws InterruptedException if the calling thread is interrupted while waiting
  void awaitShutdown() throws InterruptedException;

  /// Pauses, waits up to `timeout` for dispatched records to finish, then closes, which flushes
  /// the records buffered for batches.
  ///
  /// @param timeout maximum wait for dispatched records before closing
  /// @return `true` only when nothing is left in flight after close, buffered records included
  boolean shutdownGracefully(final Duration timeout);

  /// Snapshot of the top `n` keys by current queue depth, deepest-first. Only meaningful for
  /// `ProcessingMode.KEY_ORDERED` consumers — returns an empty list for SEQUENTIAL and
  /// PARALLEL modes. Intended for ad-hoc diagnostics, not continuous metric emission. The
  /// null-keyed queue (records with a `null` Kafka key) appears with a `null` entry key in
  /// the result; `byte[]` keys are returned as a defensive copy.
  ///
  /// Default implementation returns an empty list so downstream `Handle` implementations
  /// outside this repository don't break when this method is added.
  ///
  /// @param n maximum number of entries to return (must be positive)
  /// @return ordered list of `(key, queueDepth)` entries; never null, may be empty
  default List<Map.Entry<byte[], Integer>> topKeyQueueDepths(final int n) {
    if (n <= 0) throw new IllegalArgumentException("n must be positive, got " + n);
    return List.of();
  }

  /// Default close — graceful shutdown with a 5-second timeout.
  @Override
  default void close() {
    shutdownGracefully(Duration.ofSeconds(5));
  }
}
