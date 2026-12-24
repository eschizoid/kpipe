package io.github.eschizoid.kpipe.consumer;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;

/// A consumer's health, taken with [KPipeConsumer#health()]. Each component is read once, without
/// a lock, so a snapshot taken during a breaker transition can pair the new breaker state with the
/// pause sources from just before it; `pauseSources` itself comes from a single read and is never
/// torn.
///
/// [#healthy()] says whether the consumer can do its job, for alerts and readiness probes. A
/// consumer paused by its circuit breaker is running but not healthy, since the breaker pauses
/// consumption because downstream is failing, and neither is one whose polls keep failing; a manual
/// or backpressure pause is normal flow control and leaves it healthy. A restart fixes neither
/// cause, so a liveness probe should serve [#running()]. How much work is in flight is a load
/// figure, not a health fact, so it lives in
/// [MetricsSnapshot#inFlight()].
///
/// @param running        the consumer has started and is not shutting down, paused or not
/// @param pauseSources   the sources holding a pause, in declaration order; empty when not paused
/// @param circuitBreaker the circuit breaker's state; `CLOSED` when no breaker is configured
/// @param pollsFailing   Kafka polls have been failing for 30 seconds or more, so at least one
///     topic is not consumed; the consumer keeps retrying
public record HealthSnapshot(
  boolean running,
  Set<PauseSource> pauseSources,
  CircuitBreakerState circuitBreaker,
  boolean pollsFailing
) {
  /// Copies `pauseSources` into an unmodifiable set that keeps declaration order.
  ///
  /// @throws NullPointerException if `pauseSources` or `circuitBreaker` is null
  public HealthSnapshot {
    Objects.requireNonNull(pauseSources, "pauseSources");
    Objects.requireNonNull(circuitBreaker, "circuitBreaker");
    pauseSources = pauseSources.isEmpty() ? Set.of() : Collections.unmodifiableSet(EnumSet.copyOf(pauseSources));
  }

  /// @return `true` when at least one source holds a pause
  public boolean paused() {
    return !pauseSources.isEmpty();
  }

  /// @return `true` when the consumer is running, its circuit breaker is not `OPEN` and its polls
  ///     are not failing
  public boolean healthy() {
    return running && circuitBreaker != CircuitBreakerState.OPEN && !pollsFailing;
  }
}
