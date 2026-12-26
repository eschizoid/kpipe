package io.github.eschizoid.kpipe.consumer;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/// Chooses which partitions the next poll skips, so the records in flight spread over all the
/// partitions that have data. The Kafka client hands out one fetched partition at a time, and a
/// limit on the records in flight can fill up with the keys of the first few.
///
/// Used by the consumer thread. Only [Load#run()] is called from other threads.
final class PartitionBalancer {

  /// The records of one partition that are in flight. It is the completion callback of each of
  /// them, so counting them allocates nothing per record.
  static final class Load implements Runnable {

    private final TopicPartition partition;
    private final Runnable onComplete;
    private final AtomicInteger inFlight = new AtomicInteger();

    private Load(final TopicPartition partition, final Runnable onComplete) {
      this.partition = partition;
      this.onComplete = onComplete;
    }

    @Override
    public void run() {
      inFlight.decrementAndGet();
      onComplete.run();
    }
  }

  private final int pollSize;
  private final Runnable onComplete;
  private final Map<TopicPartition, Load> loads = new HashMap<>();
  private Load last;

  PartitionBalancer(final int pollSize, final Runnable onComplete) {
    this.pollSize = pollSize;
    this.onComplete = onComplete;
  }

  /// Counts `record` as in flight.
  ///
  /// @return the callback that ends it
  Runnable started(final ConsumerRecord<?, ?> record) {
    if (
      last == null || last.partition.partition() != record.partition() || !last.partition.topic().equals(record.topic())
    ) {
      last = loads.computeIfAbsent(new TopicPartition(record.topic(), record.partition()), p ->
        new Load(p, onComplete)
      );
    }
    last.inFlight.incrementAndGet();
    return last;
  }

  /// The partitions with at least one poll more in flight than the least loaded partition that
  /// still has records to fetch. Empty when no partition is that far ahead.
  Collection<TopicPartition> ahead(final Consumer<?, ?> kafka) {
    var most = 0;
    for (final var load : loads.values()) most = Math.max(most, load.inFlight.get());
    if (most < pollSize) return List.of();
    final var assignment = kafka.assignment();
    if (loads.keySet().retainAll(assignment)) last = null;
    var least = Integer.MAX_VALUE;
    for (final var partition : assignment) {
      final var inFlight = inFlight(partition);
      if (inFlight < least && kafka.currentLag(partition).orElse(0) > 0) least = inFlight;
    }
    if (least == Integer.MAX_VALUE) return List.of();
    final var ahead = new ArrayList<TopicPartition>();
    for (final var partition : assignment) if (inFlight(partition) - least >= pollSize) ahead.add(partition);
    return ahead;
  }

  private int inFlight(final TopicPartition partition) {
    final var load = loads.get(partition);
    return load == null ? 0 : load.inFlight.get();
  }
}
