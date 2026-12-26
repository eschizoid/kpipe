package io.github.eschizoid.kpipe.consumer;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/// Counts the records in flight per partition and names the partitions the next poll should skip,
/// so that a limit on the records in flight is shared by every partition with records to read.
///
/// The Kafka client returns the records it fetched from one partition before it moves to the next.
/// A producer that partitions by key puts each key in one partition, so without this the limit can
/// fill up with the keys of a few partitions while the keys of the others wait.
///
/// Used by the consumer thread. Only [Load#run()] is called from other threads.
final class PartitionBalancer {

  private final int pollSize;
  private final Runnable onComplete;
  private final Map<TopicPartition, Load> loads = new HashMap<>();
  /// The load of the record counted last. A poll returns runs of records from one partition, so
  /// this saves most lookups.
  private Load last;

  /// @param pollSize   how many records one poll returns at most
  /// @param onComplete runs after each record has finished and is no longer counted
  PartitionBalancer(final int pollSize, final Runnable onComplete) {
    this.pollSize = pollSize;
    this.onComplete = onComplete;
  }

  /// Counts `record` as in flight until the returned callback runs. A record that is dropped
  /// instead of processed stays counted, so the consumer must stop polling after it drops one.
  ///
  /// @param record a record about to be dispatched
  /// @return the callback to run once when the record has finished
  Runnable started(final ConsumerRecord<?, ?> record) {
    if (last == null || !last.holds(record)) {
      last = loads.computeIfAbsent(new TopicPartition(record.topic(), record.partition()), Load::new);
    }
    last.inFlight.incrementAndGet();
    return last;
  }

  /// The assigned partitions that have at least one poll of records more in flight than the least
  /// loaded partition the client knows has records left. A partition that was read to its end does
  /// not count as the least loaded, because skipping the others would not bring in its records.
  ///
  /// @param kafka the consumer that polls; its lag must be readable without a request
  /// @return the partitions to skip, empty when none is that far ahead
  List<TopicPartition> ahead(final Consumer<?, ?> kafka) {
    if (
      loads
        .values()
        .stream()
        .noneMatch(load -> load.inFlight.get() >= pollSize)
    ) return List.of();
    final var assignment = kafka.assignment();
    if (loads.keySet().retainAll(assignment)) last = null;
    final var least = assignment
      .stream()
      .filter(partition -> kafka.currentLag(partition).orElse(0) > 0)
      .mapToInt(this::inFlight)
      .min();
    if (least.isEmpty()) return List.of();
    return assignment
      .stream()
      .filter(partition -> inFlight(partition) - least.getAsInt() >= pollSize)
      .toList();
  }

  private int inFlight(final TopicPartition partition) {
    final var load = loads.get(partition);
    return load == null ? 0 : load.inFlight.get();
  }

  /// The records of one partition that are in flight. It is itself the completion callback of each
  /// of them, so counting a record allocates nothing.
  private final class Load implements Runnable {

    private final TopicPartition partition;
    private final AtomicInteger inFlight = new AtomicInteger();

    private Load(final TopicPartition partition) {
      this.partition = partition;
    }

    private boolean holds(final ConsumerRecord<?, ?> record) {
      return partition.partition() == record.partition() && partition.topic().equals(record.topic());
    }

    @Override
    public void run() {
      inFlight.decrementAndGet();
      onComplete.run();
    }
  }
}
