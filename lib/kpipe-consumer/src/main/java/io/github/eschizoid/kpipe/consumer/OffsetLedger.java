package io.github.eschizoid.kpipe.consumer;

import java.util.Collection;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/// The offsets [KafkaOffsetManager] tracks, one [PartitionOffsets] per partition.
///
/// The ledger owns everything keyed by partition. It knows nothing about the consumer lifecycle
/// (start, stop, close), the commit I/O (the [CommitExecutor]) or rebalances. Those stay in
/// [KafkaOffsetManager], which passes its [OffsetState] into [#partitionState]. The ledger's only
/// role in a commit is being read: [#committableOffsets] is the executor's offsets supplier.
///
/// **Concurrency.** Any thread may mark and read. Taking a [PartitionOffsets] out of the map drops
/// the whole state of its partition at once. A thread that found the object just before can still
/// use it, which has the same effect as using it before the removal. An offset tracked during a
/// removal can be dropped with the rest, so one thread does both: the consumer thread tracks, and
/// Kafka calls the rebalance listener on it.
final class OffsetLedger {

  /// By topic, then by partition number, which is how a record names its partition, so that finding
  /// a record's partition does not create a [TopicPartition]. A topic's inner map stays when its
  /// last partition goes, since a [#track] may be about to add to it.
  private final Map<String, Map<Integer, PartitionOffsets>> partitions = new ConcurrentHashMap<>();

  /// Tracks an offset that is about to be processed.
  ///
  /// @param topic     the record's topic
  /// @param partition the record's partition
  /// @param offset    the record's offset
  void track(final String topic, final int partition, final long offset) {
    findOrCreate(topic, partition).track(offset);
  }

  /// Marks an offset as finished. Only an offset that is still pending counts. A record can finish
  /// after its partition was revoked and its state dropped; marking it then must not bring the
  /// partition back, or the next commit would write an offset for a partition another member now
  /// owns, past records this member never finished.
  ///
  /// @param topic     the record's topic
  /// @param partition the record's partition
  /// @param offset    the record's offset
  void markProcessed(final String topic, final int partition, final long offset) {
    final var offsets = find(topic, partition);
    if (offsets != null) offsets.markProcessed(offset);
  }

  /// The offset to commit for one partition; see [PartitionOffsets.Reading#frontier].
  ///
  /// @param partition the partition to compute the frontier for
  /// @return the offset that would next be committed, or empty if nothing is tracked
  OptionalLong frontier(final TopicPartition partition) {
    return read(partition).frontier();
  }

  /// Frontiers for every tracked partition, ready to hand to `commitSync`. Computed at call time
  /// from the current state.
  ///
  /// @return partition → next-offset-to-commit for every partition with a frontier
  Map<TopicPartition, OffsetAndMetadata> committableOffsets() {
    return tracked()
      .flatMap(offsets -> {
        final var frontier = offsets.read().frontier();
        return frontier.isPresent()
          ? Stream.of(Map.entry(offsets.partition(), new OffsetAndMetadata(frontier.getAsLong())))
          : Stream.empty();
      })
      .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  /// Drops all tracked state for the given partitions. Used on revoke, after the caller has read
  /// the frontiers it wants to commit, and on assignment, to clear what an earlier ownership left.
  ///
  /// @param toRemove the partitions to forget
  void removePartitions(final Collection<TopicPartition> toRemove) {
    toRemove.forEach(partition -> {
      final var byNumber = partitions.get(partition.topic());
      if (byNumber != null) byNumber.remove(partition.partition());
    });
  }

  /// A typed snapshot of one partition's offset-tracking state, all of it from one moment.
  ///
  /// @param partition     the partition to snapshot
  /// @param lifecycleState the offset manager's lifecycle state
  /// @return the partition's offset-tracking state
  PartitionState partitionState(final TopicPartition partition, final OffsetState lifecycleState) {
    final var reading = read(partition);
    return new PartitionState(
      reading.frontier().orElse(-1L),
      reading.highestProcessed().orElse(-1L),
      lifecycleState,
      reading.pendingCount(),
      reading.lowestPending(),
      reading.highestPending()
    );
  }

  /// Drops all tracked state. Called from [KafkaOffsetManager#close].
  void clear() {
    removePartitions(tracked().map(PartitionOffsets::partition).toList());
  }

  private Stream<PartitionOffsets> tracked() {
    return partitions
      .values()
      .stream()
      .flatMap(byNumber -> byNumber.values().stream());
  }

  private PartitionOffsets.Reading read(final TopicPartition partition) {
    final var offsets = find(partition.topic(), partition.partition());
    return offsets == null ? PartitionOffsets.Reading.EMPTY : offsets.read();
  }

  private PartitionOffsets find(final String topic, final int partition) {
    final var byNumber = partitions.get(topic);
    return byNumber == null ? null : byNumber.get(partition);
  }

  private PartitionOffsets findOrCreate(final String topic, final int partition) {
    final var found = find(topic, partition);
    return found != null
      ? found
      : partitions
          .computeIfAbsent(topic, _ -> new ConcurrentHashMap<>())
          .computeIfAbsent(partition, number -> new PartitionOffsets(new TopicPartition(topic, number)));
  }
}
