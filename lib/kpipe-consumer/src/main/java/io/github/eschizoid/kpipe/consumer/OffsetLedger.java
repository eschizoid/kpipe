package io.github.eschizoid.kpipe.consumer;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/// Per-partition offset bookkeeping behind [KafkaOffsetManager]: the pending-offset windows, the
/// highest-processed marks, the interned [TopicPartition] cache, and the single **commit-frontier
/// rule** they all feed.
///
/// The frontier rule is the honest core of at-least-once-with-parallelism: commit the lowest
/// still-pending offset if any (you must not advance past an in-flight record), otherwise
/// highest-processed + 1 (Kafka's next-offset semantics), otherwise nothing. It lived inline in
/// three places (commit prep, per-partition reporting, rebalance revoke) before this type pulled it
/// into one function ([Reading#frontier]).
///
/// **Ownership boundary.** The ledger owns everything keyed by partition. It knows nothing about
/// the consumer lifecycle (start/stop/close), the commit I/O (the [CommitExecutor] seam), or
/// rebalance orchestration — those stay on [KafkaOffsetManager], which passes its [OffsetState]
/// into [#partitionState]. The ledger's only role in a commit is being read: [#committableOffsets]
/// is the executor's offsets supplier.
///
/// **Concurrency.** The pending window and the highest-processed mark of a partition are one state.
/// Both are read and changed only under the partition's bucket lock in [#pendingOffsets], inside a
/// `compute` or `computeIfPresent`. Read one after the other without it, they can give a frontier
/// past a record that is still being processed: the window is read empty, two records are tracked,
/// the later one finishes, and its mark is read. An [OffsetStore] commit reads them on a thread of
/// its own, so nothing else keeps that from happening.
final class OffsetLedger {

  /// Per-partition pending offsets: a sorted primitive-`long` window ([PendingOffsetSet]) rather
  /// than a `ConcurrentSkipListSet<Long>`. The skiplist cost a `Long` box plus node/marker churn on
  /// every track/mark; the primitive structure allocates nothing in steady state.
  private final Map<TopicPartition, PendingOffsetSet> pendingOffsets = new ConcurrentHashMap<>();
  private final Map<TopicPartition, Long> highestProcessedOffsets = new ConcurrentHashMap<>();

  /// Per-partition [TopicPartition] cache keyed by topic name (outer map) then partition number
  /// (inner map). Each [org.apache.kafka.clients.consumer.ConsumerRecord] carries `topic()` (a
  /// `String`) + `partition()` (an `int`); constructing a fresh `TopicPartition` per call on every
  /// record allocates twice per record on the hot path (track from the consumer thread, mark from
  /// the worker), which at 100k rec/s is ~200k disposable instances/sec. The cache returns a stable
  /// interned instance instead; entries are evicted in [#removePartitions] on rebalance.
  private final Map<String, Map<Integer, TopicPartition>> topicPartitionCache = new ConcurrentHashMap<>();

  /// Tracks an offset that is about to be processed.
  ///
  /// The `add` must happen INSIDE the bucket-locked `compute`, not as a trailing `.add()` on the
  /// value `computeIfAbsent` returns. Otherwise the add races [#markProcessed]'s remove-if-empty:
  /// that path can empty the set and atomically drop the key, leaving a trailing `.add()` to land
  /// on an orphaned set no longer in the map — silently losing a pending offset and letting the
  /// commit point advance past an in-flight record. `compute()` holds the bucket lock across the
  /// add.
  ///
  /// @param topic     the record's topic
  /// @param partition the record's partition
  /// @param offset    the record's offset
  void track(final String topic, final int partition, final long offset) {
    final var tp = cachedTopicPartition(topic, partition);
    pendingOffsets.compute(tp, (_, set) -> {
      final var pending = set == null ? new PendingOffsetSet() : set;
      pending.add(offset);
      return pending;
    });
  }

  /// Marks an offset as successfully processed: drops it from the pending window (removing the key
  /// when the window empties) and bumps the partition's highest-processed mark.
  ///
  /// Only an offset that is still pending counts. A record can finish after its partition was
  /// revoked and its state dropped; marking it then must not recreate the partition, or the next
  /// commit would write an offset for a partition another member now owns, past records this member
  /// never finished. The highest-processed mark is written only while the window exists, and
  /// [#removePartitions] drops both at once, so a mark that races the removal either lands first
  /// and is dropped with it, or finds no window.
  ///
  /// @param topic     the record's topic
  /// @param partition the record's partition
  /// @param offset    the record's offset
  void markProcessed(final String topic, final int partition, final long offset) {
    final var tp = cachedTopicPartition(topic, partition);
    pendingOffsets.computeIfPresent(tp, (_, set) -> {
      if (set.remove(offset)) highestProcessedOffsets.merge(tp, offset, Math::max);
      return set.isEmpty() ? null : set;
    });
  }

  /// The commit-frontier rule for one partition. Lowest still-pending offset if any (can't commit
  /// past an in-flight record); else highest-processed + 1 (Kafka's next-offset semantics); else
  /// empty (nothing tracked for this partition).
  ///
  /// @param partition the partition to compute the frontier for
  /// @return the offset that would next be committed, or empty if nothing is tracked
  OptionalLong frontier(final TopicPartition partition) {
    return read(partition).frontier();
  }

  /// One partition's pending window and highest-processed mark at one moment.
  ///
  /// @param lowestPending    the lowest offset still being processed, or `null` if none is
  /// @param highestPending   the highest offset still being processed, or `null` if none is
  /// @param pendingCount     how many offsets are still being processed
  /// @param highestProcessed the highest processed offset, or `null` if none was processed
  private record Reading(Long lowestPending, Long highestPending, int pendingCount, Long highestProcessed) {
    /// The commit-frontier rule; see [OffsetLedger#frontier].
    OptionalLong frontier() {
      if (lowestPending != null) return OptionalLong.of(lowestPending);
      return highestProcessed != null ? OptionalLong.of(highestProcessed + 1) : OptionalLong.empty();
    }
  }

  private Reading read(final TopicPartition partition) {
    final var reading = new AtomicReference<Reading>();
    pendingOffsets.compute(partition, (_, pending) -> {
      final var highestProcessed = highestProcessedOffsets.get(partition);
      reading.setPlain(
        pending == null
          ? new Reading(null, null, 0, highestProcessed)
          : new Reading(pending.firstOrNull(), pending.lastOrNull(), pending.size(), highestProcessed)
      );
      return pending;
    });
    return reading.getPlain();
  }

  /// Frontiers for every tracked partition, ready to hand to `commitSync`. Computed at call time
  /// (not maintained continuously) from the current pending/processed state.
  ///
  /// @return partition → next-offset-to-commit for every partition with a frontier
  Map<TopicPartition, OffsetAndMetadata> committableOffsets() {
    return trackedPartitions()
      .stream()
      .flatMap(partition -> {
        final var frontier = frontier(partition);
        return frontier.isPresent()
          ? Stream.of(Map.entry(partition, new OffsetAndMetadata(frontier.getAsLong())))
          : Stream.empty();
      })
      .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  /// Drops all tracked state for the given partitions — pending window, highest-processed mark, and
  /// interned [TopicPartition] cache entry. Used on rebalance revoke (after the caller has read the
  /// frontiers it wants to commit) and assign (to clear any stale state from a prior ownership).
  /// Evicting a cache entry that isn't present is a no-op.
  ///
  /// @param partitions the partitions to forget
  void removePartitions(final Collection<TopicPartition> partitions) {
    partitions.forEach(partition -> {
      // markProcessed writes the highest-processed mark only while the pending window exists,
      // so
      // no mark can land after this.
      pendingOffsets.compute(partition, (_, _) -> {
        highestProcessedOffsets.remove(partition);
        return null;
      });
      evictCachedTopicPartition(partition);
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
      reading.highestProcessed() != null ? reading.highestProcessed() : -1L,
      lifecycleState,
      reading.pendingCount(),
      optional(reading.lowestPending()),
      optional(reading.highestPending())
    );
  }

  private static OptionalLong optional(final Long offset) {
    return offset != null ? OptionalLong.of(offset) : OptionalLong.empty();
  }

  /// Drops all tracked state. Called from [KafkaOffsetManager#close].
  void clear() {
    removePartitions(trackedPartitions());
    topicPartitionCache.clear();
  }

  /// Distinct partitions with either pending or processed state.
  private Set<TopicPartition> trackedPartitions() {
    final var all = new HashSet<TopicPartition>();
    all.addAll(pendingOffsets.keySet());
    all.addAll(highestProcessedOffsets.keySet());
    return all;
  }

  /// Returns a cached [TopicPartition] for the given `(topic, partition)` pair, allocating one on
  /// first observation and reusing it thereafter. `computeIfAbsent` on the outer map atomicizes the
  /// inner-map creation; the inner-map lambda closes over `topic` from the local so the
  /// `TopicPartition(topic, partition)` constructor sees the exact `String` the caller passed.
  ///
  /// Package-private (not `private`) so same-package tests can assert the interning/eviction
  /// contract by identity (`assertSame` / `assertNotSame`) without reaching in by reflection.
  TopicPartition cachedTopicPartition(final String topic, final int partition) {
    return topicPartitionCache
      .computeIfAbsent(topic, _ -> new ConcurrentHashMap<>())
      .computeIfAbsent(partition, p -> new TopicPartition(topic, p));
  }

  /// Evicts the cached [TopicPartition] for a revoked partition. `computeIfPresent` bucket-locks
  /// the inner-map removal and the outer-map cleanup together, so a concurrent
  /// [#cachedTopicPartition] for a different partition under the same topic can't see a transient
  /// empty inner map and double-allocate. Drops the outer entry when the last partition for a topic
  /// leaves.
  private void evictCachedTopicPartition(final TopicPartition partition) {
    topicPartitionCache.computeIfPresent(partition.topic(), (_, inner) -> {
      inner.remove(partition.partition());
      return inner.isEmpty() ? null : inner;
    });
  }
}
