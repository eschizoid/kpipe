package io.github.eschizoid.kpipe.consumer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/// A [MockConsumer] over fixed partitions that keeps its records, so a `seek` back returns them
/// again as a broker would; `MockConsumer` itself drops a record once it was polled. An empty poll
/// takes its whole timeout, as a real one does.
final class RewindableMockConsumer extends MockConsumer<byte[], byte[]> {

  private final Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> log;
  private final int maxPollRecords;
  private final AtomicInteger seeks = new AtomicInteger();
  private RuntimeException seekFailure;

  /// @param records        the records of every partition, in offset order from offset 0
  /// @param maxPollRecords the most records one poll returns for a partition
  RewindableMockConsumer(final List<ConsumerRecord<byte[], byte[]>> records, final int maxPollRecords) {
    super("earliest");
    this.log = records
      .stream()
      .collect(Collectors.groupingBy(RewindableMockConsumer::partition, Collectors.toCollection(ArrayList::new)));
    this.maxPollRecords = maxPollRecords;
    assign(log.keySet());
    updateBeginningOffsets(log.keySet().stream().collect(Collectors.toMap(p -> p, _ -> 0L)));
    updateEndOffsets(
      log.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> (long) e.getValue().size()))
    );
  }

  /// Adds a record to the end of its partition, which must be one the consumer started with.
  synchronized void publish(final ConsumerRecord<byte[], byte[]> record) {
    log.get(partition(record)).add(record);
  }

  /// How often the consumer moved a partition's position.
  int seeks() {
    return seeks.get();
  }

  synchronized void failSeeks(final RuntimeException failure) {
    seekFailure = failure;
  }

  /// Rejects a partition that is not assigned, as the real clients do.
  @Override
  public synchronized void seek(final TopicPartition partition, final OffsetAndMetadata offset) {
    if (seekFailure != null) throw seekFailure;
    if (!assignment().contains(partition)) throw new IllegalStateException("No current assignment for " + partition);
    seeks.incrementAndGet();
    super.seek(partition, offset);
  }

  private static TopicPartition partition(final ConsumerRecord<?, ?> record) {
    return new TopicPartition(record.topic(), record.partition());
  }

  @Override
  public synchronized void subscribe(final Collection<String> topics) {}

  @Override
  public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener listener) {}

  @Override
  public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
    log.forEach((partition, records) -> {
      if (paused().contains(partition)) return;
      records.stream().skip(position(partition)).limit(maxPollRecords).forEach(this::addRecord);
    });
    final var polled = super.poll(timeout);
    if (polled.isEmpty() && timeout.toMillis() > 0) {
      try {
        wait(timeout.toMillis());
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    return polled;
  }
}
