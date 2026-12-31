package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/// How `KEY_ORDERED` mode shares the in-flight limit between partitions. Every record has its own
/// key and stays in process until the test releases it, so the partitions of the records in process
/// are the partitions the consumer read. [MockConsumer] returns one partition's records until none
/// are left before it moves to the next, as the real client does with the records it fetched.
class KeyOrderedPartitionShareTest {

  private static final String TOPIC = "orders";
  private static final int POLL_SIZE = 10;
  private static final int LIMIT = 100;
  private static final int PER_PARTITION = 200;
  private static final TopicPartition FIRST = new TopicPartition(TOPIC, 0);
  private static final TopicPartition SECOND = new TopicPartition(TOPIC, 1);
  private static final Duration AWAIT = Duration.ofSeconds(10);

  private final CountDownLatch release = new CountDownLatch(1);
  private final Map<Integer, AtomicInteger> started = new ConcurrentHashMap<>();
  private KPipeConsumer consumer;

  @AfterEach
  void close() {
    release.countDown();
    if (consumer != null) consumer.close();
  }

  @Test
  void thePollThatFillsTheLimitReadsThePartitionThatIsBehind() throws InterruptedException {
    consumer = consumer(kafka(PER_PARTITION, PER_PARTITION), "classic");
    consumer.start();
    awaitStarted(LIMIT);

    assertEquals(LIMIT - POLL_SIZE, started(0));
    assertEquals(POLL_SIZE, started(1));
  }

  @Test
  void onePartitionWithRecordsGetsTheWholeLimit() throws InterruptedException {
    consumer = consumer(kafka(PER_PARTITION, 0), "classic");
    consumer.start();
    awaitStarted(LIMIT);

    assertEquals(LIMIT, started(0));
  }

  /// A partition can have records the client has not fetched yet, and the others go on meanwhile.
  @Test
  void aPartitionWhoseRecordsHaveNotArrivedHoldsBackNoOther() throws InterruptedException {
    final var kafka = kafka(PER_PARTITION, 0);
    kafka.updateEndOffsets(Map.of(SECOND, (long) PER_PARTITION));
    consumer = consumer(kafka, "classic");
    consumer.start();
    awaitStarted(LIMIT);

    assertEquals(LIMIT, started(0));
  }

  @Test
  void everyRecordIsProcessedAndNoPartitionStaysPaused() throws InterruptedException {
    final var kafka = kafka(PER_PARTITION, PER_PARTITION);
    release.countDown();
    consumer = consumer(kafka, "classic");
    consumer.start();
    awaitStarted(2 * PER_PARTITION);

    TestAwaits.pollUntil(() -> kafka.paused().isEmpty(), AWAIT, "every partition is fetching again");
  }

  /// A rebalance runs inside a poll, so a partition that was paused for one poll can be gone after
  /// it. The client rejects a resume of a partition that is not assigned.
  @Test
  void aSkippedPartitionCanBeTakenAwayByTheRebalanceInsideThatPoll() throws InterruptedException {
    final var revoked = new AtomicBoolean();
    final var kafka = new OrderedMockConsumer() {
      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        if (paused().equals(Set.of(FIRST)) && revoked.compareAndSet(false, true)) assign(List.of(SECOND));
        return super.poll(timeout);
      }
    };
    kafka.fill(PER_PARTITION, PER_PARTITION);
    consumer = consumer(kafka, "classic");
    consumer.start();
    awaitStarted(LIMIT);

    assertTrue(revoked.get(), "the first partition was taken away while a poll skipped it");
    assertTrue(consumer.isRunning());
    assertEquals(POLL_SIZE, started(1));
  }

  /// The poll that skips a partition is not followed by one that fetches from it when a pause was
  /// requested in between.
  @Test
  void aPauseRequestedWhileAPartitionIsSkippedPausesEveryPartition() throws InterruptedException {
    final var kafka = new OrderedMockConsumer() {
      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        if (paused().equals(Set.of(FIRST))) consumer.pause();
        return super.poll(timeout);
      }
    };
    kafka.fill(PER_PARTITION, 0);
    kafka.updateEndOffsets(Map.of(SECOND, (long) PER_PARTITION));
    consumer = consumer(kafka, "classic");
    consumer.start();
    TestAwaits.pollUntil(() -> kafka.paused().equals(Set.of(FIRST, SECOND)), AWAIT, "both partitions are paused");

    assertEquals(LIMIT - POLL_SIZE, consumer.metrics().inFlight(), "nothing is fetched after the pause");
  }

  /// The poll that skips a partition does not wait. If a paused consumer skipped one too, its
  /// poll loop would never wait for as long as the pause lasts.
  @Test
  void aPausedConsumerWaitsInEveryPollAlthoughOnePartitionIsAhead() throws InterruptedException {
    final var waited = new AtomicInteger();
    final var returnedAtOnce = new AtomicInteger();
    final var kafka = new OrderedMockConsumer() {
      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        if (paused().equals(assignment())) (timeout.isZero() ? returnedAtOnce : waited).incrementAndGet();
        return super.poll(timeout);
      }
    };
    final var nearTheLimit = LIMIT - POLL_SIZE / 2;
    kafka.fill(nearTheLimit, 0);
    kafka.updateEndOffsets(Map.of(SECOND, (long) PER_PARTITION));
    consumer = consumer(kafka, "classic");
    consumer.start();
    awaitStarted(nearTheLimit);
    consumer.pause();
    TestAwaits.pollUntil(() -> waited.get() + returnedAtOnce.get() >= 10, AWAIT, "ten polls while paused");

    assertEquals(0, returnedAtOnce.get(), "polls that did not wait");
  }

  /// The properties are the only way to know which protocol a supplied consumer uses.
  @ParameterizedTest
  @NullSource
  @ValueSource(strings = "consumer")
  void unlessTheProtocolIsKnownToBeClassicNoPartitionIsSkipped(final String protocol) throws InterruptedException {
    consumer = consumer(kafka(PER_PARTITION, PER_PARTITION), protocol);
    consumer.start();
    awaitStarted(LIMIT);

    TestAwaits.pollUntil(() -> consumer.isPaused(), AWAIT, "the limit pauses the consumer");
    assertEquals(LIMIT, Math.max(started(0), started(1)), "one partition fills the limit");
  }

  private OrderedMockConsumer kafka(final int first, final int second) {
    final var kafka = new OrderedMockConsumer();
    kafka.fill(first, second);
    return kafka;
  }

  private KPipeConsumer consumer(final MockConsumer<byte[], byte[]> kafka, final String protocol) {
    final var properties = new Properties();
    properties.put("bootstrap.servers", "localhost:9092");
    properties.put("group.id", "test-group");
    if (protocol != null) properties.put("group.protocol", protocol);
    properties.put("max.poll.records", String.valueOf(POLL_SIZE));
    return KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          started.computeIfAbsent((int) value[0], _ -> new AtomicInteger()).incrementAndGet();
          try {
            release.await();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return value;
        })
      )
      .withProcessingMode(ProcessingMode.KEY_ORDERED)
      .withBackpressure(LIMIT, LIMIT - POLL_SIZE)
      .withPollTimeout(Duration.ofMillis(5))
      .withConsumer(() -> kafka)
      .build();
  }

  private void awaitStarted(final int count) throws InterruptedException {
    TestAwaits.pollUntil(() -> started(0) + started(1) >= count, AWAIT, count + " records are in process");
    assertEquals(count, started(0) + started(1));
  }

  private int started(final int partition) {
    final var count = started.get(partition);
    return count == null ? 0 : count.get();
  }

  /// Two assigned partitions whose records carry their partition number as the value.
  private static class OrderedMockConsumer extends MockConsumer<byte[], byte[]> {

    OrderedMockConsumer() {
      super("earliest");
      assign(List.of(FIRST, SECOND));
      updateBeginningOffsets(Map.of(FIRST, 0L, SECOND, 0L));
      setMaxPollRecords(POLL_SIZE);
    }

    final void fill(final int first, final int second) {
      fill(FIRST, first);
      fill(SECOND, second);
    }

    private void fill(final TopicPartition partition, final int count) {
      IntStream.range(0, count).forEach(offset ->
        addRecord(
          new ConsumerRecord<>(
            TOPIC,
            partition.partition(),
            offset,
            (partition.partition() + "-" + offset).getBytes(UTF_8),
            new byte[] { (byte) partition.partition() }
          )
        )
      );
      updateEndOffsets(Map.of(partition, (long) count));
    }

    /// The real client forgets the pause of a partition it loses, and [MockConsumer] does not.
    @Override
    public synchronized Set<TopicPartition> paused() {
      return super.paused().stream().filter(assignment()::contains).collect(Collectors.toSet());
    }

    @Override
    public synchronized void subscribe(final Collection<String> topics) {}

    @Override
    public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener listener) {}
  }
}
