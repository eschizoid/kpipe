package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchSink;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/// Consumers built from one builder share its settings and the objects passed to it. What the
/// builder creates belongs to one consumer.
class OneBuilderManyConsumersTest {

  private static final String TOPIC = "orders";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
  private static final Duration WAIT = Duration.ofSeconds(20);

  /// The first consumer's thread is held in a poll while it closes, so it cannot take the close
  /// request out of a queue the two might share before the second consumer sees it.
  @Test
  void closingOneConsumerLeavesTheOtherRunning() throws InterruptedException {
    final var kafkas = new ArrayList<CountingConsumer>();
    final var builder = builder(kafkas)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withThreadTerminationTimeout(Duration.ofMillis(200));

    try (final var first = builder.build(); final var second = builder.build()) {
      kafkas.get(0).held = true;
      first.start();
      second.start();
      pollsAgain(kafkas.get(1));
      TestAwaits.pollUntil(() -> kafkas.get(0).polls.get() == 1, WAIT, "the first consumer is held in its poll");
      first.close();

      pollsAgain(kafkas.get(1));
      assertTrue(second.health().running());
      assertFalse(kafkas.get(1).closed());
    }
  }

  @Test
  void aCommitRunsOnTheKafkaConsumerItWasRequestedFor() throws Exception {
    final var kafkas = new ArrayList<CountingConsumer>();
    final var executors = new ArrayList<CommitExecutor>();
    final var builder = builder(kafkas).withTopic(TOPIC).withPipeline(TestPipelines.identity());
    builder.withOffsetManagerProvider(kafka -> {
      final var executor = builder.getCommitExecutor();
      executors.add(executor);
      return KafkaOffsetManager.builder(kafka).withCommitExecutor(executor).build();
    });

    try (final var first = builder.build(); final var second = builder.build()) {
      second.start();
      final var committed = executors.getFirst().commit(() -> Map.of(PARTITION, new OffsetAndMetadata(7)));
      pollsAgain(kafkas.get(1));
      assertFalse(committed.isDone(), "the first consumer has not started, so nothing can commit for it");

      first.start();
      assertTrue(committed.get(WAIT.toSeconds(), TimeUnit.SECONDS));
      assertEquals(7L, kafkas.get(0).committed(Set.of(PARTITION)).get(PARTITION).offset());
      assertTrue(kafkas.get(1).committed(Set.of(PARTITION)).isEmpty());
    }
  }

  @Test
  void anExecutorTakenBeforeAFailedBuildServesTheNextConsumer() throws Exception {
    final var kafkas = new ArrayList<CountingConsumer>();
    final var builder = builder(kafkas).withTopic(TOPIC).withPipeline(TestPipelines.identity());
    final var executor = builder.getCommitExecutor();
    builder.withOffsetManagerProvider(_ -> {
      throw new IllegalStateException("the store is down");
    });
    assertThrows(IllegalStateException.class, builder::build);

    builder.withOffsetManagerProvider(kafka -> KafkaOffsetManager.builder(kafka).withCommitExecutor(executor).build());
    try (final var consumer = builder.build()) {
      consumer.start();
      final var committed = executor.commit(() -> Map.of(PARTITION, new OffsetAndMetadata(7)));

      assertTrue(committed.get(WAIT.toSeconds(), TimeUnit.SECONDS));
      assertEquals(7L, kafkas.getLast().committed(Set.of(PARTITION)).get(PARTITION).offset());
    }
  }

  @Test
  void aBuilderWithAPipelinePerTopicBuildsAgain() {
    final var builder = builder(new ArrayList<>()).withPipelines(Map.of(TOPIC, TestPipelines.identity()));

    try (final var _ = builder.build(); final var second = builder.build()) {
      assertFalse(second.health().running());
    }
  }

  @Test
  void aBuilderWithARegularAndABatchRouteBuildsAgain() {
    final var builder = builder(new ArrayList<>())
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withBatchPipeline("audit", TestPipelines.identity(), BatchSink.ofVoid(_ -> {}), BatchPolicy.ofSize(3));

    try (final var _ = builder.build(); final var second = builder.build()) {
      assertFalse(second.health().running());
    }
  }

  /// Waits until a poll has started and ended since the call, so every command queued before the
  /// call has been seen by the consumer that polls `kafka`.
  private static void pollsAgain(final CountingConsumer kafka) throws InterruptedException {
    final var before = kafka.polls.get();
    TestAwaits.pollUntil(() -> kafka.polls.get() >= before + 3, WAIT, "the consumer keeps polling");
  }

  private static KPipeConsumerBuilder builder(final List<CountingConsumer> kafkas) {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "one-builder");
    return KPipeConsumer.builder()
      .withProperties(props)
      .withPollTimeout(Duration.ofMillis(5))
      .withConsumer(() -> {
        final var kafka = new CountingConsumer();
        kafkas.add(kafka);
        return kafka;
      });
  }

  /// Counts its polls. Assigned by hand, so it needs no rebalance.
  private static final class CountingConsumer extends MockConsumer<byte[], byte[]> {

    final AtomicInteger polls = new AtomicInteger();
    /// While set, a poll blocks until its thread is interrupted.
    volatile boolean held;

    CountingConsumer() {
      super("earliest");
      assign(List.of(PARTITION));
      updateBeginningOffsets(Map.of(PARTITION, 0L));
    }

    @Override
    public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener listener) {}

    /// Not synchronized, so a held poll does not keep the consumer that closes from calling
    /// `wakeup()`, which a real client accepts at any time.
    @Override
    public ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
      polls.incrementAndGet();
      if (held) {
        while (!Thread.currentThread().isInterrupted()) LockSupport.park();
        held = false;
      }
      return super.poll(timeout);
    }
  }
}
