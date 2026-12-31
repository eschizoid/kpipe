package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/// On the consumer group protocol the Kafka client drops its assignment on its own thread when it
/// loses its membership, so a partition can be gone between reading the assignment and pausing or
/// resuming it. The client then throws `IllegalStateException`, which the mock does as well.
class PauseWhileLosingPartitionsTest {

  private static final String TOPIC = "orders";
  private static final TopicPartition KEPT = new TopicPartition(TOPIC, 0);
  private static final TopicPartition LOST = new TopicPartition(TOPIC, 1);
  private static final Duration WAIT = Duration.ofSeconds(5);

  @Test
  void aPartitionLostDuringAPauseLeavesTheOthersPausedAndTheConsumerRunning() throws Exception {
    final var kafka = new LosingConsumer();
    try (final var consumer = started(kafka)) {
      kafka.loseOnPause.set(true);
      consumer.pause();
      TestAwaits.pollUntil(() -> kafka.paused().equals(Set.of(KEPT)), WAIT, "the partition that is left is paused");
      consumer.resume();
      assertStillConsumes(kafka, consumer);
    }
  }

  @Test
  void aPartitionLostDuringAResumeLeavesTheOthersFetchingAndTheConsumerRunning() throws Exception {
    final var kafka = new LosingConsumer();
    try (final var consumer = started(kafka)) {
      consumer.pause();
      TestAwaits.pollUntil(() -> kafka.paused().equals(Set.of(KEPT, LOST)), WAIT, "both partitions are paused");
      kafka.loseOnResume.set(true);
      consumer.resume();
      // The mock drops the records it holds when the assignment changes.
      TestAwaits.pollUntil(() -> kafka.assignment().equals(Set.of(KEPT)), WAIT, "the partition is lost");
      assertStillConsumes(kafka, consumer);
    }
  }

  @Test
  void aPartitionLostWhileItIsAssignedToAPausedConsumerIsLeftAlone() {
    final var kafka = new LosingConsumer();
    kafka.subscribe(List.of(TOPIC));
    kafka.rebalance(List.of(KEPT, LOST));
    kafka.loseOnPause.set(true);

    KPipeConsumer.pausingOnAssign(null, () -> true, kafka).onPartitionsAssigned(List.of(LOST, KEPT));

    assertEquals(Set.of(KEPT), kafka.paused());
  }

  @Test
  void anotherIllegalStateIsNotHidden() {
    final var kafka = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void pause(final Collection<TopicPartition> partitions) {
        throw new IllegalStateException("This consumer has already been closed.");
      }
    };
    kafka.assign(List.of(KEPT));
    final var listener = KPipeConsumer.pausingOnAssign(null, () -> true, kafka);

    assertThrows(IllegalStateException.class, () -> listener.onPartitionsAssigned(List.of(KEPT)));
  }

  private static void assertStillConsumes(final LosingConsumer kafka, final KPipeConsumer consumer)
    throws InterruptedException {
    kafka.schedulePollTask(() ->
      kafka.addRecord(new ConsumerRecord<>(TOPIC, KEPT.partition(), 0, null, new byte[] { 1 }))
    );
    TestAwaits.pollUntil(() -> consumer.metrics().records().processed() == 1, WAIT, "a record of the partition kept");
    assertEquals(Set.of(KEPT), kafka.assignment());
    assertTrue(consumer.health().running());
  }

  private static KPipeConsumer started(final LosingConsumer kafka) throws InterruptedException {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "rebalance");
    props.put("group.protocol", "consumer");
    final var consumer = KPipeConsumer.builder()
      .withProperties(props)
      .withTopic(TOPIC)
      .withConsumer(() -> kafka)
      .withPollTimeout(Duration.ofMillis(10))
      .withPipeline(TestPipelines.sideEffect(value -> value))
      .build();
    consumer.start();
    TestAwaits.pollUntil(() -> !kafka.subscription().isEmpty(), WAIT, "the subscription");
    kafka.schedulePollTask(() -> {
      kafka.rebalance(List.of(KEPT, LOST));
      kafka.updateBeginningOffsets(Map.of(KEPT, 0L, LOST, 0L));
    });
    TestAwaits.pollUntil(() -> kafka.assignment().size() == 2, WAIT, "the assignment");
    return consumer;
  }

  /// Loses a partition after the caller has read the assignment, once per flag.
  private static final class LosingConsumer extends MockConsumer<byte[], byte[]> {

    final AtomicBoolean loseOnPause = new AtomicBoolean();
    final AtomicBoolean loseOnResume = new AtomicBoolean();

    LosingConsumer() {
      super("earliest");
    }

    /// The mock still reports a paused partition after losing it, which the real client does not.
    @Override
    public synchronized Set<TopicPartition> paused() {
      return super.paused().stream().filter(assignment()::contains).collect(Collectors.toSet());
    }

    @Override
    public synchronized void pause(final Collection<TopicPartition> partitions) {
      if (loseOnPause.compareAndSet(true, false)) rebalance(List.of(KEPT));
      super.pause(partitions);
    }

    @Override
    public synchronized void resume(final Collection<TopicPartition> partitions) {
      if (loseOnResume.compareAndSet(true, false)) rebalance(List.of(KEPT));
      super.resume(partitions);
    }
  }
}
