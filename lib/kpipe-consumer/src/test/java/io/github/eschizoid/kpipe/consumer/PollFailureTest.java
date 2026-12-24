package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnreleasedInstanceIdException;
import org.junit.jupiter.api.Test;

/// A consumer whose Kafka polls throw retries at a bounded rate, says so in its health and
/// metrics, carries on when the cause is fixed, and stops when the client cannot recover.
class PollFailureTest {

  private static final String TOPIC = "denied";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
  private static final Duration AWAIT = Duration.ofSeconds(10);

  private final AtomicLong clock = new AtomicLong();
  private final FailingConsumer kafka = new FailingConsumer();

  /// A MockConsumer whose polls throw what the test sets.
  private static final class FailingConsumer extends MockConsumer<byte[], byte[]> {

    final AtomicLong polls = new AtomicLong();
    final AtomicLong subscriptions = new AtomicLong();
    final AtomicReference<KafkaException> failure = new AtomicReference<>();
    /// Throw the failure once and then return empty polls, as the classic protocol does for a
    /// denied topic.
    final AtomicBoolean throwOnce = new AtomicBoolean();
    final AtomicBoolean topicDenied = new AtomicBoolean();
    /// Hand the old, empty assignment back until a rebalance is enforced, as the broker does for a
    /// static member on the classic protocol.
    final AtomicBoolean staticMember = new AtomicBoolean();
    final AtomicLong secondsSinceHeartbeat = new AtomicLong();
    /// Deny the topic once more on the poll that follows the second subscription.
    final AtomicBoolean denyAgain = new AtomicBoolean();

    FailingConsumer() {
      super("earliest");
    }

    @Override
    public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener listener) {
      if (subscriptions.incrementAndGet() == 2 && denyAgain.get()) {
        failure.set(new TopicAuthorizationException(Set.of(TOPIC)));
      }
      super.subscribe(topics, listener);
      if (!topicDenied.get() && !staticMember.get()) assign();
    }

    @Override
    public synchronized void enforceRebalance(final String reason) {
      if (!topicDenied.get()) assign();
    }

    private void assign() {
      rebalance(List.of(PARTITION));
      updateBeginningOffsets(Map.of(PARTITION, 0L));
      addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    }

    @Override
    public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
      polls.incrementAndGet();
      if (Thread.currentThread().isInterrupted()) throw new InterruptException(new InterruptedException());
      final var thrown = throwOnce.get() ? failure.getAndSet(null) : failure.get();
      if (thrown != null) throw thrown;
      if (topicDenied.get()) return ConsumerRecords.empty();
      return super.poll(timeout);
    }

    @Override
    public synchronized Map<MetricName, ? extends Metric> metrics() {
      final var name = new MetricName("last-heartbeat-seconds-ago", "consumer-coordinator-metrics", "", Map.of());
      return Map.of(name, heartbeat(name));
    }

    private Metric heartbeat(final MetricName name) {
      return new Metric() {
        @Override
        public MetricName metricName() {
          return name;
        }

        @Override
        public Object metricValue() {
          return (double) secondsSinceHeartbeat.get();
        }
      };
    }

    @Override
    public synchronized List<PartitionInfo> partitionsFor(final String topic, final Duration timeout) {
      if (topicDenied.get()) throw new TopicAuthorizationException(Set.of(topic));
      return List.of();
    }
  }

  /// A static member on the classic protocol gets its old assignment back when it subscribes anew.
  @Test
  void aStaticMemberGetsAnAllowedTopicThroughARebalance() throws InterruptedException {
    kafka.failure.set(new TopicAuthorizationException(Set.of(TOPIC)));
    kafka.throwOnce.set(true);
    kafka.topicDenied.set(true);
    kafka.staticMember.set(true);
    try (final var consumer = consumer("classic", ProcessingMode.PARALLEL)) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() == 1L, AWAIT, "the one failed poll");
      kafka.topicDenied.set(false);

      TestAwaits.pollUntil(
        () -> {
          pass(PollFailures.QUIET_PERIOD);
          return consumer.metrics().records().processed() == 1L && consumer.health().healthy();
        },
        AWAIT,
        "the topic consumed and the consumer healthy"
      );
    }
  }

  /// The client can drop the error that ended it when another one came first, so its polls go
  /// quiet. The missing heartbeat keeps the consumer unhealthy, but does not stop it, because a
  /// live member can miss heartbeats too.
  @Test
  void aQuietClientIsHealthyOnlyOnceItSendsAHeartbeat() throws InterruptedException {
    kafka.failure.set(new TopicAuthorizationException(Set.of(TOPIC)));
    kafka.throwOnce.set(true);
    try (final var consumer = consumer("consumer", ProcessingMode.PARALLEL)) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() == 1L, AWAIT, "the one failed poll");

      // The last heartbeat stays as old as the failure, however long the polls have been quiet.
      final var failedAt = clock.get();
      for (int i = 0; i < 5; i++) {
        kafka.secondsSinceHeartbeat.set(
          Duration.ofNanos(clock.get() - failedAt).plus(PollFailures.QUIET_PERIOD).toSeconds()
        );
        pass(PollFailures.QUIET_PERIOD);
        final var polls = kafka.polls.get();
        TestAwaits.pollUntil(() -> kafka.polls.get() > polls + 2, AWAIT, "the poll loop checked");
      }
      assertTrue(consumer.health().pollsFailing(), "no proof that the member is alive");
      assertTrue(consumer.isRunning());

      kafka.secondsSinceHeartbeat.set(3);
      pass(PollFailures.QUIET_PERIOD);
      TestAwaits.pollUntil(() -> consumer.health().healthy(), AWAIT, "healthy once the member sent a heartbeat");
    }
  }

  /// An ACL that is denied again while the consumer gets its topic back starts the steps over.
  @Test
  void aTopicDeniedAgainDuringRecoveryIsSubscribedAnew() throws InterruptedException {
    kafka.failure.set(new TopicAuthorizationException(Set.of(TOPIC)));
    kafka.throwOnce.set(true);
    kafka.topicDenied.set(true);
    kafka.staticMember.set(true);
    kafka.denyAgain.set(true);
    try (final var consumer = consumer("classic", ProcessingMode.PARALLEL)) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() == 1L, AWAIT, "the first denial");
      kafka.topicDenied.set(false);

      TestAwaits.pollUntil(
        () -> {
          pass(PollFailures.QUIET_PERIOD);
          return consumer.metrics().pollFailures() == 2L && consumer.health().healthy();
        },
        AWAIT,
        "denied again and then healthy"
      );
      assertEquals(3L, kafka.subscriptions.get(), "each denial leads to a new subscription");
      TestAwaits.pollUntil(() -> consumer.metrics().records().processed() == 1L, AWAIT, "the record processed");
    }
  }

  @Test
  void failedPollsAreRetriedAtABoundedRateUntilTheySucceed() throws InterruptedException {
    kafka.failure.set(new GroupAuthorizationException("denied"));
    try (final var consumer = consumer("classic", ProcessingMode.PARALLEL)) {
      consumer.start();
      Thread.sleep(1_000);

      // The delays before the first five polls add up to 1.5 seconds.
      assertTrue(kafka.polls.get() <= 5, () -> kafka.polls.get() + " polls in about a second");
      assertTrue(consumer.health().healthy(), "a short run of failures leaves the consumer healthy");

      pass(PollFailures.UNHEALTHY_AFTER);
      TestAwaits.pollUntil(() -> consumer.health().pollsFailing(), AWAIT, "the run lasts too long");
      assertFalse(consumer.health().healthy());
      assertTrue(consumer.isRunning(), "it keeps trying");

      kafka.failure.set(null);
      TestAwaits.pollUntil(() -> consumer.metrics().records().processed() == 1L, AWAIT, "the record processed");
      pass(PollFailures.QUIET_PERIOD);
      TestAwaits.pollUntil(() -> consumer.health().healthy(), AWAIT, "healthy again");
      assertEquals(1L, kafka.subscriptions.get(), "no topic was denied, so the subscription stays");
    }
  }

  /// The classic protocol throws once for a denied topic, then joins the group without it, and
  /// every later poll is empty. The consumer asks for the topic itself, so it stays unhealthy while
  /// the topic is denied, and subscribes anew once it is allowed.
  @Test
  void aTopicDeniedOnceStaysAFailureUntilItIsAllowed() throws InterruptedException {
    kafka.failure.set(new TopicAuthorizationException(Set.of(TOPIC)));
    kafka.throwOnce.set(true);
    kafka.topicDenied.set(true);
    try (final var consumer = consumer("classic", ProcessingMode.PARALLEL)) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() == 1L, AWAIT, "the one failed poll");
      TestAwaits.pollUntil(
        () -> {
          pass(PollFailures.QUIET_PERIOD);
          return consumer.health().pollsFailing();
        },
        AWAIT,
        "the quiet consumer is still failing"
      );

      kafka.topicDenied.set(false);
      TestAwaits.pollUntil(
        () -> {
          pass(PollFailures.QUIET_PERIOD);
          return consumer.metrics().records().processed() == 1L && consumer.health().healthy();
        },
        AWAIT,
        "the topic consumed and the consumer healthy"
      );
      assertEquals(2L, kafka.subscriptions.get());
    }
  }

  /// Kafka never lets a fenced member consume again, so retrying cannot help.
  @Test
  void aFencedConsumerStops() throws InterruptedException {
    assertStops(new FencedInstanceIdException("another member has this group.instance.id"), "classic");
  }

  /// On this protocol the client leaves the group for good after such an error, where the classic
  /// one can still recover.
  @Test
  void aGroupErrorStopsAConsumerOnTheConsumerProtocol() throws InterruptedException {
    assertStops(new UnreleasedInstanceIdException("another member has this group.instance.id"), "consumer");
  }

  /// Before its first heartbeat the client is still looking for its group and keeps trying. After
  /// one, a denied group has rejected the member for good, whether or not it had a partition.
  @Test
  void deniedGroupAccessStopsOnlyAConsumerThatHasSentAHeartbeat() throws InterruptedException {
    kafka.failure.set(new GroupAuthorizationException("denied"));
    kafka.secondsSinceHeartbeat.set(-1);
    try (final var consumer = consumer("consumer", ProcessingMode.PARALLEL)) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() >= 3L, AWAIT, "it keeps trying to join");
      assertTrue(consumer.isRunning());

      kafka.secondsSinceHeartbeat.set(0);
      assertTrue(consumer.awaitShutdown(AWAIT), "the consumer stops");
      assertEquals(0L, consumer.metrics().records().received(), "it never had a partition");
    }
  }

  private void assertStops(final KafkaException failure, final String protocol) throws InterruptedException {
    kafka.failure.set(failure);
    try (final var consumer = consumer(protocol, ProcessingMode.PARALLEL)) {
      consumer.start();

      assertTrue(consumer.awaitShutdown(AWAIT), "the consumer stops");
      assertFalse(consumer.health().healthy());
      assertEquals(1L, kafka.polls.get());
      assertEquals(1L, consumer.metrics().pollFailures());
    }
  }

  @Test
  void aDeniedTopicDoesNotStopAConsumerOnTheConsumerProtocol() throws InterruptedException {
    kafka.failure.set(new TopicAuthorizationException(Set.of(TOPIC)));
    try (final var consumer = consumer("consumer", ProcessingMode.PARALLEL)) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() >= 3L, AWAIT, "it keeps trying");

      assertTrue(consumer.isRunning());
    }
  }

  /// In SEQUENTIAL mode the sink runs on the consumer thread, and the client throws on every poll
  /// while that thread's interrupt flag is set.
  @Test
  void anInterruptLeftOnTheConsumerThreadStopsTheConsumer() throws InterruptedException {
    try (final var consumer = consumer("classic", ProcessingMode.SEQUENTIAL)) {
      consumer.start();

      assertTrue(consumer.awaitShutdown(AWAIT), "the consumer stops");
      assertTrue(kafka.polls.get() <= 3, () -> kafka.polls.get() + " polls");
    }
  }

  @Test
  void closingDoesNotWaitOutTheDelay() throws InterruptedException {
    kafka.failure.set(new GroupAuthorizationException("denied"));
    final var consumer = consumer("classic", ProcessingMode.PARALLEL);
    consumer.start();
    // From the sixth failure on, each wait is at least 3.2 seconds.
    TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() >= 6L, AWAIT, "six failed polls");

    final var start = System.nanoTime();
    consumer.close();
    final var elapsed = Duration.ofNanos(System.nanoTime() - start);
    assertTrue(elapsed.compareTo(Duration.ofSeconds(2)) < 0, () -> "close took " + elapsed);
  }

  private void pass(final Duration time) {
    clock.addAndGet(time.toNanos());
  }

  private KPipeConsumer consumer(final String protocol, final ProcessingMode mode) {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "denied");
    props.put("group.protocol", protocol);
    final var builder = KPipeConsumer.builder()
      .withProperties(props)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          if (mode == ProcessingMode.SEQUENTIAL) Thread.currentThread().interrupt();
          return value;
        })
      )
      .withProcessingMode(mode)
      .withConsumer(() -> kafka);
    builder.pollFailureClock = clock::get;
    return builder.build();
  }
}
