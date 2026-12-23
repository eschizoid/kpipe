package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/// Liveness tests for the paused consumer loop.
///
/// A paused consumer keeps polling its paused partitions on the poll-timeout cadence, whichever
/// source holds the pause. That keeps its group membership alive, since a consumer that stops
/// polling is evicted after `max.poll.interval.ms`, and the polls fetch nothing. These tests drive
/// the real consumer loop through [MockConsumer]; every await is bounded so a regression fails
/// fast instead of hanging.
class PausedPollLivenessTest {

  private static final String TOPIC = "test-topic";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
  private static final Duration AWAIT = Duration.ofSeconds(5);

  private Properties properties;

  @BeforeEach
  void setUp() {
    properties = new Properties();
    properties.put("bootstrap.servers", "localhost:9092");
    properties.put("group.id", "test-group");
    properties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
    properties.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
  }

  @Test
  void aConsumerPausedByBackpressureKeepsPollingWithoutFetching() throws InterruptedException {
    final var polls = new AtomicLong();
    final var mockConsumer = countingMockConsumer(polls);
    mockConsumer.setMaxPollRecords(5);
    for (int i = 0; i < 10; i++) {
      mockConsumer.addRecord(new ConsumerRecord<>(TOPIC, 0, i, ("k" + i).getBytes(UTF_8), ("v" + i).getBytes()));
    }
    final var release = new CountDownLatch(1);

    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          try {
            release.await();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return value;
        })
      )
      .withBackpressure(5, 2)
      .withPollTimeout(Duration.ofMillis(5))
      .withConsumer(() -> mockConsumer)
      .build();

    try {
      consumer.start();
      TestAwaits.pollUntil(() -> !mockConsumer.paused().isEmpty(), AWAIT, "backpressure pauses the consumer");

      final var pollsAtPause = polls.get();
      TestAwaits.pollUntil(
        () -> polls.get() >= pollsAtPause + 5,
        AWAIT,
        "paused consumer keeps polling (group-membership liveness)"
      );
      assertTrue(consumer.isPaused(), "still paused while its records are in flight");
      assertEquals(5L, consumer.metrics().inFlight(), "no record is fetched while paused");

      release.countDown();
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().processed() == 10L,
        AWAIT,
        "the consumer resumes and processes the rest"
      );
    } finally {
      release.countDown();
      consumer.close();
    }
  }

  /// A manual pause takes the same path as a circuit-breaker one.
  @Test
  void manuallyPausedConsumerKeepsPolling() throws InterruptedException {
    final var polls = new AtomicLong();
    final var mockConsumer = countingMockConsumer(polls);
    mockConsumer.updateEndOffsets(Map.of(PARTITION, 0L));

    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mockConsumer)
      .build();

    try {
      consumer.start();
      TestAwaits.pollUntil(() -> polls.get() > 0, AWAIT, "consumer loop starts polling");

      consumer.pause();
      TestAwaits.pollUntil(() -> !mockConsumer.paused().isEmpty(), AWAIT, "manual pause reaches the Kafka consumer");

      final var pollsAtPause = polls.get();
      TestAwaits.pollUntil(
        () -> polls.get() >= pollsAtPause + 5,
        AWAIT,
        "manually paused consumer keeps polling (group-membership liveness)"
      );
      assertTrue(consumer.isPaused(), "Consumer should still be paused until resume()");

      consumer.resume();
      TestAwaits.pollUntil(() -> mockConsumer.paused().isEmpty(), AWAIT, "resume() unpauses the partitions");
    } finally {
      consumer.close();
    }
  }

  /// A MockConsumer that counts its polls, with subscribe() stubbed to a no-op so the manual
  /// `assign` survives.
  private static MockConsumer<byte[], byte[]> countingMockConsumer(final AtomicLong polls) {
    final var mc = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener callback) {}

      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        polls.incrementAndGet();
        return super.poll(timeout);
      }
    };
    mc.assign(List.of(PARTITION));
    mc.updateBeginningOffsets(Map.of(PARTITION, 0L));
    return mc;
  }
}
