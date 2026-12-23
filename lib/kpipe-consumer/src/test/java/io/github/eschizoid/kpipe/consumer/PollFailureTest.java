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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;

/// A consumer whose Kafka polls throw retries at a bounded rate, says so in its health and
/// metrics, and carries on when the polls succeed again.
class PollFailureTest {

  private static final String TOPIC = "denied";
  private static final Duration AWAIT = Duration.ofSeconds(10);

  private final AtomicLong polls = new AtomicLong();
  private final AtomicLong clock = new AtomicLong();
  private final AtomicReference<KafkaException> failure = new AtomicReference<>();

  @Test
  void failedPollsAreRetriedAtABoundedRateUntilTheySucceed() throws InterruptedException {
    failure.set(new TopicAuthorizationException(Set.of(TOPIC)));
    try (final var consumer = consumer()) {
      consumer.start();
      Thread.sleep(1_000);

      // The delays before the first five polls add up to 1.5 seconds.
      assertTrue(polls.get() <= 5, () -> polls.get() + " polls in about a second");
      assertEquals(polls.get(), consumer.metrics().pollFailures(), 1);
      assertTrue(consumer.health().healthy(), "a short run of failures leaves the consumer healthy");

      clock.addAndGet(PollFailures.UNHEALTHY_AFTER.toNanos());
      assertTrue(consumer.health().pollsFailing());
      assertFalse(consumer.health().healthy());
      assertTrue(consumer.isRunning(), "it keeps trying");

      failure.set(null);
      TestAwaits.pollUntil(() -> consumer.metrics().records().processed() == 1L, AWAIT, "the record processed");
      assertTrue(consumer.health().healthy());
    }
  }

  /// Kafka never lets a fenced member consume again, so retrying cannot help.
  @Test
  void aFencedConsumerStops() throws InterruptedException {
    failure.set(new FencedInstanceIdException("another member has this group.instance.id"));
    try (final var consumer = consumer()) {
      consumer.start();
      TestAwaits.pollUntil(() -> !consumer.isRunning(), AWAIT, "the consumer stops");

      assertFalse(consumer.health().healthy());
      assertEquals(1L, polls.get());
    }
  }

  @Test
  void closingDoesNotWaitOutTheDelay() throws InterruptedException {
    failure.set(new TopicAuthorizationException(Set.of(TOPIC)));
    final var consumer = consumer();
    consumer.start();
    // After the fifth failure the consumer waits 1.6 seconds.
    TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() == 5L, AWAIT, "five failed polls");

    final var start = System.nanoTime();
    consumer.close();
    final var elapsed = Duration.ofNanos(System.nanoTime() - start);
    assertTrue(elapsed.compareTo(Duration.ofMillis(1_200)) < 0, () -> "close took " + elapsed);
  }

  private KPipeConsumer consumer() {
    final var mock = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics) {}

      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener cb) {}

      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        polls.incrementAndGet();
        final var thrown = failure.get();
        if (thrown != null) throw thrown;
        return super.poll(timeout);
      }
    };
    final var partition = new TopicPartition(TOPIC, 0);
    mock.assign(List.of(partition));
    mock.updateBeginningOffsets(Map.of(partition, 0L));
    mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "denied");
    final var builder = KPipeConsumer.builder()
      .withProperties(props)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withConsumer(() -> mock);
    builder.pollFailureClock = clock::get;
    return builder.build();
  }
}
