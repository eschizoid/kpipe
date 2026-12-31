package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.junit.jupiter.api.Test;

/// A consumer can stop without a call to `close()`, for example after a poll error it cannot
/// recover from. A record that is interrupted while it stops holds back the later records of its
/// key.
class SelfStopKeyOrderTest {

  private static final String TOPIC = "orders";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

  @Test
  void aRecordAbandonedWhileTheConsumerStopsByItselfHoldsBackItsKey() throws InterruptedException {
    final var started = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var ran = new CopyOnWriteArrayList<Integer>();
    final var kafka = new MockConsumer<byte[], byte[]>("earliest") {
      @Override
      public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener l) {}
    };
    kafka.assign(List.of(PARTITION));
    kafka.updateBeginningOffsets(Map.of(PARTITION, 0L));
    kafka.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, "k".getBytes(UTF_8), new byte[] { 0 }));
    kafka.addRecord(new ConsumerRecord<>(TOPIC, 0, 1, "k".getBytes(UTF_8), new byte[] { 1 }));
    final var properties = new Properties();
    properties.put("bootstrap.servers", "localhost:9092");
    properties.put("group.id", "test-group");
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          if (value[0] == 0) {
            started.countDown();
            try {
              release.await();
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            // A client the pipeline uses was interrupted by the shutdown.
            throw new IllegalStateException(new InterruptedException("client closed"));
          }
          ran.add((int) value[0]);
          return value;
        })
      )
      .withProcessingMode(ProcessingMode.KEY_ORDERED)
      .withPollTimeout(Duration.ofMillis(5))
      .withConsumer(() -> kafka)
      .build();
    consumer.start();
    assertTrue(started.await(10, TimeUnit.SECONDS));

    kafka.setPollException(new FencedInstanceIdException("fenced"));
    TestAwaits.pollUntil(() -> !consumer.isRunning(), Duration.ofSeconds(10), "the consumer stops by itself");
    release.countDown();
    assertTrue(consumer.awaitShutdown(Duration.ofSeconds(30)));

    assertEquals(List.of(), ran, "records of the key that ran after the abandoned one");
  }
}
