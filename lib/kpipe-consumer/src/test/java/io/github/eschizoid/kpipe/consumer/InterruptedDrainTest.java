package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.junit.jupiter.api.Test;

/// An interrupt ends the wait for the records in process at shutdown. A parked thread that is
/// interrupted does not park again, so going on with the wait would use a whole CPU core.
class InterruptedDrainTest {

  private static final String TOPIC = "orders";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

  @Test
  void anInterruptEndsTheWaitForTheRecordInProcess() throws InterruptedException {
    final var started = new CountDownLatch(1);
    final var cutShort = new CountDownLatch(1);
    final var kafka = new InterruptedConsumer();
    kafka.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, "key".getBytes(UTF_8), new byte[] { 1 }));
    final var properties = new Properties();
    properties.put("bootstrap.servers", "localhost:9092");
    properties.put("group.id", "test-group");
    final var consumer = KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          started.countDown();
          try {
            new CountDownLatch(1).await();
          } catch (final InterruptedException e) {
            cutShort.countDown();
            Thread.currentThread().interrupt();
          }
          return value;
        })
      )
      .withPollTimeout(Duration.ofMillis(5))
      .withWaitForMessagesTimeout(Duration.ofMinutes(5))
      .withConsumer(() -> kafka)
      .build();
    consumer.start();
    assertTrue(started.await(10, TimeUnit.SECONDS));

    kafka.pollingThread.interrupt();
    TestAwaits.pollUntil(() -> !consumer.isRunning(), Duration.ofSeconds(10), "the consumer is stopping");
    kafka.pollingThread.interrupt();

    assertTrue(cutShort.await(10, TimeUnit.SECONDS), "the record in process is interrupted");
    assertTrue(consumer.awaitShutdown(Duration.ofSeconds(10)));
  }

  private static final class InterruptedConsumer extends MockConsumer<byte[], byte[]> {

    volatile Thread pollingThread;

    InterruptedConsumer() {
      super("earliest");
      assign(List.of(PARTITION));
      updateBeginningOffsets(Map.of(PARTITION, 0L));
    }

    @Override
    public ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
      pollingThread = Thread.currentThread();
      if (Thread.interrupted()) throw new InterruptException(new InterruptedException());
      return super.poll(timeout);
    }

    @Override
    public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener listener) {}
  }
}
