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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/// A circuit breaker is open before its pause is held. The breaker logs in between, and here that
/// takes until the test lets it go on, so the consumer has only the open breaker to go by.
class BreakerOpeningDuringPollTest {

  private static final String TOPIC = "orders";
  private static final TopicPartition FIRST = new TopicPartition(TOPIC, 0);
  private static final TopicPartition SECOND = new TopicPartition(TOPIC, 1);
  private static final int POLL_SIZE = 10;
  private static final int LIMIT = 100;
  private static final Duration AWAIT = Duration.ofSeconds(10);

  private final Logger logger = Logger.getLogger("io.github.eschizoid.kpipe.consumer");
  private final CountDownLatch fail = new CountDownLatch(1);
  private final CountDownLatch opened = new CountDownLatch(1);
  private final CountDownLatch letGo = new CountDownLatch(1);
  private final CountDownLatch release = new CountDownLatch(1);
  private final AtomicInteger processed = new AtomicInteger();
  private final Handler heldWhileOpening = new Handler() {
    @Override
    public void publish(final LogRecord record) {
      if (!record.getMessage().startsWith("Circuit breaker tripped")) return;
      opened.countDown();
      await(letGo);
    }

    @Override
    public void flush() {}

    @Override
    public void close() {}
  };

  @BeforeEach
  void holdTheBreaker() {
    logger.addHandler(heldWhileOpening);
  }

  @AfterEach
  void letEverythingGo() {
    logger.removeHandler(heldWhileOpening);
    List.of(fail, letGo, release).forEach(CountDownLatch::countDown);
  }

  /// A consumer near its limit first polls without the partition that is ahead, and polls again
  /// with every partition when that brought nothing.
  @Test
  void thePartitionThatWasSkippedIsNotFetched() throws InterruptedException {
    final var after = new AtomicInteger();
    final var fetching = new AtomicInteger();
    final var kafka = new TwoPartitions(FIRST, SECOND) {
      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        if (opened.getCount() == 0) {
          after.incrementAndGet();
          if (!paused().containsAll(assignment())) fetching.incrementAndGet();
        } else if (paused().equals(Set.of(FIRST))) {
          fail.countDown();
          BreakerOpeningDuringPollTest.await(opened);
        }
        return super.poll(timeout);
      }
    };
    kafka.updateEndOffsets(Map.of(SECOND, 200L));

    try (final var consumer = consumer(kafka)) {
      consumer.start();
      TestAwaits.pollUntil(() -> after.get() >= 5, AWAIT, "five polls with the breaker open");

      assertTrue(consumer.health().pauseSources().isEmpty(), "the breaker does not hold its pause yet");
      assertEquals(0, fetching.get(), "polls that could fetch");
      letEverythingGo();
    }
  }

  @Test
  void aNewlyAssignedPartitionIsPaused() throws InterruptedException {
    final var assigned = new AtomicBoolean();
    final var paused = new AtomicBoolean();
    final var kafka = new TwoPartitions(FIRST) {
      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        if (processed.get() > 0) fail.countDown();
        if (opened.getCount() == 0 && paused().contains(FIRST) && !assigned.get()) {
          assign(List.of(FIRST, SECOND));
          listener.onPartitionsAssigned(List.of(SECOND));
          paused.set(paused().contains(SECOND));
          assigned.set(true);
        }
        return super.poll(timeout);
      }
    };

    try (final var consumer = consumer(kafka)) {
      consumer.start();
      TestAwaits.pollUntil(assigned::get, AWAIT, "the second partition is assigned");

      assertTrue(paused.get());
      letEverythingGo();
    }
  }

  /// While a probe runs, the breaker holds no pause and lets no other record through.
  @Test
  void aPartitionAssignedWhileAProbeRunsIsPaused() throws InterruptedException {
    final var running = new AtomicReference<KPipeConsumer>();
    final var assigned = new AtomicBoolean();
    final var paused = new AtomicBoolean();
    letGo.countDown();
    fail.countDown();
    final var kafka = new TwoPartitions(FIRST) {
      @Override
      public synchronized ConsumerRecords<byte[], byte[]> poll(final Duration timeout) {
        final var breaker = running.get().health().circuitBreaker();
        // One poll's records trip the breaker. More of them would reach the limit and pause
        // too.
        if (breaker == CircuitBreakerState.CLOSED && position(FIRST) > 0) return ConsumerRecords.empty();
        final var probing = breaker == CircuitBreakerState.HALF_OPEN && processed.get() > POLL_SIZE;
        if (probing && paused().contains(FIRST) && !running.get().isPaused() && !assigned.get()) {
          assign(List.of(FIRST, SECOND));
          listener.onPartitionsAssigned(List.of(SECOND));
          paused.set(paused().contains(SECOND));
          assigned.set(true);
        }
        return super.poll(timeout);
      }
    };

    try (final var consumer = consumer(kafka, Duration.ofSeconds(2))) {
      running.set(consumer);
      consumer.start();
      TestAwaits.pollUntil(assigned::get, AWAIT, "the second partition is assigned");

      assertTrue(paused.get());
      letEverythingGo();
    }
  }

  /// The first record fails once `fail` is open, which trips the breaker. The others stay in
  /// process.
  private KPipeConsumer consumer(final TwoPartitions kafka) {
    return consumer(kafka, Duration.ofMinutes(1));
  }

  private KPipeConsumer consumer(final TwoPartitions kafka, final Duration openDuration) {
    final var properties = new Properties();
    properties.put("bootstrap.servers", "localhost:9092");
    properties.put("group.id", "test-group");
    properties.put("group.protocol", "classic");
    properties.put("max.poll.records", String.valueOf(POLL_SIZE));
    return KPipeConsumer.builder()
      .withProperties(properties)
      .withTopic(TOPIC)
      .withPipeline(
        TestPipelines.sideEffect(value -> {
          if (processed.getAndIncrement() == 0) {
            await(fail);
            throw new IllegalStateException("the sink is down");
          }
          await(release);
          return value;
        })
      )
      .withProcessingMode(ProcessingMode.KEY_ORDERED)
      .withBackpressure(LIMIT, LIMIT - POLL_SIZE)
      .withCircuitBreaker(new CircuitBreakerController(1.0, 1, openDuration))
      .withPollTimeout(Duration.ofMillis(5))
      .withConsumer(() -> kafka)
      .build();
  }

  private static void await(final CountDownLatch latch) {
    try {
      latch.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /// Every record is in the first partition and has its own key.
  private static class TwoPartitions extends MockConsumer<byte[], byte[]> {

    ConsumerRebalanceListener listener;

    TwoPartitions(final TopicPartition... assigned) {
      super("earliest");
      assign(List.of(assigned));
      updateBeginningOffsets(Map.of(FIRST, 0L, SECOND, 0L));
      updateEndOffsets(Map.of(FIRST, 200L, SECOND, 0L));
      setMaxPollRecords(POLL_SIZE);
      IntStream.range(0, 200).forEach(offset ->
        addRecord(new ConsumerRecord<>(TOPIC, 0, offset, ("key-" + offset).getBytes(UTF_8), new byte[] { 1 }))
      );
    }

    @Override
    public synchronized void subscribe(final Collection<String> topics, final ConsumerRebalanceListener listener) {
      this.listener = listener;
    }
  }
}
