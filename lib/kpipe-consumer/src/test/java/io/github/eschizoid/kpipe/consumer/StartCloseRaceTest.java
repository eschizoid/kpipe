package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/// Whatever `start()` creates, `close()` ends, also when the two overlap or a start fails.
class StartCloseRaceTest {

  private static final String TOPIC = "orders";
  private static final Duration WAIT = Duration.ofSeconds(20);

  /// Records when it is started and closed. `start` runs `onStart` first.
  private static class RecordingOffsetManager implements OffsetManager {

    final List<String> calls = new CopyOnWriteArrayList<>();
    private final Runnable onStart;

    RecordingOffsetManager(final Runnable onStart) {
      this.onStart = onStart;
    }

    @Override
    public void start() {
      onStart.run();
      calls.add("start");
    }

    @Override
    public void close() {
      calls.add("close");
    }

    @Override
    public void trackOffset(final ConsumerRecord<byte[], byte[]> record) {}

    @Override
    public void markOffsetProcessed(final ConsumerRecord<byte[], byte[]> record) {}

    @Override
    public ConsumerRebalanceListener createRebalanceListener() {
      return null;
    }
  }

  @Test
  void aCloseDuringStartEndsWhatStartGoesOnToCreate() throws Exception {
    final var starting = new CountDownLatch(1);
    final var proceed = new CountDownLatch(1);
    final var offsets = new RecordingOffsetManager(() -> {
      starting.countDown();
      await(proceed);
    });
    final var kafka = new RewindableMockConsumer(List.of(record()), 1);
    final var consumer = builder(kafka).withOffsetManager(offsets).build();

    final var start = run(consumer::start);
    assertTrue(starting.await(WAIT.toSeconds(), TimeUnit.SECONDS));
    final var close = run(consumer::close);
    // close() has nothing to end yet, so it must not be done either.
    assertThrows(TimeoutException.class, () -> close.get(300, TimeUnit.MILLISECONDS));
    proceed.countDown();
    start.get(WAIT.toSeconds(), TimeUnit.SECONDS);
    close.get(WAIT.toSeconds(), TimeUnit.SECONDS);

    assertEquals(List.of("start", "close"), offsets.calls);
    assertTrue(kafka.closed());
    assertFalse(consumer.health().running());
  }

  @Test
  void aStartThatFailsClosesTheConsumer() {
    final var failure = new IllegalStateException("cannot start");
    final var offsets = new RecordingOffsetManager(() -> {
      throw failure;
    });
    final var kafka = new RewindableMockConsumer(List.of(record()), 1);
    final var consumer = builder(kafka).withOffsetManager(offsets).build();

    assertSame(failure, assertThrows(IllegalStateException.class, consumer::start));

    assertTrue(kafka.closed());
    assertEquals(List.of("close"), offsets.calls);
    assertFalse(consumer.health().running());
    assertThrows(IllegalStateException.class, consumer::start);
    consumer.close();
  }

  /// Code that `start()` runs can end the process, and the shutdown hook then closes the consumer
  /// while the start cannot go on. The close gives up after its time limit, and the start still
  /// takes everything down if it does go on.
  @Test
  void aCloseDoesNotWaitForeverForAStartThatHangs() throws Exception {
    final var starting = new CountDownLatch(1);
    final var proceed = new CountDownLatch(1);
    final var offsets = new RecordingOffsetManager(() -> {
      starting.countDown();
      await(proceed);
    });
    final var kafka = new RewindableMockConsumer(List.of(record()), 1);
    final var consumer = builder(kafka)
      .withOffsetManager(offsets)
      .withWaitForMessagesTimeout(Duration.ofHours(1))
      .withThreadTerminationTimeout(Duration.ofMillis(50))
      .build();
    final var start = run(consumer::start);
    assertTrue(starting.await(WAIT.toSeconds(), TimeUnit.SECONDS));

    run(() -> assertFalse(consumer.shutdownGracefully(Duration.ZERO), "nothing is closed yet")).get(
      WAIT.toSeconds(),
      TimeUnit.SECONDS
    );
    assertFalse(kafka.closed(), "the start still uses it");
    proceed.countDown();
    start.get(WAIT.toSeconds(), TimeUnit.SECONDS);

    assertTrue(kafka.closed());
    assertEquals(List.of("start", "close"), offsets.calls);
  }

  @Test
  void aCloseFromTheCodeThatStartRunsClosesTheConsumer() {
    final var consumer = new AtomicReference<KPipeConsumer>();
    final var offsets = new RecordingOffsetManager(() -> consumer.get().close());
    final var kafka = new RewindableMockConsumer(List.of(record()), 1);
    consumer.set(builder(kafka).withOffsetManager(offsets).build());

    consumer.get().start();

    assertTrue(kafka.closed());
    assertEquals(List.of("start", "close"), offsets.calls);
    assertTrue(consumer.get().awaitShutdown(Duration.ofMillis(1)));
  }

  /// A manager may hold the consumer thread, as one does that retries a store that is down. Only
  /// `signalClosing()` ends that wait, so it has to come even while `start()` has yet to return.
  @Test
  void aCloseBeforeStartReturnsStillReleasesTheOffsetManager() throws Exception {
    final var holding = new CountDownLatch(1);
    final var closing = new CountDownLatch(1);
    final var offsets = new RecordingOffsetManager(() -> {}) {
      @Override
      public void trackOffset(final ConsumerRecord<byte[], byte[]> record) {
        holding.countDown();
        await(closing);
      }

      @Override
      public void signalClosing() {
        calls.add("signalClosing");
        closing.countDown();
      }
    };
    final var builder = builder(new RewindableMockConsumer(List.of(record()), 1)).withOffsetManager(offsets);
    final var close = new AtomicReference<CompletableFuture<Void>>();
    final var consumer = new KPipeConsumer(builder) {
      @Override
      void startThread(final Thread thread) {
        super.startThread(thread);
        await(holding);
        close.set(run(this::close));
        while (health().running()) Thread.onSpinWait();
      }
    };

    run(consumer::start).get(WAIT.toSeconds(), TimeUnit.SECONDS);
    try {
      close.get().get(WAIT.toSeconds(), TimeUnit.SECONDS);
      assertEquals(List.of("start", "signalClosing", "close"), offsets.calls);
    } finally {
      closing.countDown();
    }
  }

  /// While every carrier thread is busy, `start()` returns before the consumer thread has run at
  /// all. A close at that point still goes through the whole shutdown.
  @Test
  void aCloseBeforeTheConsumerThreadFirstRunsIsAFullClose() throws Exception {
    final var carriers = Runtime.getRuntime().availableProcessors();
    final var occupied = new CountDownLatch(carriers);
    final var free = new AtomicBoolean();
    final var offsets = new RecordingOffsetManager(() -> {}) {
      @Override
      public void signalClosing() {
        calls.add("signalClosing");
        free.set(true);
      }
    };
    final var kafka = new RewindableMockConsumer(List.of(record()), 1);
    final var consumer = builder(kafka)
      .withOffsetManager(offsets)
      .withWaitForMessagesTimeout(Duration.ZERO)
      .withThreadTerminationTimeout(Duration.ofSeconds(2))
      .build();
    try {
      for (int i = 0; i < carriers; i++) Thread.startVirtualThread(() -> {
        occupied.countDown();
        while (!free.get()) Thread.onSpinWait();
      });
      assertTrue(occupied.await(WAIT.toSeconds(), TimeUnit.SECONDS));

      consumer.start();
      consumer.close();

      assertEquals(List.of("start", "signalClosing", "close"), offsets.calls);
      assertTrue(kafka.closed());
    } finally {
      free.set(true);
    }
  }

  @Test
  void aManagerThatFailsToHearOfTheCloseDoesNotStopIt() {
    final var offsets = new RecordingOffsetManager(() -> {}) {
      @Override
      public void signalClosing() {
        calls.add("signalClosing");
        throw new IllegalStateException("cannot listen");
      }
    };
    final var kafka = new RewindableMockConsumer(List.of(record()), 1);
    final var consumer = builder(kafka).withOffsetManager(offsets).build();

    consumer.start();
    // Only a published consumer thread is signalled, and it processes records.
    while (consumer.metrics().records().processed() == 0) Thread.onSpinWait();
    consumer.close();

    assertTrue(kafka.closed());
    assertEquals(List.of("start", "signalClosing", "close"), offsets.calls);
  }

  /// The built-in offset manager commits on a thread of its own. However the two calls overlap,
  /// that thread and the Kafka client are gone afterwards.
  @Test
  void noThreadOutlivesAStartAndACloseAtTheSameTime() throws Exception {
    final var before = commitThreads();
    for (int i = 0; i < 300; i++) {
      final var kafka = new RewindableMockConsumer(List.of(record()), 1);
      final var consumer = builder(kafka).build();
      final var together = new CyclicBarrier(2);
      final var start = run(() -> {
        meet(together);
        try {
          consumer.start();
        } catch (final IllegalStateException closedFirst) {
          // close() won, so there is nothing to start.
        }
      });
      meet(together);
      consumer.close();
      start.get(WAIT.toSeconds(), TimeUnit.SECONDS);

      assertTrue(kafka.closed(), "attempt " + i);
      assertFalse(consumer.health().running(), "attempt " + i);
    }
    TestAwaits.pollUntil(() -> commitThreads() <= before, WAIT, "the commit threads are gone");
  }

  private static long commitThreads() {
    return Thread.getAllStackTraces()
      .keySet()
      .stream()
      .filter(thread -> thread.getName().equals("offset-commit-scheduler"))
      .count();
  }

  private static KPipeConsumerBuilder builder(final RewindableMockConsumer kafka) {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "start-close");
    return KPipeConsumer.builder()
      .withProperties(props)
      .withTopic(TOPIC)
      .withPipeline(TestPipelines.identity())
      .withPollTimeout(Duration.ofMillis(5))
      .withConsumer(() -> kafka);
  }

  private static ConsumerRecord<byte[], byte[]> record() {
    return new ConsumerRecord<>(TOPIC, 0, 0L, new byte[] { 1 }, new byte[] { 1 });
  }

  private static CompletableFuture<Void> run(final Runnable action) {
    return CompletableFuture.runAsync(action, task -> Thread.ofPlatform().daemon().start(task));
  }

  private static void await(final CountDownLatch latch) {
    try {
      latch.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void meet(final CyclicBarrier barrier) {
    try {
      barrier.await(WAIT.toSeconds(), TimeUnit.SECONDS);
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }
}
