package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.pipeline.MessageFormat;
import io.github.eschizoid.kpipe.pipeline.NonRetryableException;
import io.github.eschizoid.kpipe.pipeline.Pipeline;
import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchSink;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/// What a tripped circuit breaker costs and what it takes to close it: an outage fails one record
/// per `openDuration`, and every record that was fetched but held back is processed afterwards.
class CircuitBreakerProbeTest {

  private static final String TOPIC = "orders";
  private static final int WINDOW = 5;
  private static final int POLL = 50;
  private static final int BATCH = 10;
  private static final Duration OPEN = Duration.ofMillis(300);
  private static final Duration WAIT = Duration.ofSeconds(60);

  /// Every processing mode, on a plain route and on a batch route whose batches never age.
  static Stream<Arguments> routes() {
    return Stream.of(ProcessingMode.values()).flatMap(mode ->
      Stream.of(Arguments.of(mode, false), Arguments.of(mode, true))
    );
  }

  @ParameterizedTest
  @MethodSource("routes")
  void anOutageFailsOneRecordPerProbe(final ProcessingMode mode, final boolean batch) throws Exception {
    final var mock = new RewindableMockConsumer(records(2_000, 1), POLL);
    final var route = route(builder(mode, OPEN, mock), batch, Pipeline.from(MessageFormat.bytes()), _ -> true);
    try (final var consumer = route.build()) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> consumer.metrics().circuitBreaker().trips() >= 1 && consumer.metrics().inFlight() == 0,
        WAIT,
        "the breaker tripped and nothing left in flight"
      );
      final var before = consumer.metrics();

      TestAwaits.pollUntil(
        () -> consumer.metrics().circuitBreaker().trips() >= before.circuitBreaker().trips() + 3,
        WAIT,
        "three failed probes"
      );
      final var after = consumer.metrics();

      final var trips = after.circuitBreaker().trips() - before.circuitBreaker().trips();
      final var failed = after.records().failed() - before.records().failed();
      // A probe counts as failed just before the breaker trips on it, so either reading can catch
      // one probe between the two.
      assertTrue(Math.abs(failed - trips) <= 1, () -> failed + " failed records for " + trips + " probes");
      // One for the poll a trip cut short and one for the poll that brought the probe.
      final var seeks = mock.seeks();
      assertTrue(
        seeks <= 2 * (after.circuitBreaker().trips() + 1),
        () -> seeks + " seeks: fetching goes on while open"
      );
    }
  }

  /// The breaker logs before it holds its pause. However long that takes, the consumer does not
  /// fetch records only to put them back.
  @Test
  void nothingIsFetchedWhileTheBreakerIsStillLoggingItsTrip() throws Exception {
    final var logger = Logger.getLogger("io.github.eschizoid.kpipe.consumer");
    final var slowHandler = new Handler() {
      @Override
      public void publish(final LogRecord record) {
        if (record.getMessage().startsWith("Circuit breaker tripped")) LockSupport.parkNanos(OPEN.toNanos());
      }

      @Override
      public void flush() {}

      @Override
      public void close() {}
    };
    final var mock = new RewindableMockConsumer(records(2_000, 1), POLL);
    final var builder = builder(ProcessingMode.PARALLEL, Duration.ofMinutes(1), mock);
    logger.addHandler(slowHandler);
    try (final var consumer = route(builder, false, Pipeline.from(MessageFormat.bytes()), _ -> true).build()) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> consumer.health().pauseSources().contains(PauseSource.CIRCUIT_BREAKER),
        WAIT,
        "the trip is complete"
      );

      assertTrue(mock.seeks() <= 1, () -> mock.seeks() + " seeks");
    } finally {
      logger.removeHandler(slowHandler);
    }
  }

  /// SEQUENTIAL runs one record at a time, so the record that trips the breaker is the last one:
  /// the rest of its poll is held back.
  @Test
  void aSequentialTripStopsTheRestOfThePoll() throws Exception {
    final var open = Duration.ofMinutes(1);
    try (final var consumer = consumer(ProcessingMode.SEQUENTIAL, false, open, records(POLL, 1), _ -> true)) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().circuitBreaker().trips() == 1, WAIT, "the first trip");
      Thread.sleep(OPEN);

      assertEquals(WINDOW, consumer.metrics().records().failed());
    }
  }

  /// Each record reaches the sink exactly once, whether it was let through or held back and
  /// fetched again, and in order where the mode promises order.
  @ParameterizedTest
  @MethodSource("routes")
  void everyRecordHeldBackIsProcessedOnceTheSinkRecovers(final ProcessingMode mode, final boolean batch)
    throws Exception {
    final var down = new AtomicBoolean(true);
    final var seen = new ConcurrentLinkedQueue<String>();
    final var records = records(900, 3);
    try (
      final var consumer = consumer(mode, batch, OPEN, records, value -> {
        seen.add(value);
        return down.get();
      })
    ) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().circuitBreaker().trips() >= 2, WAIT, "a failed probe");
      down.set(false);
      // A last batch below the policy's size waits for its age, so it stays buffered until close().
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().received() == records.size() && consumer.metrics().inFlight() < BATCH,
        WAIT,
        "every record received"
      );
      assertEquals(CircuitBreakerState.CLOSED, consumer.health().circuitBreaker());
    }

    assertEquals(records.size(), seen.size());
    assertEquals(records.size(), new HashSet<>(seen).size(), "no record reached the sink twice");
    if (mode == ProcessingMode.PARALLEL) return;
    for (int partition = 0; partition < 3; partition++) {
      final var prefix = partition + "@";
      final var offsets = seen
        .stream()
        .filter(value -> value.startsWith(prefix))
        .map(CircuitBreakerProbeTest::offset)
        .toList();
      assertEquals(IntStream.range(0, offsets.size()).boxed().toList(), offsets);
    }
  }

  /// A filtered record never calls the sink, so it says nothing about it.
  @ParameterizedTest
  @MethodSource("routes")
  void aFilteredProbeLetsTheNextRecordThrough(final ProcessingMode mode, final boolean batch) throws Exception {
    assertNoneDecides(
      mode,
      batch,
      Pipeline.from(MessageFormat.bytes())
        .filter(value -> offset(value) < WINDOW)
        .pipe(CircuitBreakerProbeTest::down)
    );
  }

  @ParameterizedTest
  @MethodSource("routes")
  void aBadRecordAsProbeLetsTheNextRecordThrough(final ProcessingMode mode, final boolean batch) throws Exception {
    assertNoneDecides(
      mode,
      batch,
      Pipeline.from(MessageFormat.bytes()).pipe(value -> {
        if (offset(value) < WINDOW) return down(value);
        throw new NonRetryableException("bad record");
      })
    );
  }

  /// `pipeline` trips the breaker with the first window, and no record after it decides a probe.
  /// The breaker stays `HALF_OPEN` and tries them one after the other, each as soon as the one
  /// before it has finished: waiting out the poll timeout for each would take longer than this
  /// test allows.
  private static void assertNoneDecides(
    final ProcessingMode mode,
    final boolean batch,
    final Pipeline.Builder<byte[]> pipeline
  ) throws Exception {
    final var total = WINDOW + 60;
    final var records = records(total, 1);
    final var mock = new RewindableMockConsumer(records.subList(0, WINDOW), POLL);
    final var builder = builder(mode, OPEN, mock).withPollTimeout(Duration.ofSeconds(2));
    try (final var consumer = route(builder, batch, pipeline, _ -> false).build()) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().circuitBreaker().trips() == 1, WAIT, "the first trip");
      records.subList(WINDOW, total).forEach(mock::publish);
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().received() == total && consumer.metrics().inFlight() == 0,
        WAIT,
        "every record tried"
      );

      assertEquals(CircuitBreakerState.HALF_OPEN, consumer.health().circuitBreaker());
      assertEquals(1, consumer.metrics().circuitBreaker().trips());
    }
  }

  /// A probe that never finishes does not stop the consumer: another record goes through after
  /// `openDuration`, and its success closes the breaker.
  @ParameterizedTest
  @EnumSource(value = ProcessingMode.class, names = { "PARALLEL", "KEY_ORDERED" })
  void aProbeThatHangsDoesNotStopTheConsumer(final ProcessingMode mode) throws Exception {
    final var release = new CountDownLatch(1);
    final var calls = new AtomicInteger();
    final var total = 200;
    final var pipeline = Pipeline.from(MessageFormat.bytes()).pipe(value -> {
      final var call = calls.incrementAndGet();
      if (call <= WINDOW) return down(value);
      if (call == WINDOW + 1) await(release);
      return value;
    });
    // Every record has a key of its own, so none is queued behind the one that hangs.
    final var records = IntStream.range(0, total)
      .mapToObj(i -> new ConsumerRecord<>(TOPIC, 0, i, ("k" + i).getBytes(UTF_8), ("0@" + i).getBytes(UTF_8)))
      .toList();
    final var mock = new RewindableMockConsumer(records.subList(0, WINDOW), POLL);
    final var builder = builder(mode, OPEN, mock);
    try (final var consumer = route(builder, false, pipeline, _ -> false).build()) {
      try {
        consumer.start();
        TestAwaits.pollUntil(() -> consumer.metrics().circuitBreaker().trips() == 1, WAIT, "the first trip");
        records.subList(WINDOW, total).forEach(mock::publish);
        TestAwaits.pollUntil(
          () -> consumer.metrics().records().processed() == total - WINDOW - 1,
          WAIT,
          "every record but the hung one processed"
        );

        assertEquals(1, consumer.metrics().inFlight());
        assertTrue(mock.seeks() < 5, () -> mock.seeks() + " seeks: records are fetched again while nothing may run");
        assertEquals(CircuitBreakerState.CLOSED, consumer.health().circuitBreaker());
      } finally {
        release.countDown();
      }
    }
  }

  /// The `consumer` group protocol can take a partition away between the poll and the seek.
  @Test
  void aPartitionNoLongerAssignedIsNotRewound() {
    final var mock = new RewindableMockConsumer(records(POLL, 1), POLL);
    final var builder = builder(ProcessingMode.SEQUENTIAL, Duration.ofMinutes(1), mock);
    try (final var consumer = route(builder, false, Pipeline.from(MessageFormat.bytes()), _ -> true).build()) {
      final var polled = records(2 * POLL, 2)
        .stream()
        .collect(Collectors.groupingBy(record -> new TopicPartition(TOPIC, record.partition())));
      polled.get(new TopicPartition(TOPIC, 0)).subList(0, WINDOW).forEach(consumer::processRecord);
      assertEquals(CircuitBreakerState.OPEN, consumer.health().circuitBreaker());

      consumer.processRecords(new ConsumerRecords<>(polled, Map.of()));

      assertEquals(1, mock.seeks());
      assertEquals(WINDOW, consumer.metrics().records().received());
    }
  }

  /// Going on after a seek that failed would let a commit pass the records that were held back.
  @Test
  void aSeekThatFailsOnAnAssignedPartitionIsNotSwallowed() {
    final var mock = new RewindableMockConsumer(records(POLL, 1), POLL);
    final var builder = builder(ProcessingMode.SEQUENTIAL, Duration.ofMinutes(1), mock);
    try (final var consumer = route(builder, false, Pipeline.from(MessageFormat.bytes()), _ -> true).build()) {
      final var polled = records(POLL, 1);
      polled.subList(0, WINDOW).forEach(consumer::processRecord);
      mock.failSeeks(new IllegalStateException("seek failed"));

      final var records = new ConsumerRecords<>(Map.of(new TopicPartition(TOPIC, 0), polled), Map.of());
      assertThrows(IllegalStateException.class, () -> consumer.processRecords(records));
    }
  }

  /// A consumer whose sink gets every value and fails those `fails` accepts.
  private static KPipeConsumer consumer(
    final ProcessingMode mode,
    final boolean batch,
    final Duration open,
    final List<ConsumerRecord<byte[], byte[]>> records,
    final Predicate<String> fails
  ) {
    final var builder = builder(mode, open, new RewindableMockConsumer(records, POLL));
    return route(builder, batch, Pipeline.from(MessageFormat.bytes()), fails).build();
  }

  /// The watermarks keep a slow machine from fetching every record before the first trip, which
  /// would leave none to probe with.
  private static KPipeConsumerBuilder builder(
    final ProcessingMode mode,
    final Duration open,
    final RewindableMockConsumer mock
  ) {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("group.id", "breaker");
    return KPipeConsumer.builder()
      .withProperties(props)
      .withProcessingMode(mode)
      .withBackpressure(2 * POLL, POLL)
      .withCircuitBreaker(new CircuitBreakerController(0.5, WINDOW, open))
      .withConsumer(() -> mock);
  }

  private static KPipeConsumerBuilder route(
    final KPipeConsumerBuilder builder,
    final boolean batch,
    final Pipeline.Builder<byte[]> pipeline,
    final Predicate<String> fails
  ) {
    if (!batch) {
      return builder
        .withTopic(TOPIC)
        .withPipeline(
          pipeline
            .toSink(value -> {
              if (fails.test(new String(value, UTF_8))) down(value);
            })
            .build()
        );
    }
    return builder.withBatchPipeline(
      TOPIC,
      pipeline.build(),
      BatchSink.ofVoid(values -> {
        final var failed = new ArrayList<byte[]>();
        for (final var value : values) if (fails.test(new String(value, UTF_8))) failed.add(value);
        if (!failed.isEmpty()) down(failed.getFirst());
      }),
      new BatchPolicy(BATCH, Duration.ofHours(1))
    );
  }

  private static byte[] down(final byte[] value) {
    throw new IllegalStateException("the sink is down for " + new String(value, UTF_8));
  }

  /// Records valued `partition@offset`, spread evenly over `partitions`. Each partition has one
  /// key, so KEY_ORDERED keeps its order.
  private static List<ConsumerRecord<byte[], byte[]>> records(final int count, final int partitions) {
    return IntStream.range(0, partitions)
      .boxed()
      .flatMap(p ->
        IntStream.range(0, count / partitions).mapToObj(offset ->
          new ConsumerRecord<>(TOPIC, p, offset, ("k" + p).getBytes(UTF_8), (p + "@" + offset).getBytes(UTF_8))
        )
      )
      .toList();
  }

  private static int offset(final byte[] value) {
    return offset(new String(value, UTF_8));
  }

  private static int offset(final String value) {
    return Integer.parseInt(value.substring(value.indexOf('@') + 1));
  }

  private static void await(final CountDownLatch latch) {
    try {
      latch.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
