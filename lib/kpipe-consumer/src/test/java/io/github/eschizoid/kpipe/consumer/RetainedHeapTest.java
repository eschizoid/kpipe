package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import io.github.eschizoid.kpipe.pipeline.Pipeline;
import io.github.eschizoid.kpipe.sink.BatchPolicy;
import io.github.eschizoid.kpipe.sink.BatchSink;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/// The heap a consumer holds per record and per key, with empty values, so the payload comes on
/// top. `docs/RUNBOOK.md` publishes each limit asserted here as its sizing figure; change them
/// together.
class RetainedHeapTest {

  private static final String TOPIC = "heap";
  private static final int COUNT = 20_000;

  private static final long BYTES_PER_PARALLEL_RECORD = 8_192;
  private static final long BYTES_PER_KEY_ORDERED_RECORD = 8_192;
  private static final long BYTES_PER_IDLE_KEY = 512;
  private static final long BYTES_PER_BUFFERED_RECORD = 512;

  /// Without an explicit collection the measurement counts garbage.
  @BeforeAll
  static void explicitCollectionsMustWork() {
    final var arguments = ManagementFactory.getRuntimeMXBean().getInputArguments();
    assumeFalse(arguments.contains("-XX:+DisableExplicitGC"), "System.gc() does nothing on this JVM");
  }

  @Test
  void aParallelRecordInFlight() throws Exception {
    assertInFlight(ProcessingMode.PARALLEL, BYTES_PER_PARALLEL_RECORD);
  }

  @Test
  void aKeyOrderedRecordInFlightOnItsOwnKey() throws Exception {
    assertInFlight(ProcessingMode.KEY_ORDERED, BYTES_PER_KEY_ORDERED_RECORD);
  }

  @Test
  void anIdleKeyInKeyOrderedMode() throws Exception {
    try (final var consumer = perRecord(ProcessingMode.KEY_ORDERED, TestPipelines.identity())) {
      final var before = usedHeap();
      consumer.processRecords(records());
      TestAwaits.pollUntil(() -> consumer.metrics().inFlight() == 0, Duration.ofSeconds(30), "every key idle");

      assertWithin(BYTES_PER_IDLE_KEY, before, "idle key");
      assertEquals(COUNT, consumer.metrics().records().processed());
    }
  }

  @Test
  void aRecordBufferedForABatch() throws Exception {
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(props())
        .withBatchPipeline(
          TOPIC,
          TestPipelines.identity(),
          BatchSink.ofVoid(_ -> {}),
          new BatchPolicy(COUNT + 1, Duration.ofHours(1))
        )
        .withProcessingMode(ProcessingMode.SEQUENTIAL)
        .withConsumer(() -> new MockConsumer<>("earliest"))
        .build()
    ) {
      final var before = usedHeap();
      consumer.processRecords(records());

      assertWithin(BYTES_PER_BUFFERED_RECORD, before, "buffered record");
      assertEquals(COUNT, consumer.metrics().inFlight());
    }
  }

  private static void assertInFlight(final ProcessingMode mode, final long limit) throws Exception {
    final var started = new CountDownLatch(COUNT);
    final var release = new CountDownLatch(1);
    final var blocking = TestPipelines.sideEffect(value -> {
      started.countDown();
      try {
        release.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return value;
    });
    try (final var consumer = perRecord(mode, blocking)) {
      try {
        final var before = usedHeap();
        consumer.processRecords(records());
        started.await();

        assertWithin(limit, before, mode + " record in flight");
        assertEquals(COUNT, consumer.metrics().inFlight());
      } finally {
        release.countDown();
      }
    }
  }

  private static void assertWithin(final long limit, final long before, final String what) {
    final var perItem = (usedHeap() - before) / COUNT;
    System.out.printf("retained heap per %s: %d bytes%n", what, perItem);
    assertTrue(perItem > 0, () -> what + " retained nothing, so the measurement is wrong: " + perItem);
    assertTrue(perItem <= limit, () -> what + " retains " + perItem + " bytes, over the published " + limit);
  }

  private static KPipeConsumer perRecord(final ProcessingMode mode, final Pipeline<byte[]> pipeline) {
    return KPipeConsumer.builder()
      .withProperties(props())
      .withTopic(TOPIC)
      .withPipeline(pipeline)
      .withProcessingMode(mode)
      .withKeyOrderedMaxKeys(COUNT)
      .withConsumer(() -> new MockConsumer<>("earliest"))
      .build();
  }

  /// One record per key, built inside the measured region because a record in flight keeps its
  /// `ConsumerRecord` alive.
  private static ConsumerRecords<byte[], byte[]> records() {
    final var partition = new TopicPartition(TOPIC, 0);
    final var records = new ArrayList<ConsumerRecord<byte[], byte[]>>(COUNT);
    for (int i = 0; i < COUNT; i++) {
      records.add(new ConsumerRecord<>(TOPIC, 0, i, ("key-" + i).getBytes(UTF_8), new byte[0]));
    }
    return new ConsumerRecords<>(Map.of(partition, List.copyOf(records)), Map.of());
  }

  /// Used heap after collection, taken once two collections in a row agree to within 1%.
  private static long usedHeap() {
    final LongSupplier collected = () -> {
      System.gc();
      return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    };
    var previous = collected.getAsLong();
    for (int i = 0; i < 10; i++) {
      final var current = collected.getAsLong();
      if (Math.abs(current - previous) <= previous / 100) return current;
      previous = current;
    }
    return previous;
  }

  private static Properties props() {
    final var p = new Properties();
    p.put("bootstrap.servers", "localhost:9092");
    p.put("group.id", "heap");
    p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    return p;
  }
}
