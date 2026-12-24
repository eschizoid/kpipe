package io.github.eschizoid.kpipe.benchmarks;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.github.eschizoid.kpipe.consumer.KafkaOffsetManager;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/// JMH benchmark for the `KafkaOffsetManager` hot path — `trackOffset` + `markOffsetProcessed`.
///
/// ### What it measures
///
/// Per-record cost of the two `OffsetManager` calls that fire on every Kafka record, on one thread
/// and with every record finished before the next is tracked. Contention between workers is not in
/// it; `ConsumerLoopBenchmark` measures that.
///
/// The bench drives the public `KafkaOffsetManager` API directly with synthetic `ConsumerRecord`
/// instances (no Kafka, no MockConsumer poll loop, no SerDe). `@Setup` tracks one record per
/// partition, so the state each partition keeps is created before the measurement.
///
/// ### Parameters
///
/// - `partitions ∈ {8}` — a small assignment. Finding a record's partition takes the same time for
///   any number of them.
///
/// ### Companion profilers
///
/// Run with `-prof gc` to see the allocation-rate drop directly:
///
/// ```bash
/// ./gradlew :benchmarks:jmh \
///   -Pjmh.includes='OffsetManagerBoxingBenchmark' \
///   -Pjmh.profilers='gc'
/// ```
///
/// The `gc.alloc.rate.norm` column (bytes allocated per op) is the primary signal: a record costs
/// one small object, the mark.
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 3, timeUnit = TimeUnit.SECONDS)
@Fork(1)
public class OffsetManagerBoxingBenchmark {

  private static final String TOPIC = "kpipe-offsetmgr-bench";

  /// Records driven through the manager per `@Benchmark` invocation. Sized to amortize the
  /// JMH per-invocation overhead while keeping the bench cell short enough that JIT/GC noise
  /// stays bounded. Each record exercises both `trackOffset` and `markOffsetProcessed`.
  private static final int RECORDS_PER_INVOCATION = 10_000;

  private static final byte[] PAYLOAD = "v".getBytes();

  @Param({ "8" })
  public int partitions;

  private KafkaOffsetManager offsetManager;
  private MockConsumer<byte[], byte[]> mockConsumer;
  private ConsumerRecord<byte[], byte[]>[] records;

  @Setup(Level.Trial)
  @SuppressWarnings("unchecked")
  public void setup() {
    mockConsumer = new MockConsumer<>("earliest");
    final var assignment = new ArrayList<TopicPartition>(partitions);
    for (var p = 0; p < partitions; p++) assignment.add(new TopicPartition(TOPIC, p));
    mockConsumer.assign(assignment);
    final var beginningOffsets = new HashMap<TopicPartition, Long>();
    for (final var tp : assignment) beginningOffsets.put(tp, 0L);
    mockConsumer.updateBeginningOffsets(beginningOffsets);

    offsetManager = KafkaOffsetManager.builder(mockConsumer)
      .withCommitExecutor(offsets -> new CompletableFuture<>())
      .build();
    offsetManager.start();

    // Pre-build the synthetic record set so the bench loop does no allocation outside the
    // manager — only the calls themselves are on the timed path.
    records = (ConsumerRecord<byte[], byte[]>[]) new ConsumerRecord<?, ?>[RECORDS_PER_INVOCATION];
    for (var i = 0; i < RECORDS_PER_INVOCATION; i++) {
      records[i] = new ConsumerRecord<>(TOPIC, i % partitions, i, ("k-" + i).getBytes(UTF_8), PAYLOAD);
    }

    // Creates the state of each partition.
    for (var p = 0; p < partitions; p++) {
      offsetManager.trackOffset(new ConsumerRecord<>(TOPIC, p, -1L, "warmup".getBytes(UTF_8), PAYLOAD));
      offsetManager.markOffsetProcessed(new ConsumerRecord<>(TOPIC, p, -1L, "warmup".getBytes(UTF_8), PAYLOAD));
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    if (offsetManager != null) offsetManager.close();
    if (mockConsumer != null) mockConsumer.close();
  }

  /// Drives `trackOffset` then `markOffsetProcessed` for each pre-built `ConsumerRecord`. The
  /// `@OperationsPerInvocation` count is `RECORDS_PER_INVOCATION` so the reported throughput
  /// is in records/sec rather than invocations/sec.
  @Benchmark
  @OperationsPerInvocation(RECORDS_PER_INVOCATION)
  public void trackAndMark() {
    final var rs = records;
    final var mgr = offsetManager;
    for (var i = 0; i < rs.length; i++) {
      final var r = rs[i];
      mgr.trackOffset(r);
      mgr.markOffsetProcessed(r);
    }
  }
}
