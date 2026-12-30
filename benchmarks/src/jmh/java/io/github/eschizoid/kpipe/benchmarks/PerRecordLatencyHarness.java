package io.github.eschizoid.kpipe.benchmarks;

import bz.stub.parallelconsumer.ParallelConsumerOptions;
import bz.stub.parallelconsumer.ParallelStreamProcessor;
import io.github.eschizoid.kpipe.consumer.KPipeConsumer;
import io.github.eschizoid.kpipe.consumer.ProcessingMode;
import io.github.eschizoid.kpipe.pipeline.MessageFormat;
import io.github.eschizoid.kpipe.pipeline.Pipeline;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.OptionalDouble;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/// Measures how long each single record takes, from the moment it should have been sent until its
/// work is done. [ParallelProcessingLatencyBenchmark] times whole batches instead.
///
/// It is not a JMH benchmark because JMH samples the duration of a method call, and here one
/// sample is a pair of timestamps per record. Every sample is kept and sorted once, so the
/// percentiles are exact.
///
/// **One run** measures every arm under every load. All share one broker. Each measurement has a
/// JVM of its own, so none starts with code another one has compiled, and the order is random. A
/// run gives one value per percentile, so error bars need several runs, best on several machines:
/// the Latency workflow makes them and `benchmarks/graphs/summarize_latency.py` puts them together.
///
/// **One measurement** creates a topic, starts the consumer and sends records at the load's rate,
/// first to warm up and then to measure.
///
/// - Records arrive at random moments, as independent senders would produce them. Evenly spaced
///   records hardly ever wait for each other, which hides what the processing modes differ in.
///   Arrivals and keys come from the run's seed, so every arm gets the same ones.
/// - A record carries the time it should have been sent. When the producer falls behind, the delay
///   counts as latency.
/// - The producer and the consumer run in one JVM, because `System.nanoTime()` values of two JVMs
///   cannot be compared.
/// - The work is a wait, like a call to a database or a service. It uses no CPU.
/// - An arm with more than a second of records still to process after the warm-up or at the end
///   cannot keep up with the load. It has no percentiles, since they would describe how long the
///   run was, but the rate it processed records at. An arm that is only slightly too slow passes
///   this check. The medians of the two halves of the measurement then differ.
///
/// Run it with `./gradlew :benchmarks:perRecordLatency`. It needs Docker. These properties are
/// optional: `-Platency.arms=<names of [Arm]>`, `-Platency.loads=<rate:workMicros:keys,...>`,
/// `-Platency.warmupSeconds`, `-Platency.measuredSeconds`, `-Platency.seed` and
/// `-Platency.output=<path>`.
public final class PerRecordLatencyHarness {

  /// Matches the payload size of the throughput suite: the time stamp, the phase, the number of the
  /// record in its phase and padding.
  private static final int PAYLOAD_BYTES = 50;

  private static final byte PHASE_WARMUP = 0;
  private static final byte PHASE_MEASURED = 1;

  /// How long the records left at the end of a phase may take, and how long a JVM may take to start
  /// and to close its consumer.
  private static final Duration GRACE = Duration.ofMinutes(2);

  /// An arm that has records left and finishes none of them for this long has stopped.
  private static final Duration ALIVE = Duration.ofSeconds(5);

  private PerRecordLatencyHarness() {}

  /// Without arguments it runs everything. With arguments it is one measurement.
  public static void main(final String[] args) throws Exception {
    if (args.length > 0) {
      Measurement.parse(args).run();
      return;
    }
    final var config = Config.fromSystemProperties();
    System.out.println("Per-record latency: " + config);
    final var results = new ArrayList<String>();
    try (final var backend = new ParallelProcessingBenchmarkInfrastructure.EmbeddedKafkaBackend()) {
      backend.start();
      final var bootstrap = backend.getClientProperties().getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);
      for (final var measurement : config.measurements(bootstrap)) results.add(measurement.runInOwnJvm());
    }
    writeJson(results, config);
  }

  /// One arm under one load.
  private record Measurement(
    String bootstrap,
    Arm arm,
    Load load,
    int warmupSeconds,
    int measuredSeconds,
    long seed,
    Path output
  ) {
    static Measurement parse(final String[] args) {
      return new Measurement(
        args[0],
        Arm.valueOf(args[1]),
        Load.parse(args[2]),
        Integer.parseInt(args[3]),
        Integer.parseInt(args[4]),
        Long.parseLong(args[5]),
        Path.of(args[6])
      );
    }

    /// Starts a JVM for this measurement and returns the JSON it wrote.
    String runInOwnJvm() throws IOException, InterruptedException {
      final var process = new ProcessBuilder(
        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-cp",
        System.getProperty("java.class.path"),
        PerRecordLatencyHarness.class.getName(),
        bootstrap,
        arm.name(),
        load.toString(),
        Integer.toString(warmupSeconds),
        Integer.toString(measuredSeconds),
        Long.toString(seed),
        output.toString()
      )
        .inheritIO()
        .start();
      final var limit = Duration.ofSeconds(warmupSeconds + measuredSeconds).plus(GRACE.multipliedBy(3));
      if (!process.waitFor(limit)) {
        process.destroyForcibly();
        throw new IllegalStateException("%s under %s did not end within %s".formatted(arm, load, limit));
      }
      if (process.exitValue() != 0) {
        throw new IllegalStateException("%s under %s ended with %d".formatted(arm, load, process.exitValue()));
      }
      return Files.readString(output);
    }

    void run() throws Exception {
      final var topic = "latency-" + UUID.randomUUID();
      createTopic(bootstrap, topic);
      final var warmupRecords = warmupSeconds * load.ratePerSecond();
      final var measuredRecords = measuredSeconds * load.ratePerSecond();
      final var recorder = new LatencyRecorder(measuredRecords);
      final Consumer<byte[]> sink = value -> {
        ParallelProcessingBenchmarkInfrastructure.simulateWork(load.workMicros());
        recorder.observe(value);
      };
      final var random = new Random(seed);
      final double processedPerSecond;
      try (
        final var ignored = startArm(arm, topic, bootstrap, sink);
        final var producer = new KafkaProducer<byte[], byte[]>(producerProps(bootstrap))
      ) {
        final var warmup = produce(producer, topic, warmupRecords, PHASE_WARMUP, random, recorder::warmupCount);
        processedPerSecond = warmup.isPresent()
          ? warmup.getAsDouble()
          : produce(producer, topic, measuredRecords, PHASE_MEASURED, random, recorder::measuredCount).orElse(0);
      }
      final var result =
        processedPerSecond == 0
          ? recorder.toJson()
          : String.format(Locale.ROOT, "\"keptUp\": false, \"processedPerSecond\": %.1f", processedPerSecond);
      final var json = "{\"arm\": \"%s\", \"ratePerSecond\": %d, \"workMicros\": %d, \"keys\": %d, %s}".formatted(
        arm,
        load.ratePerSecond(),
        load.workMicros(),
        load.keys(),
        result
      );
      System.out.println(json);
      Files.writeString(output, json);
    }

    /// Sends `count` records and waits until all are processed. When more than a second of records
    /// is left after the last one was sent, it does not wait. It then returns how many records the
    /// arm processed per second while the second half was sent, or throws when the arm has stopped.
    private OptionalDouble produce(
      final KafkaProducer<byte[], byte[]> producer,
      final String topic,
      final int count,
      final byte phase,
      final Random random,
      final IntSupplier processed
    ) throws InterruptedException {
      final var keys = IntStream.range(0, load.keys())
        .mapToObj(key -> Integer.toString(key).getBytes(StandardCharsets.UTF_8))
        .toArray(byte[][]::new);
      final var meanGapNanos = (double) TimeUnit.SECONDS.toNanos(1) / load.ratePerSecond();
      final var start = System.nanoTime();
      var sinceStart = 0.0;
      var halfAt = start;
      var processedAtHalf = 0;
      for (var i = 0; i < count; i++) {
        if (i == count / 2) {
          halfAt = System.nanoTime();
          processedAtHalf = processed.getAsInt();
        }
        sinceStart += meanGapNanos * random.nextExponential();
        final var intended = start + (long) sinceStart;
        for (var now = System.nanoTime(); now < intended; now = System.nanoTime()) LockSupport.parkNanos(
          intended - now
        );
        final var payload = new byte[PAYLOAD_BYTES];
        ByteBuffer.wrap(payload).putLong(intended).put(phase).putInt(i);
        producer.send(new ProducerRecord<>(topic, keys[random.nextInt(keys.length)], payload));
      }
      producer.flush();
      final var processedInTime = processed.getAsInt();
      if (count - processedInTime > load.ratePerSecond()) {
        final var perSecond = ((processedInTime - processedAtHalf) * 1e9) / (System.nanoTime() - halfAt);
        Thread.sleep(ALIVE);
        if (processed.getAsInt() == processedInTime) {
          throw new IllegalStateException("%s under %s stopped processing".formatted(arm, load));
        }
        return OptionalDouble.of(perSecond);
      }
      final var deadline = System.nanoTime() + GRACE.toNanos();
      while (processed.getAsInt() < count) {
        if (System.nanoTime() >= deadline) throw new IllegalStateException(
          "%s under %s processed %d of %d records".formatted(arm, load, processed.getAsInt(), count)
        );
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
      }
      return OptionalDouble.empty();
    }
  }

  private static AutoCloseable startArm(
    final Arm arm,
    final String topic,
    final String bootstrap,
    final Consumer<byte[]> sink
  ) {
    return switch (arm) {
      case kpipeSequential -> startKpipe(topic, bootstrap, ProcessingMode.SEQUENTIAL, sink);
      case kpipeParallel -> startKpipe(topic, bootstrap, ProcessingMode.PARALLEL, sink);
      case kpipeKeyOrdered -> startKpipe(topic, bootstrap, ProcessingMode.KEY_ORDERED, sink);
      case parallelConsumerUnordered -> startParallelConsumer(topic, bootstrap, sink);
      case rawVirtualThreads -> startRaw(topic, bootstrap, sink);
    };
  }

  private static AutoCloseable startKpipe(
    final String topic,
    final String bootstrap,
    final ProcessingMode mode,
    final Consumer<byte[]> sink
  ) {
    final var pipeline = Pipeline.from(MessageFormat.bytes())
      .pipe(bytes -> {
        sink.accept(bytes);
        return bytes;
      })
      .build();
    final var consumer = KPipeConsumer.builder()
      .withProperties(consumerProps(bootstrap, "latency-kpipe"))
      .withTopic(topic)
      .withPipeline(pipeline)
      .withProcessingMode(mode)
      .build();
    consumer.start();
    return consumer::close;
  }

  private static AutoCloseable startParallelConsumer(
    final String topic,
    final String bootstrap,
    final Consumer<byte[]> sink
  ) {
    final var kafkaConsumer = new KafkaConsumer<byte[], byte[]>(consumerProps(bootstrap, "latency-parallel-consumer"));
    final var processor = ParallelStreamProcessor.createEosStreamProcessor(
      ParallelConsumerOptions.<byte[], byte[]>builder()
        .ordering(ParallelConsumerOptions.ProcessingOrder.UNORDERED)
        .maxConcurrency(ParallelProcessingBenchmarkInfrastructure.PARALLEL_CONSUMER_MAX_CONCURRENCY)
        .ignoreReflectiveAccessExceptionsForAutoCommitDisabledCheck(true)
        .consumer(kafkaConsumer)
        .build()
    );
    processor.subscribe(Collections.singletonList(topic));
    processor.poll(context -> sink.accept(context.value()));
    return () -> {
      processor.closeDontDrainFirst(Duration.ofSeconds(5));
      kafkaConsumer.close();
    };
  }

  private static AutoCloseable startRaw(final String topic, final String bootstrap, final Consumer<byte[]> sink) {
    final var kafkaConsumer = new KafkaConsumer<byte[], byte[]>(consumerProps(bootstrap, "latency-raw"));
    kafkaConsumer.subscribe(Collections.singletonList(topic));
    final var executor = Executors.newVirtualThreadPerTaskExecutor();
    final var running = new AtomicBoolean(true);
    final var pollLoop = Thread.ofPlatform()
      .daemon()
      .start(() -> {
        while (running.get()) {
          final var records = kafkaConsumer.poll(Duration.ofMillis(100));
          for (final var record : records) {
            executor.submit(() -> sink.accept(record.value()));
          }
        }
      });
    return () -> {
      ParallelProcessingBenchmarkInfrastructure.stopPollLoopAndExecutor(running, pollLoop, executor);
      kafkaConsumer.close();
    };
  }

  private static void createTopic(final String bootstrap, final String topic) {
    final var props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    try (final var admin = Admin.create(props)) {
      admin
        .createTopics(
          Collections.singletonList(
            new NewTopic(topic, ParallelProcessingBenchmarkInfrastructure.TOPIC_PARTITIONS, (short) 1)
          )
        )
        .all()
        .get();
    } catch (final Exception e) {
      throw new IllegalStateException("Unable to create latency topic " + topic, e);
    }
  }

  private static Properties consumerProps(final String bootstrap, final String groupPrefix) {
    final var props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "%s-%s".formatted(groupPrefix, UUID.randomUUID()));
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    return props;
  }

  /// `linger.ms=0`, so that the producer does not hold records back to fill a batch.
  private static Properties producerProps(final String bootstrap) {
    final var props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    props.put(ProducerConfig.LINGER_MS_CONFIG, "0");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
    props.put(ProducerConfig.ACKS_CONFIG, "1");
    return props;
  }

  /// Keeps the latency of every measured record, in the order they were sent. Sinks call [#observe]
  /// from many threads. A record that arrives twice counts once, with its first latency.
  private static final class LatencyRecorder {

    private final AtomicLongArray samples;
    private final AtomicInteger measured = new AtomicInteger();
    private final AtomicInteger warmedUp = new AtomicInteger();

    LatencyRecorder(final int measuredRecords) {
      samples = new AtomicLongArray(measuredRecords);
    }

    void observe(final byte[] payload) {
      final var now = System.nanoTime();
      final var buffer = ByteBuffer.wrap(payload);
      final var latency = now - buffer.getLong();
      if (buffer.get() == PHASE_WARMUP) warmedUp.incrementAndGet();
      else if (samples.compareAndSet(buffer.getInt(), 0, latency)) measured.incrementAndGet();
    }

    int warmupCount() {
      return warmedUp.get();
    }

    int measuredCount() {
      return measured.get();
    }

    /// The medians of the two halves show whether the consumer was still getting faster.
    String toJson() {
      final var inOrder = IntStream.range(0, samples.length()).mapToLong(samples::get).toArray();
      final var half = inOrder.length / 2;
      final var firstHalf = sorted(Arrays.copyOfRange(inOrder, 0, half));
      final var secondHalf = sorted(Arrays.copyOfRange(inOrder, half, inOrder.length));
      final var all = sorted(inOrder);
      return String.format(
        Locale.ROOT,
        "\"keptUp\": true, \"samples\": %d, \"mean\": %.0f, \"p50\": %d, \"p95\": %d, \"p99\": %d, " +
          "\"p999\": %d, \"max\": %d, \"p50FirstHalf\": %d, \"p50SecondHalf\": %d",
        all.length,
        Arrays.stream(all).average().orElseThrow(),
        percentile(all, 0.50),
        percentile(all, 0.95),
        percentile(all, 0.99),
        percentile(all, 0.999),
        all[all.length - 1],
        percentile(firstHalf, 0.50),
        percentile(secondHalf, 0.50)
      );
    }

    private static long[] sorted(final long[] values) {
      Arrays.sort(values);
      return values;
    }

    /// The nearest-rank percentile.
    private static long percentile(final long[] sorted, final double quantile) {
      return sorted[Math.max(0, (int) Math.ceil(quantile * sorted.length) - 1)];
    }
  }

  private enum Arm {
    kpipeSequential,
    kpipeParallel,
    kpipeKeyOrdered,
    parallelConsumerUnordered,
    rawVirtualThreads,
  }

  /// How many records arrive each second, how long each one's work takes and how many keys share
  /// them.
  private record Load(int ratePerSecond, int workMicros, int keys) {
    static Load parse(final String text) {
      final var parts = text.split(":");
      if (parts.length != 3) throw new IllegalArgumentException("a load is rate:workMicros:keys, not " + text);
      return new Load(Integer.parseInt(parts[0]), Integer.parseInt(parts[1]), Integer.parseInt(parts[2]));
    }

    @Override
    public String toString() {
      return "%d:%d:%d".formatted(ratePerSecond, workMicros, keys);
    }
  }

  private static void writeJson(final List<String> results, final Config config) throws IOException {
    final var json = """
      {
        "harness": "PerRecordLatencyHarness",
        "timestamp": "%s",
        "commit": "%s",
        "jdk": "%s",
        "cpus": %d,
        "warmupSeconds": %d,
        "measuredSeconds": %d,
        "seed": %d,
        "latencyUnit": "nanoseconds",
        "results": [
      %s
        ]
      }
      """.formatted(
        Instant.now(),
        System.getenv().getOrDefault("GITHUB_SHA", "local"),
        System.getProperty("java.vm.version"),
        Runtime.getRuntime().availableProcessors(),
        config.warmupSeconds(),
        config.measuredSeconds(),
        config.seed(),
        results.stream().map("    "::concat).collect(Collectors.joining(",\n"))
      );
    Files.createDirectories(config.output().toAbsolutePath().getParent());
    Files.writeString(config.output(), json);
    System.out.println("JSON written to " + config.output().toAbsolutePath());
  }

  private record Config(
    List<Arm> arms,
    List<Load> loads,
    int warmupSeconds,
    int measuredSeconds,
    long seed,
    Path output
  ) {
    static Config fromSystemProperties() {
      return new Config(
        list("latency.arms", "kpipeSequential,kpipeParallel,kpipeKeyOrdered,rawVirtualThreads")
          .map(Arm::valueOf)
          .toList(),
        list("latency.loads", "500:0:1000,500:1000:1000,500:10000:1000,500:10000:10").map(Load::parse).toList(),
        Integer.parseInt(System.getProperty("latency.warmupSeconds", "60")),
        Integer.parseInt(System.getProperty("latency.measuredSeconds", "60")),
        Long.parseLong(System.getProperty("latency.seed", "1")),
        Path.of(System.getProperty("latency.output", "build/results/per-record-latency/results.json"))
      );
    }

    private static Stream<String> list(final String property, final String fallback) {
      return Arrays.stream(System.getProperty(property, fallback).split(",")).map(String::trim);
    }

    List<Measurement> measurements(final String bootstrap) throws IOException {
      final var result = Files.createTempFile("latency", ".json");
      final var measurements = loads
        .stream()
        .flatMap(load ->
          arms.stream().map(arm -> new Measurement(bootstrap, arm, load, warmupSeconds, measuredSeconds, seed, result))
        )
        .collect(Collectors.toCollection(ArrayList::new));
      Collections.shuffle(measurements, new Random(seed));
      return measurements;
    }
  }
}
