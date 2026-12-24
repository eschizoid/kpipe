package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.sun.management.HotSpotDiagnosticMXBean;
import com.sun.management.UnixOperatingSystemMXBean;
import io.github.eschizoid.kpipe.pipeline.MessageFormat;
import io.github.eschizoid.kpipe.pipeline.Pipeline;
import io.github.eschizoid.kpipe.record.RecordContext;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;
import java.util.function.ToDoubleFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/// Runs one consumer for hours against a real broker and fails when something it holds keeps
/// growing, or when a record was never processed.
///
/// The load has what makes state pile up: keys that never come back, records that are slow, that
/// need a retry or that go to the dead-letter topic, and a second member that joins the group and
/// leaves it again, so that partitions move and a whole consumer is started and closed each time.
///
/// It samples on an interval, right after a garbage collection, so the heap figure is what is held
/// and not what was used. The first quarter of the samples is warm-up. Of the rest, the median of
/// the last third is compared with the median of the first third: a leak moves it, a spike does
/// not.
///
/// Run it with `./gradlew :lib:kpipe-consumer:soak -Psoak.mode=KEY_ORDERED -Psoak.minutes=330`.
/// With `-Psoak.leak=heap` or `-Psoak.leak=threads` the harness leaks on purpose and has to fail.
public final class SoakHarness {

  private static final String KAFKA_VERSION = System.getProperty("kafkaVersion", "4.3.0");
  private static final String TOPIC = "soak";
  private static final String DEAD_LETTERS = "soak-dlq";
  private static final int PARTITIONS = 6;
  private static final Duration MEMBER_EVERY = Duration.ofSeconds(Integer.getInteger("soak.memberEverySeconds", 300));
  private static final Duration MEMBER_STAYS = MEMBER_EVERY.dividedBy(5);
  private static final Duration DRAIN = Duration.ofMinutes(5);

  /// Fails on purpose, on the first attempt or on each one.
  private static final class PlannedFailure extends RuntimeException {

    PlannedFailure(final String message) {
      super(message, null, false, false);
    }
  }

  private record Config(
    ProcessingMode mode,
    Duration length,
    int ratePerSecond,
    Duration sample,
    String leak,
    Path out
  ) {
    static Config fromSystemProperties() {
      final var minutes = Long.getLong("soak.minutes", 330);
      return new Config(
        ProcessingMode.valueOf(System.getProperty("soak.mode", "PARALLEL")),
        Duration.ofMinutes(minutes),
        Integer.getInteger("soak.ratePerSecond", 2_000),
        // At least a hundred samples, and at most one a minute.
        Duration.ofSeconds(Math.min(60, Math.max(5, (minutes * 60) / 100))),
        System.getProperty("soak.leak", "none"),
        Path.of(System.getProperty("soak.output", "build/soak"))
      );
    }
  }

  private record Sample(
    long seconds,
    double heapMb,
    long threads,
    long virtualThreads,
    long openFiles,
    long trackedKeys,
    long inFlight,
    long processed,
    long failed,
    long lag
  ) {
    static final String HEADER =
      "seconds,heap_mb,threads,virtual_threads,open_files,tracked_keys,in_flight,processed,failed,lag";

    String csv() {
      return "%d,%.2f,%d,%d,%d,%d,%d,%d,%d,%d".formatted(
        seconds,
        heapMb,
        threads,
        virtualThreads,
        openFiles,
        trackedKeys,
        inFlight,
        processed,
        failed,
        lag
      );
    }
  }

  /// A figure that has to stay flat, and how much its median may move.
  private record Limit(String name, ToDoubleFunction<Sample> figure, double allowedGrowth) {}

  private static final List<Limit> LIMITS = List.of(
    new Limit("heap after GC, MB", Sample::heapMb, 8),
    new Limit("platform threads", Sample::threads, 3),
    new Limit("virtual threads", Sample::virtualThreads, 100),
    new Limit("open files", Sample::openFiles, 10)
  );

  private final Config config;
  private final String brokers;
  /// One bit per offset and partition, allocated up front so that it does not look like a leak.
  private final AtomicLongArray[] done;
  private final Queue<Object> leaked = new ConcurrentLinkedQueue<>();
  private volatile boolean producing = true;

  private SoakHarness(final Config config, final String brokers) {
    this.config = config;
    this.brokers = brokers;
    // Keys spread over the partitions, but not evenly.
    final var perPartition = (2 * config.length().toSeconds() * config.ratePerSecond()) / PARTITIONS + 100_000;
    this.done = IntStream.range(0, PARTITIONS)
      .mapToObj(_ -> new AtomicLongArray((int) (perPartition / Long.SIZE) + 1))
      .toArray(AtomicLongArray[]::new);
  }

  public static void main(final String[] args) throws Exception {
    if (runsOnGraalCompiler()) {
      System.out.println(
        "SKIPPED: the GraalVM compiler can give a virtual thread the ScopedValue of another one, so this run would " +
          "report records as lost that were processed. Use another JDK or -XX:-UseJVMCICompiler. See " +
          "https://github.com/oracle/graal/issues/14501"
      );
      return;
    }
    final var config = Config.fromSystemProperties();
    System.out.println("Soak: " + config);
    var passed = false;
    try (
      final var kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:" + KAFKA_VERSION))
        // Old segments go away within minutes, so the disk does not fill up.
        .withEnv("KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS", "60000")
        .withStartupAttempts(3)
    ) {
      kafka.start();
      passed = new SoakHarness(config, kafka.getBootstrapServers()).run();
    } catch (final Throwable e) {
      e.printStackTrace();
    } finally {
      // Also ends whatever a failed run left behind.
      System.exit(passed ? 0 : 1);
    }
  }

  /// Whether GraalVM's compiler compiles this JVM's code. Other JDKs do not have the option.
  private static boolean runsOnGraalCompiler() {
    try {
      final var options = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
      return Boolean.parseBoolean(options.getVMOption("UseJVMCICompiler").getValue());
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }

  private boolean run() throws Exception {
    createTopics();
    Files.createDirectories(config.out());
    final var samples = new ArrayList<Sample>();
    final var producer = Thread.ofPlatform().daemon().name("soak-producer").start(this::produce);
    final long missing;
    try (
      final var consumer = consumer();
      final var csv = Files.newBufferedWriter(config.out().resolve("samples.csv"))
    ) {
      consumer.start();
      final var visitor = Thread.ofPlatform().daemon().name("soak-visitor").start(this::comeAndGo);
      csv.write(Sample.HEADER + "\n");
      final var started = System.nanoTime();
      while (System.nanoTime() - started < config.length().toNanos()) {
        TimeUnit.NANOSECONDS.sleep(config.sample().toNanos());
        if (config.leak().equals("threads")) leakThread();
        final var sample = sample(consumer, started);
        samples.add(sample);
        csv.write(sample.csv() + "\n");
        csv.flush();
        if (samples.size() % 10 == 0) System.out.println(sample);
        if (!consumer.health().running()) throw new IllegalStateException("the consumer stopped: " + consumer.health());
      }
      producing = false;
      producer.join();
      visitor.interrupt();
      visitor.join();
      missing = awaitAllDone();
      if (missing > 0) System.out.println("After the wait: " + consumer.health() + " " + consumer.metrics());
    }
    return report(samples, missing);
  }

  // ─────────────────────────── Load ─────────────────────────────────────────

  private void produce() {
    final var props = clientProperties();
    props.put("linger.ms", "5");
    try (final var producer = new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
      final var random = ThreadLocalRandom.current();
      final var started = System.nanoTime();
      for (long sent = 0; producing; sent++) {
        final var due = started + (sent * TimeUnit.SECONDS.toNanos(1)) / config.ratePerSecond();
        while (System.nanoTime() < due) LockSupport.parkNanos(1_000_000);
        // A window of keys that moves on: each key is used about ten times and never again.
        final var key = "key-" + (sent / 10 + random.nextInt(5_000));
        final var value = "value-" + sent;
        producer.send(new ProducerRecord<>(TOPIC, key.getBytes(UTF_8), value.getBytes(UTF_8)));
      }
    }
  }

  private KPipeConsumer consumer() {
    final var props = clientProperties();
    props.put("group.id", TOPIC);
    props.put("auto.offset.reset", "earliest");
    props.put("key.deserializer", ByteArrayDeserializer.class.getName());
    props.put("value.deserializer", ByteArrayDeserializer.class.getName());
    final var attempts = ThreadLocal.<Integer>withInitial(() -> 0);
    return KPipeConsumer.builder()
      .withProperties(props)
      .withTopic(TOPIC)
      .withProcessingMode(config.mode())
      .withRetry(1, Duration.ofMillis(1))
      .withDeadLetterTopic(DEAD_LETTERS)
      .withCircuitBreaker(new CircuitBreakerController(0.9, 1_000, Duration.ofSeconds(5)))
      .withCommitInterval(Duration.ofSeconds(5))
      .withErrorHandler(error -> finished(error.record().partition(), error.record().offset()))
      .withPipeline(
        Pipeline.from(MessageFormat.bytes())
          .toSink(_ -> {
            final var record = RecordContext.current();
            final var offset = record.offset();
            if (offset % 5_000 == 11) throw new PlannedFailure("goes to the dead-letter topic");
            if (offset % 1_000 == 7) {
              // Both attempts of a record run on the same thread.
              attempts.set(attempts.get() + 1);
              if (attempts.get() == 1) throw new PlannedFailure("needs a retry");
              attempts.remove();
            }
            if (offset % 997 == 0) sleep(Duration.ofMillis(20));
            if (config.leak().equals("heap")) leaked.add(new byte[64]);
            finished(record.partition(), offset);
          })
          .build()
      )
      .build();
  }

  /// A second member that joins the group for a while, again and again.
  private void comeAndGo() {
    try {
      while (true) {
        Thread.sleep(MEMBER_EVERY);
        try (final var member = consumer()) {
          member.start();
          Thread.sleep(MEMBER_STAYS);
        }
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void finished(final int partition, final long offset) {
    done[partition].getAndUpdate((int) (offset / Long.SIZE), bits -> bits | (1L << (offset % Long.SIZE)));
  }

  private boolean isFinished(final int partition, final long offset) {
    return (done[partition].get((int) (offset / Long.SIZE)) & (1L << (offset % Long.SIZE))) != 0;
  }

  private void leakThread() {
    Thread.ofPlatform().daemon().name("leaked").start(LockSupport::park);
  }

  private static void sleep(final Duration duration) {
    try {
      Thread.sleep(duration);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted", e);
    }
  }

  // ─────────────────────────── Measurements ─────────────────────────────────

  private Sample sample(final KPipeConsumer consumer, final long started) throws IOException {
    final var metrics = consumer.metrics();
    System.gc();
    return new Sample(
      TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started),
      ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed() / (1024.0 * 1024.0),
      ManagementFactory.getThreadMXBean().getThreadCount(),
      virtualThreads(),
      ManagementFactory.getPlatformMXBean(UnixOperatingSystemMXBean.class).getOpenFileDescriptorCount(),
      consumer.topKeyQueueDepths(Integer.MAX_VALUE).size(),
      metrics.inFlight(),
      metrics.records().processed(),
      metrics.records().failed(),
      metrics.lagByTopic().getOrDefault(TOPIC, -1L)
    );
  }

  private long virtualThreads() throws IOException {
    final var dump = config.out().toAbsolutePath().resolve("threads.txt");
    Files.deleteIfExists(dump);
    ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class).dumpThreads(
      dump.toString(),
      HotSpotDiagnosticMXBean.ThreadDumpFormat.TEXT_PLAIN
    );
    try (final var lines = Files.lines(dump)) {
      return lines.filter(line -> line.startsWith("#") && line.contains(" virtual")).count();
    }
  }

  /// Waits until each record the broker has was processed or sent to the dead-letter topic.
  ///
  /// @return how many were not
  private long awaitAllDone() throws Exception {
    final var deadline = System.nanoTime() + DRAIN.toNanos();
    try (final var admin = Admin.create(clientProperties())) {
      final var latest = IntStream.range(0, PARTITIONS)
        .boxed()
        .collect(Collectors.toMap(p -> new TopicPartition(TOPIC, p), _ -> OffsetSpec.latest()));
      final var ends = admin.listOffsets(latest).all().get(30, TimeUnit.SECONDS);
      while (true) {
        var missing = 0L;
        final var ranges = new ArrayList<String>();
        for (final var end : ends.entrySet()) {
          final var partition = end.getKey().partition();
          var from = -1L;
          for (long offset = 0; offset <= end.getValue().offset(); offset++) {
            final var gap = offset < end.getValue().offset() && !isFinished(partition, offset);
            if (gap) missing++;
            if (gap && from < 0) from = offset;
            if (!gap && from >= 0) {
              ranges.add(
                "partition %d: %d to %d of %d".formatted(partition, from, offset - 1, end.getValue().offset())
              );
              from = -1;
            }
          }
        }
        if (missing == 0) return 0;
        if (System.nanoTime() > deadline) {
          ranges
            .stream()
            .limit(50)
            .forEach(range -> System.out.println("Never processed: " + range));
          return missing;
        }
        Thread.sleep(1_000);
      }
    }
  }

  private boolean report(final List<Sample> samples, final long missing) throws IOException {
    final var steady = samples.subList(samples.size() / 4, samples.size());
    final var third = steady.size() / 3;
    final var lines = new ArrayList<String>();
    var passed = missing == 0;
    lines.add("| Figure | First third | Last third | Highest | Allowed growth | |");
    lines.add("| --- | ---: | ---: | ---: | ---: | --- |");
    for (final var limit : LIMITS) {
      final var first = median(steady.subList(0, third), limit.figure());
      final var last = median(steady.subList(steady.size() - third, steady.size()), limit.figure());
      final var highest = steady.stream().mapToDouble(limit.figure()).max().orElse(0);
      final var flat = last - first <= limit.allowedGrowth();
      passed &= flat;
      lines.add(
        "| %s | %.1f | %.1f | %.1f | %.0f | %s |".formatted(
          limit.name(),
          first,
          last,
          highest,
          limit.allowedGrowth(),
          flat ? "flat" : "GROWS"
        )
      );
    }
    final var end = samples.getLast();
    lines.add("");
    lines.add(
      "%s for %d minutes: %,d records processed, %,d failed on purpose, %,d never processed, at most %,d keys tracked".formatted(
        config.mode(),
        end.seconds() / 60,
        end.processed(),
        end.failed(),
        missing,
        samples.stream().mapToLong(Sample::trackedKeys).max().orElse(0)
      )
    );
    lines.add(passed ? "PASSED" : "FAILED");
    Files.write(config.out().resolve("report.md"), lines);
    lines.forEach(System.out::println);
    return passed;
  }

  private static double median(final List<Sample> samples, final ToDoubleFunction<Sample> figure) {
    final var sorted = samples.stream().mapToDouble(figure).sorted().toArray();
    return sorted[sorted.length / 2];
  }

  // ─────────────────────────── Broker ───────────────────────────────────────

  private void createTopics() throws Exception {
    final var retention = Map.of("retention.ms", "600000", "segment.ms", "120000");
    try (final var admin = Admin.create(clientProperties())) {
      admin
        .createTopics(
          List.of(
            new NewTopic(TOPIC, PARTITIONS, (short) 1).configs(retention),
            new NewTopic(DEAD_LETTERS, 1, (short) 1).configs(retention)
          )
        )
        .all()
        .get(30, TimeUnit.SECONDS);
    }
  }

  private Properties clientProperties() {
    final var props = new Properties();
    props.put("bootstrap.servers", brokers);
    return props;
  }
}
