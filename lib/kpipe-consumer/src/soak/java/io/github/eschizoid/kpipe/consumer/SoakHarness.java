package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.sun.management.UnixOperatingSystemMXBean;
import io.github.eschizoid.kpipe.pipeline.MessageFormat;
import io.github.eschizoid.kpipe.pipeline.Pipeline;
import io.github.eschizoid.kpipe.record.RecordContext;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import java.util.function.ToDoubleFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.management.ObjectName;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/// Runs one consumer for hours against a real broker and fails when something it holds keeps
/// growing, when a commit passes a record that is not done, or when a record was never processed.
///
/// The load has what makes state pile up: keys that never come back, records that are slow, that
/// need a retry or that go to the dead-letter topic, and a second member that joins the group and
/// leaves it again, so that partitions move and a whole consumer is started and closed each time.
///
/// **Leaks.** It samples on an interval, right after a garbage collection, so the heap figure is
/// what is held and not what was used. Samples taken while the second member is there are left out,
/// and so is the first quarter, the warm-up. Of the rest, the median of the last third is compared
/// with the median of the first third: a leak moves it, a spike does not.
///
/// **Records.** Every commit is checked when Kafka acknowledges it: each record below it has to be
/// done, which means that its sink has finished or that Kafka has it in the dead-letter topic. At
/// the end, each record in the topic has to be done.
///
/// **The harness itself.** A run also fails when its load stopped or fell behind. With
/// `-Psoak.sabotage` it breaks one thing on purpose and has to fail: `heap` and `threads` leak
/// about twice what is allowed, `commit` lets commits pass records that are not done, and
/// `dead-letters` does so for dead letters.
///
/// Run it with `./gradlew :lib:kpipe-consumer:soak -Psoak.mode=KEY_ORDERED -Psoak.minutes=330`.
public final class SoakHarness {

  private static final Logger LOGGER = System.getLogger(SoakHarness.class.getName());

  private static final String KAFKA_VERSION = System.getProperty("kafkaVersion", "4.3.0");
  private static final String TOPIC = "soak";
  private static final String DEAD_LETTERS = "soak-dlq";
  private static final int PARTITIONS = 6;
  private static final Duration MEMBER_EVERY = Duration.ofSeconds(Integer.getInteger("soak.memberEverySeconds", 300));
  private static final Duration MEMBER_STAYS = MEMBER_EVERY.dividedBy(5);
  private static final Duration DRAIN = Duration.ofMinutes(5);
  /// A histogram line for virtual threads: its number, the instances, their bytes and the class.
  private static final Pattern VIRTUAL_THREADS = Pattern.compile(
    "^\\s*\\d+:\\s+(\\d+)\\s+\\d+\\s+java\\.lang\\.(?:VirtualThread|ThreadBuilders\\$BoundVirtualThread)(?:\\s|$)"
  );

  /// The run that [Acknowledgements] reports to. Kafka creates that class itself, so it cannot be
  /// handed the run.
  private static volatile SoakHarness checked;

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
    String sabotage,
    Path out
  ) {
    static Config fromSystemProperties() {
      final var minutes = Long.parseLong(System.getProperty("soak.minutes", "330"));
      if (minutes < 5 || minutes > 330) throw new IllegalArgumentException("soak.minutes must be 5 to 330: " + minutes);
      final var sabotage = System.getProperty("soak.sabotage", "none");
      if (!List.of("none", "heap", "threads", "commit", "dead-letters").contains(sabotage)) {
        throw new IllegalArgumentException(
          "soak.sabotage must be none, heap, threads, commit or dead-letters: " + sabotage
        );
      }
      return new Config(
        ProcessingMode.valueOf(System.getProperty("soak.mode", "PARALLEL")),
        Duration.ofMinutes(minutes),
        Integer.getInteger("soak.ratePerSecond", 2_000),
        // About a hundred samples or more, and at least one a minute.
        Duration.ofSeconds(Math.clamp((minutes * 60) / 100, 5, 60)),
        sabotage,
        Path.of(System.getProperty("soak.output", "build/soak"))
      );
    }

    long expectedSamples() {
      return length.dividedBy(sample);
    }
  }

  private record Sample(
    long seconds,
    boolean secondMember,
    double heapMb,
    long threads,
    long virtualThreads,
    long openFiles,
    long trackedKeys,
    long inFlight,
    long lag
  ) {
    static final String HEADER =
      "seconds,second_member,heap_mb,threads,virtual_threads,open_files,tracked_keys,in_flight,lag";

    String csv() {
      return "%d,%b,%.2f,%d,%d,%d,%d,%d,%d".formatted(
        seconds,
        secondMember,
        heapMb,
        threads,
        virtualThreads,
        openFiles,
        trackedKeys,
        inFlight,
        lag
      );
    }
  }

  /// A figure that has to stay flat, and how much its median may move.
  private record Limit(String name, ToDoubleFunction<Sample> figure, double allowedGrowth) {}

  private static final double ALLOWED_HEAP_MB = 1.5;
  private static final int ALLOWED_VIRTUAL_THREADS = 5;
  private static final List<Limit> LIMITS = List.of(
    new Limit("heap after GC, MB", Sample::heapMb, ALLOWED_HEAP_MB),
    new Limit("platform threads", Sample::threads, 3),
    new Limit("virtual threads", Sample::virtualThreads, ALLOWED_VIRTUAL_THREADS),
    new Limit("open files", Sample::openFiles, 5)
  );

  private final Config config;
  private final String brokers;
  /// One bit per offset and partition, allocated up front so that it does not look like a leak.
  private final AtomicLongArray[] done;
  /// Per partition, the offset up to which every record was found done.
  private final long[] checkedUpTo = new long[PARTITIONS];
  /// What went wrong, in the order it was noticed. Anything in here fails the run.
  private final Queue<String> problems = new ConcurrentLinkedQueue<>();
  private final Queue<Object> leaked = new ConcurrentLinkedQueue<>();
  private final LongAdder produced = new LongAdder();
  private final LongAdder processed = new LongAdder();
  private final LongAdder commits = new LongAdder();
  private final LongAdder deadLetters = new LongAdder();
  private final AtomicInteger visits = new AtomicInteger();
  private int leakedThreads;
  private volatile boolean secondMember;
  private volatile boolean stopping;

  private SoakHarness(final Config config, final String brokers) {
    this.config = config;
    this.brokers = brokers;
    // Keys spread over the partitions, but not evenly.
    final var perPartition = (2 * config.length().toSeconds() * config.ratePerSecond()) / PARTITIONS + 100_000;
    this.done = IntStream.range(0, PARTITIONS)
      .mapToObj(_ -> new AtomicLongArray((int) (perPartition / Long.SIZE) + 1))
      .toArray(AtomicLongArray[]::new);
  }

  public static void main(final String[] args) {
    if (GraalCompilerWarning.compilesWithGraal()) {
      System.out.println(
        "SKIPPED: the GraalVM compiler can give a virtual thread the ScopedValue of another one, so this run would " +
          "report records as lost that were processed. Use another JDK or -XX:-UseJVMCICompiler. See " +
          "https://github.com/oracle/graal/issues/14501"
      );
      return;
    }
    var passed = false;
    try {
      final var config = Config.fromSystemProperties();
      System.out.println("Soak: " + config);
      try (
        final var kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:" + KAFKA_VERSION))
          // Old segments go away while the run goes on, so the disk does not fill up.
          .withEnv("KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS", "60000")
          .withStartupAttempts(3)
      ) {
        kafka.start();
        passed = new SoakHarness(config, kafka.getBootstrapServers()).run();
      }
    } catch (final Throwable e) {
      LOGGER.log(Level.ERROR, "The soak failed", e);
    } finally {
      // Also ends whatever a failed run left behind.
      System.exit(passed ? 0 : 1);
    }
  }

  private boolean run() throws Exception {
    checked = this;
    createTopics();
    Files.createDirectories(config.out());
    Files.deleteIfExists(config.out().resolve("histogram-first.txt"));
    final var samples = new ArrayList<Sample>();
    final var producer = background("soak-producer", this::produce);
    final long missing;
    try (
      final var consumer = consumer();
      final var csv = Files.newBufferedWriter(config.out().resolve("samples.csv"))
    ) {
      consumer.start();
      final var visitor = background("soak-visitor", this::comeAndGo);
      csv.write(Sample.HEADER + "\n");
      final var started = System.nanoTime();
      while (System.nanoTime() - started < config.length().toNanos() && problems.isEmpty()) {
        TimeUnit.NANOSECONDS.sleep(config.sample().toNanos());
        if (config.sabotage().equals("heap")) leakHeap();
        if (config.sabotage().equals("threads")) leakThreads(samples.size() + 1);
        final var sample = sample(consumer, started);
        samples.add(sample);
        csv.write(sample.csv() + "\n");
        csv.flush();
        if (samples.size() % 10 == 0) System.out.println(sample);
        if (!consumer.health().running()) problems.add("the consumer stopped: " + consumer.health());
      }
      checkLoad(Duration.ofNanos(System.nanoTime() - started));
      stopping = true;
      producer.join();
      visitor.interrupt();
      visitor.join();
      missing = awaitAllDone();
      if (missing > 0) System.out.println("After the wait: " + consumer.health() + " " + consumer.metrics());
    }
    return report(samples, missing);
  }

  private interface Work {
    void run() throws Exception;
  }

  /// Runs `work` on a thread of its own. A failure there is a problem of the run, not a line on the
  /// console.
  private Thread background(final String name, final Work work) {
    return Thread.ofPlatform()
      .daemon()
      .name(name)
      .start(() -> {
        try {
          work.run();
        } catch (final InterruptedException e) {
          if (!stopping) problems.add(name + " was interrupted");
        } catch (final Throwable e) {
          problems.add(name + " failed: " + e);
          LOGGER.log(Level.ERROR, name + " failed", e);
        }
      });
  }

  // ─────────────────────────── Load ─────────────────────────────────────────

  private void produce() {
    final var props = clientProperties();
    props.put("linger.ms", "5");
    try (final var producer = new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
      final var random = ThreadLocalRandom.current();
      final var started = System.nanoTime();
      for (long sent = 0; !stopping; sent++) {
        final var due = started + (sent * TimeUnit.SECONDS.toNanos(1)) / config.ratePerSecond();
        while (System.nanoTime() < due) LockSupport.parkNanos(1_000_000);
        // A window of keys that moves on: each key is used about ten times and never again.
        final var key = "key-" + (sent / 10 + random.nextInt(5_000));
        final var value = "value-" + sent;
        producer.send(new ProducerRecord<>(TOPIC, key.getBytes(UTF_8), value.getBytes(UTF_8)), (_, failure) -> {
          if (failure == null) produced.increment();
          else problems.add("a record could not be produced: " + failure);
        });
      }
    }
  }

  private KPipeConsumer consumer() {
    final var props = clientProperties();
    props.put("group.id", TOPIC);
    props.put("auto.offset.reset", "earliest");
    props.put("key.deserializer", ByteArrayDeserializer.class.getName());
    props.put("value.deserializer", ByteArrayDeserializer.class.getName());
    props.put("interceptor.classes", Acknowledgements.class.getName());
    final var attempts = ThreadLocal.<Integer>withInitial(() -> 0);
    return KPipeConsumer.builder()
      .withProperties(props)
      .withTopic(TOPIC)
      .withProcessingMode(config.mode())
      .withRetry(1, Duration.ofMillis(1))
      .withDeadLetterTopic(DEAD_LETTERS)
      .withCommitInterval(Duration.ofSeconds(1))
      // A record is done once Kafka has it in the dead-letter topic; that this ran proves
      // nothing.
      .withErrorHandler(_ -> {})
      .withPipeline(
        Pipeline.from(MessageFormat.bytes())
          .toSink(_ -> {
            final var record = RecordContext.current();
            final var offset = record.offset();
            if (goesToDeadLetters(offset)) throw new PlannedFailure("goes to the dead-letter topic");
            if (offset % 1_000 == 7) {
              // Both attempts of a record run on the same thread.
              attempts.set(attempts.get() + 1);
              if (attempts.get() == 1) throw new PlannedFailure("needs a retry");
              attempts.remove();
            }
            if (offset % 997 == 0) {
              if (config.sabotage().equals("commit")) {
                finishLater(record.partition(), offset);
                return;
              }
              sleep(Duration.ofMillis(20));
            }
            processed.increment();
            finished(record.partition(), offset);
          })
          .build()
      )
      .build();
  }

  private static boolean goesToDeadLetters(final long offset) {
    return offset % 5_000 == 11;
  }

  /// A second member that joins the group for a while, again and again.
  private void comeAndGo() throws InterruptedException {
    while (true) {
      Thread.sleep(MEMBER_EVERY.minus(MEMBER_STAYS));
      secondMember = true;
      try (final var member = consumer()) {
        member.start();
        Thread.sleep(MEMBER_STAYS);
        if (member.metrics().records().received() == 0) problems.add("the second member received no records");
      }
      secondMember = false;
      visits.incrementAndGet();
    }
  }

  private void finished(final int partition, final long offset) {
    done[partition].getAndUpdate((int) (offset / Long.SIZE), bits -> bits | (1L << (offset % Long.SIZE)));
  }

  private boolean isFinished(final int partition, final long offset) {
    return (done[partition].get((int) (offset / Long.SIZE)) & (1L << (offset % Long.SIZE))) != 0;
  }

  private void finishLater(final int partition, final long offset) {
    Thread.ofVirtual().start(() -> {
      sleep(Duration.ofSeconds(5));
      processed.increment();
      finished(partition, offset);
    });
  }

  /// Leaks about twice what [#ALLOWED_HEAP_MB] lets pass. The two medians that are compared lie
  /// half a run apart.
  private void leakHeap() {
    final var bytes = (2 * ALLOWED_HEAP_MB * 1024 * 1024) / (config.expectedSamples() / 2.0);
    leaked.add(new byte[(int) bytes]);
  }

  /// Leaks virtual threads at about twice the rate that [#ALLOWED_VIRTUAL_THREADS] lets pass.
  private void leakThreads(final int sampleNumber) {
    final var wanted = (2 * ALLOWED_VIRTUAL_THREADS * sampleNumber) / (config.expectedSamples() / 2.0);
    while (leakedThreads < wanted) {
      Thread.ofVirtual().start(LockSupport::park);
      leakedThreads++;
    }
  }

  private static void sleep(final Duration duration) {
    try {
      Thread.sleep(duration);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted", e);
    }
  }

  // ─────────────────────────── Checks ───────────────────────────────────────

  /// Sees what Kafka acknowledges, at that moment: each commit, on the consumer thread, and each
  /// dead letter. KPipe builds its dead-letter producer from the consumer's properties, so naming
  /// this class once puts it into both clients.
  public static final class Acknowledgements
    implements ConsumerInterceptor<byte[], byte[]>, ProducerInterceptor<byte[], byte[]>
  {

    @Override
    public ConsumerRecords<byte[], byte[]> onConsume(final ConsumerRecords<byte[], byte[]> records) {
      return records;
    }

    @Override
    public void onCommit(final Map<TopicPartition, OffsetAndMetadata> offsets) {
      final var run = checked;
      run.commits.increment();
      offsets.forEach((partition, offset) -> run.checkCommit(partition.partition(), offset.offset()));
    }

    @Override
    public ProducerRecord<byte[], byte[]> onSend(final ProducerRecord<byte[], byte[]> record) {
      return record;
    }

    @Override
    public void onAcknowledgement(final RecordMetadata metadata, final Exception failure, final Headers headers) {
      if (failure == null) checked.deadLettered(headers);
    }

    @Override
    public void configure(final Map<String, ?> configs) {}

    @Override
    public void close() {}
  }

  /// Marks a record as done once Kafka has it in the dead-letter topic. One that was not planned to
  /// go there is a problem: nothing in the sink fails by itself.
  private void deadLettered(final Headers headers) {
    final var partition = Integer.parseInt(new String(headers.lastHeader("x-dlq-source-partition").value(), UTF_8));
    final var offset = Long.parseLong(new String(headers.lastHeader("x-dlq-source-offset").value(), UTF_8));
    if (!goesToDeadLetters(offset)) problems.add(
      "partition %d offset %d was dead-lettered".formatted(partition, offset)
    );
    if (config.sabotage().equals("dead-letters")) return;
    deadLetters.increment();
    finished(partition, offset);
  }

  /// Fails the run when a record below `committed` is not done: a crash now would lose it.
  private void checkCommit(final int partition, final long committed) {
    synchronized (checkedUpTo) {
      for (var offset = checkedUpTo[partition]; offset < committed; offset++) {
        if (isFinished(partition, offset)) continue;
        problems.add("partition %d was committed at %d, but %d was not done".formatted(partition, committed, offset));
        break;
      }
      checkedUpTo[partition] = Math.max(checkedUpTo[partition], committed);
    }
  }

  private void checkLoad(final Duration ran) {
    final var wanted = ran.toSeconds() * config.ratePerSecond();
    if (produced.sum() < 0.95 * wanted) {
      problems.add("only %,d of %,d records were produced".formatted(produced.sum(), wanted));
    }
    // A start and a close take time too, so a long run gets in a few visits less.
    final var visitsWanted = (int) (0.8 * ran.dividedBy(MEMBER_EVERY));
    if (visits.get() < visitsWanted) {
      problems.add("the second member came %d times, not %d".formatted(visits.get(), visitsWanted));
    }
    if (commits.sum() == 0) problems.add("no commit was checked");
    if (deadLetters.sum() == 0) problems.add("no record reached the dead-letter topic");
  }

  private Sample sample(final KPipeConsumer consumer, final long started) throws Exception {
    final var before = secondMember;
    final var visitsBefore = visits.get();
    final var metrics = consumer.metrics();
    final var virtualThreads = virtualThreads(histogram());
    // The histogram itself is garbage by now.
    System.gc();
    final var heapMb = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed() / (1024.0 * 1024.0);
    final var threads = ManagementFactory.getThreadMXBean().getThreadCount();
    final var files = ManagementFactory.getPlatformMXBean(UnixOperatingSystemMXBean.class).getOpenFileDescriptorCount();
    return new Sample(
      TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started),
      before || secondMember || visitsBefore != visits.get(),
      heapMb,
      threads,
      virtualThreads,
      files,
      consumer.topKeyQueueDepths(Integer.MAX_VALUE).size(),
      metrics.inFlight(),
      metrics.lagByTopic().getOrDefault(TOPIC, -1L)
    );
  }

  /// Counts the live objects of each class, after a full garbage collection. The first and the last
  /// histogram of a run are kept: when the heap grew, comparing them shows with what.
  private String histogram() throws Exception {
    final var histogram = (String) ManagementFactory.getPlatformMBeanServer().invoke(
      new ObjectName("com.sun.management:type=DiagnosticCommand"),
      "gcClassHistogram",
      new Object[] { new String[0] },
      new String[] { String[].class.getName() }
    );
    final var first = config.out().resolve("histogram-first.txt");
    if (Files.notExists(first)) Files.writeString(first, histogram);
    Files.writeString(config.out().resolve("histogram-last.txt"), histogram);
    return histogram;
  }

  /// The virtual threads that something still refers to. A thread dump would list them, but taking
  /// one on JDK 25 while virtual threads start and end can crash the JVM (JDK-8364343), and
  /// counting their start and end events takes more heap than the leaks this run looks for.
  private static long virtualThreads(final String histogram) {
    return histogram
      .lines()
      .map(VIRTUAL_THREADS::matcher)
      .filter(Matcher::find)
      .mapToLong(line -> Long.parseLong(line.group(1)))
      .sum();
  }

  /// Waits until each record the broker has was processed or is in the dead-letter topic.
  ///
  /// @return how many are neither
  private long awaitAllDone() throws Exception {
    final var deadline = System.nanoTime() + DRAIN.toNanos();
    try (final var admin = Admin.create(clientProperties())) {
      final var ends = offsets(admin, OffsetSpec.latest());
      while (true) {
        var missing = 0L;
        final var ranges = new ArrayList<String>();
        for (final var end : ends.entrySet()) {
          final var partition = end.getKey();
          var from = -1L;
          for (long offset = 0; offset <= end.getValue(); offset++) {
            final var gap = offset < end.getValue() && !isFinished(partition, offset);
            if (gap) missing++;
            if (gap && from < 0) from = offset;
            if (!gap && from >= 0) {
              ranges.add("partition %d: %d to %d of %d".formatted(partition, from, offset - 1, end.getValue()));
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
          // A record the broker deleted before it was read is missing through no fault of KPipe.
          System.out.println("The broker's first offsets: " + offsets(admin, OffsetSpec.earliest()));
          return missing;
        }
        Thread.sleep(1_000);
      }
    }
  }

  private static Map<Integer, Long> offsets(final Admin admin, final OffsetSpec spec) throws Exception {
    final var wanted = IntStream.range(0, PARTITIONS)
      .boxed()
      .collect(Collectors.toMap(partition -> new TopicPartition(TOPIC, partition), _ -> spec));
    return admin
      .listOffsets(wanted)
      .all()
      .get(30, TimeUnit.SECONDS)
      .entrySet()
      .stream()
      .collect(Collectors.toMap(entry -> entry.getKey().partition(), entry -> entry.getValue().offset()));
  }

  private boolean report(final List<Sample> samples, final long missing) throws IOException {
    final var alone = samples
      .stream()
      .filter(sample -> !sample.secondMember())
      .toList();
    final var steady = alone.subList(alone.size() / 4, alone.size());
    final var third = steady.size() / 3;
    final var lines = new ArrayList<String>();
    if (missing > 0) problems.add("%,d records were never processed".formatted(missing));
    if (third < 5) {
      problems.add("only %d samples, too few to compare".formatted(steady.size()));
    } else {
      lines.add("| Figure | First third | Last third | Highest | Allowed growth | |");
      lines.add("| --- | ---: | ---: | ---: | ---: | --- |");
      for (final var limit : LIMITS) {
        final var first = median(steady.subList(0, third), limit.figure());
        final var last = median(steady.subList(steady.size() - third, steady.size()), limit.figure());
        final var highest = steady.stream().mapToDouble(limit.figure()).max().orElse(0);
        final var flat = last - first <= limit.allowedGrowth();
        if (!flat) problems.add(limit.name() + " kept growing");
        lines.add(
          "| %s | %.1f | %.1f | %.1f | %.1f | %s |".formatted(
            limit.name(),
            first,
            last,
            highest,
            limit.allowedGrowth(),
            flat ? "flat" : "GROWS"
          )
        );
      }
      lines.add("");
    }
    lines.add(
      (
        "%s for %d minutes: %,d records produced, %,d processed, %,d dead-lettered, %,d never processed, " +
        "%,d commits checked, %d visits of a second member, at most %,d keys tracked"
      ).formatted(
        config.mode(),
        samples.isEmpty() ? 0 : samples.getLast().seconds() / 60,
        produced.sum(),
        processed.sum(),
        deadLetters.sum(),
        missing,
        commits.sum(),
        visits.get(),
        samples.stream().mapToLong(Sample::trackedKeys).max().orElse(0)
      )
    );
    lines.add("");
    problems
      .stream()
      .limit(20)
      .forEach(problem -> lines.add("- " + problem));
    lines.add(problems.isEmpty() ? "PASSED" : "FAILED");
    Files.write(config.out().resolve("report.md"), lines);
    lines.forEach(System.out::println);
    return problems.isEmpty();
  }

  private static double median(final List<Sample> samples, final ToDoubleFunction<Sample> figure) {
    final var sorted = samples.stream().mapToDouble(figure).sorted().toArray();
    return sorted[sorted.length / 2];
  }

  // ─────────────────────────── Broker ───────────────────────────────────────

  private void createTopics() throws Exception {
    try (final var admin = Admin.create(clientProperties())) {
      admin
        .createTopics(
          List.of(
            new NewTopic(TOPIC, PARTITIONS, (short) 1).configs(
              Map.of("retention.ms", "3600000", "segment.ms", "300000")
            ),
            new NewTopic(DEAD_LETTERS, 1, (short) 1)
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
