package io.github.eschizoid.kpipe.benchmarks;

import static io.github.eschizoid.kpipe.benchmarks.ParallelProcessingBenchmarkInfrastructure.TARGET_MESSAGES;
import static io.github.eschizoid.kpipe.benchmarks.ParallelProcessingBenchmarkInfrastructure.TOPIC;
import static io.github.eschizoid.kpipe.benchmarks.ParallelProcessingBenchmarkInfrastructure.simulateWork;

import com.sun.management.OperatingSystemMXBean;
import io.atleon.core.AcknowledgementQueueMode;
import io.atleon.core.AloFlux;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaReceiverRecord;
import io.github.eschizoid.kpipe.benchmarks.ParallelProcessingBenchmarkInfrastructure.KafkaContext;
import io.github.eschizoid.kpipe.consumer.BackpressureController;
import io.github.eschizoid.kpipe.consumer.KPipeConsumer;
import io.github.eschizoid.kpipe.consumer.ProcessingMode;
import io.github.eschizoid.kpipe.pipeline.MessageFormat;
import io.github.eschizoid.kpipe.pipeline.Pipeline;
import java.lang.management.ManagementFactory;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/// Where the time of one 25,000-record drain goes, for the KPipe, Atleon and raw arms of
/// ParallelProcessingBenchmark against the real broker. Each arm is wired as in that benchmark,
/// with its Kafka consumer wrapped so that every call is timed. After each iteration one line per
/// arm reports the median invocation, split into: start to first records, time inside polls that
/// returned records, time inside polls that returned none, time between polls, and the time from
/// the last records to the last record done.
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class KafkaTimelineProbe {

  @State(Scope.Benchmark)
  public static class Work {

    @Param({ "0", "100", "1000" })
    public int workMicros;
  }

  /// Times every call on one consumer. All calls but `wakeup` come from the thread that polls.
  static final class Timeline implements InvocationHandler {

    private final Consumer<byte[], byte[]> delegate;
    private final AtomicInteger processed;
    volatile long startNanos;
    volatile long startCpuNanos;
    long firstRecordsNanos = -1;
    long firstPollEntryNanos = -1;
    long otherBeforeFirstNanos;
    int pollsToFirst;
    long lastRecordsNanos = -1;
    long lastPollExitNanos = -1;
    long inPollNanos;
    long emptyPollNanos;
    long betweenNanos;
    long otherCallNanos;
    long longestEmptyPollNanos;
    long longestBetweenNanos;
    int polls;
    int emptyPolls;
    int pauses;
    int resumes;
    int otherCalls;
    long dispatched;
    long maxInFlight;

    Timeline(final Consumer<byte[], byte[]> delegate, final AtomicInteger processed) {
      this.delegate = delegate;
      this.processed = processed;
    }

    @SuppressWarnings("unchecked")
    Consumer<byte[], byte[]> proxy() {
      return (Consumer<byte[], byte[]>) Proxy.newProxyInstance(
        Consumer.class.getClassLoader(),
        new Class<?>[] { Consumer.class },
        this
      );
    }

    @Override
    public Object invoke(final Object proxy, final Method method, final Object[] args) throws Throwable {
      final var name = method.getName();
      if (name.equals("wakeup")) return call(method, args);
      synchronized (this) {
        final var open = firstRecordsNanos >= 0 && dispatched < TARGET_MESSAGES;
        final var entry = System.nanoTime();
        if (!name.equals("poll")) {
          if (open) {
            if (name.equals("pause") && !((Collection<?>) args[0]).isEmpty()) pauses++;
            if (name.equals("resume") && !((Collection<?>) args[0]).isEmpty()) resumes++;
          }
          final var result = call(method, args);
          if (open) {
            otherCalls++;
            otherCallNanos += System.nanoTime() - entry;
          } else if (firstRecordsNanos < 0) {
            otherBeforeFirstNanos += System.nanoTime() - entry;
          }
          return result;
        }
        if (open) {
          final var between = entry - lastPollExitNanos;
          betweenNanos += between;
          longestBetweenNanos = Math.max(longestBetweenNanos, between);
        }
        if (firstPollEntryNanos < 0) firstPollEntryNanos = entry;
        if (firstRecordsNanos < 0) pollsToFirst++;
        final var records = (ConsumerRecords<?, ?>) call(method, args);
        final var exit = System.nanoTime();
        final var count = records == null ? 0 : records.count();
        if (count > 0 && firstRecordsNanos < 0) {
          firstRecordsNanos = exit;
        } else if (open) {
          if (count > 0) {
            polls++;
            inPollNanos += exit - entry;
          } else {
            emptyPolls++;
            emptyPollNanos += exit - entry;
            longestEmptyPollNanos = Math.max(longestEmptyPollNanos, exit - entry);
          }
        }
        if (count > 0 && dispatched < TARGET_MESSAGES) {
          dispatched += count;
          maxInFlight = Math.max(maxInFlight, dispatched - processed.get());
          if (dispatched >= TARGET_MESSAGES) lastRecordsNanos = exit;
        }
        lastPollExitNanos = exit;
        return records;
      }
    }

    private Object call(final Method method, final Object[] args) throws Throwable {
      try {
        return method.invoke(delegate, args);
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }

  /// Collects one row per invocation and prints the median of each column per iteration.
  static final class Report {

    private static final String[] COLUMNS = {
      "total",
      "cpuBesidesWaiter",
      "toFirstRecords",
      "toFirstPollEntry",
      "otherBeforeFirst",
      "pollsToFirst",
      "inPoll",
      "emptyPoll",
      "between",
      "otherCalls",
      "tail",
      "longestEmptyPoll",
      "longestBetween",
      "polls",
      "emptyPolls",
      "pauses",
      "resumes",
      "maxInFlight",
    };
    private final List<double[]> rows = Collections.synchronizedList(new ArrayList<>());

    void add(final Timeline t, final long doneNanos) {
      final double ms = 1e6;
      synchronized (t) {
        rows.add(
          new double[] {
            (doneNanos - t.startNanos) / ms,
            (cpuNanos() - t.startCpuNanos - (doneNanos - t.startNanos)) / ms,
            (t.firstRecordsNanos - t.startNanos) / ms,
            (t.firstPollEntryNanos - t.startNanos) / ms,
            t.otherBeforeFirstNanos / ms,
            t.pollsToFirst,
            t.inPollNanos / ms,
            t.emptyPollNanos / ms,
            t.betweenNanos / ms,
            t.otherCallNanos / ms,
            (doneNanos - t.lastRecordsNanos) / ms,
            t.longestEmptyPollNanos / ms,
            t.longestBetweenNanos / ms,
            t.polls,
            t.emptyPolls,
            t.pauses,
            t.resumes,
            t.maxInFlight,
          }
        );
      }
    }

    /// CPU time of the whole JVM so far.
    static long cpuNanos() {
      return ((OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime();
    }

    void print(final String arm, final int workMicros) {
      final List<double[]> snapshot;
      synchronized (rows) {
        snapshot = new ArrayList<>(rows);
        rows.clear();
      }
      if (snapshot.isEmpty()) return;
      final var line = new StringBuilder("TIMELINE arm=%s work=%d n=%d".formatted(arm, workMicros, snapshot.size()));
      for (var column = 0; column < COLUMNS.length; column++) {
        final var index = column;
        final var values = snapshot
          .stream()
          .mapToDouble(row -> row[index])
          .sorted()
          .toArray();
        line.append(" %s=%.2f".formatted(COLUMNS[column], values[values.length / 2]));
        if (column == 0 || column == COLUMNS.length - 3) {
          line.append(" %sP90=%.2f".formatted(COLUMNS[column], values[(int) (values.length * 0.9)]));
        }
      }
      System.out.println(line);
    }
  }

  public abstract static class Arm {

    final Report report = new Report();
    AtomicInteger processed;
    Timeline timeline;
    int workMicros;

    abstract String name();

    Consumer<byte[], byte[]> timed(final KafkaContext kafka, final String group) {
      processed = new AtomicInteger();
      timeline = new Timeline(new KafkaConsumer<>(kafka.consumerProps(group)), processed);
      return timeline.proxy();
    }

    void await() {
      final var deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
      while (processed.get() < TARGET_MESSAGES) {
        if (System.nanoTime() >= deadline) throw new IllegalStateException(name() + " timed out");
        Thread.onSpinWait();
      }
      report.add(timeline, System.nanoTime());
    }

    @TearDown(Level.Iteration)
    public void print() {
      report.print(name(), workMicros);
    }
  }

  // ───────────────────────────── KPipe ─────────────────────────────

  public abstract static class KpipeArm extends Arm {

    KPipeConsumer consumer;

    abstract ProcessingMode mode();

    @Setup(Level.Invocation)
    public void setup(final KafkaContext kafka, final Work work) {
      workMicros = work.workMicros;
      final var timed = timed(kafka, name() + "-group");
      final var micros = workMicros;
      final var count = processed;
      final var builder = KPipeConsumer.builder()
        .withProperties(kafka.consumerProps(name() + "-group"))
        .withConsumer(() -> timed)
        .withTopic(TOPIC)
        .withPipeline(
          Pipeline.from(MessageFormat.bytes())
            .pipe(b -> {
              simulateWork(micros);
              count.incrementAndGet();
              return b;
            })
            .build()
        )
        .withProcessingMode(mode());
      if (neverPauses()) builder.withBackpressure(1_000_000, 999_000);
      if (lowWatermark() > 0) builder.withBackpressure(BackpressureController.DEFAULT_HIGH_WATERMARK, lowWatermark());
      System.setProperty("kpipe.probe.platformConsumer", Boolean.toString(platformThread()));
      System.setProperty("kpipe.probe.bare", Boolean.toString(bare()));
      System.setProperty("kpipe.probe.mode", probeMode());
      System.setProperty("kpipe.probe.balanced", Boolean.toString(balanced()));
      consumer = builder.build();
    }

    boolean balanced() {
      return false;
    }

    boolean neverPauses() {
      return false;
    }

    boolean platformThread() {
      return false;
    }

    boolean bare() {
      return false;
    }

    String probeMode() {
      return "";
    }

    long lowWatermark() {
      return 0;
    }

    void start() {
      timeline.startCpuNanos = Report.cpuNanos();
      timeline.startNanos = System.nanoTime();
      System.setProperty("kpipe.probe.platformConsumer", Boolean.toString(platformThread()));
      consumer.start();
    }

    @TearDown(Level.Invocation)
    public void tearDown() {
      if (consumer != null) consumer.close();
    }
  }

  @State(Scope.Thread)
  public static class KpipeParallel extends KpipeArm {

    @Override
    String name() {
      return "kpipe";
    }

    @Override
    ProcessingMode mode() {
      return ProcessingMode.PARALLEL;
    }
  }

  @State(Scope.Thread)
  public static class KpipeKeyOrdered extends KpipeArm {

    @Override
    String name() {
      return "kpipeKeyOrdered";
    }

    @Override
    ProcessingMode mode() {
      return ProcessingMode.KEY_ORDERED;
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipe(final KpipeParallel arm) {
    arm.start();
    arm.await();
  }

  @State(Scope.Thread)
  public static class KpipeNoPause extends KpipeParallel {

    @Override
    String name() {
      return "kpipeNoPause";
    }

    @Override
    boolean neverPauses() {
      return true;
    }
  }

  @State(Scope.Thread)
  public static class KpipePlatform extends KpipeParallel {

    @Override
    String name() {
      return "kpipePlatform";
    }

    @Override
    boolean platformThread() {
      return true;
    }
  }

  @State(Scope.Thread)
  public static class KpipeBare extends KpipeParallel {

    @Override
    String name() {
      return "kpipeBare";
    }

    @Override
    boolean bare() {
      return true;
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeNoPause(final KpipeNoPause arm) {
    arm.start();
    arm.await();
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipePlatform(final KpipePlatform arm) {
    arm.start();
    arm.await();
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeBare(final KpipeBare arm) {
    arm.start();
    arm.await();
  }

  @State(Scope.Thread)
  public static class KpipeNoScoped extends KpipeParallel {

    @Override
    String name() {
      return "kpipeNoScoped";
    }

    @Override
    String probeMode() {
      return "noScoped";
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeNoScoped(final KpipeNoScoped arm) {
    arm.start();
    arm.await();
  }

  @State(Scope.Thread)
  public static class KpipeOneScoped extends KpipeParallel {

    @Override
    String name() {
      return "kpipeOneScoped";
    }

    @Override
    String probeMode() {
      return "oneScoped";
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeOneScoped(final KpipeOneScoped arm) {
    arm.start();
    arm.await();
  }

  @State(Scope.Thread)
  public static class KpipeNoCounters extends KpipeParallel {

    @Override
    String name() {
      return "kpipeNoCounters";
    }

    @Override
    String probeMode() {
      return "noCounters";
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeNoCounters(final KpipeNoCounters arm) {
    arm.start();
    arm.await();
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeKeyOrdered(final KpipeKeyOrdered arm) {
    arm.start();
    arm.await();
  }

  @State(Scope.Thread)
  public static class KpipeKeyOrderedNoPause extends KpipeKeyOrdered {

    @Override
    String name() {
      return "kpipeKeyOrderedNoPause";
    }

    @Override
    boolean neverPauses() {
      return true;
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeKeyOrderedNoPause(final KpipeKeyOrderedNoPause arm) {
    arm.start();
    arm.await();
  }

  @State(Scope.Thread)
  public static class KpipeKeyOrderedBalanced extends KpipeKeyOrdered {

    @Override
    String name() {
      return "kpipeKeyOrderedBalanced";
    }

    @Override
    boolean balanced() {
      return true;
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeKeyOrderedBalanced(final KpipeKeyOrderedBalanced arm) {
    arm.start();
    arm.await();
  }

  @State(Scope.Thread)
  public static class KpipeLow9500 extends KpipeParallel {

    @Override
    String name() {
      return "kpipeLow9500";
    }

    @Override
    long lowWatermark() {
      return 9_500;
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeLow9500(final KpipeLow9500 arm) {
    arm.start();
    arm.await();
  }

  @State(Scope.Thread)
  public static class KpipeKeyOrderedLow9500 extends KpipeKeyOrdered {

    @Override
    String name() {
      return "kpipeKeyOrderedLow9500";
    }

    @Override
    long lowWatermark() {
      return 9_500;
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void kpipeKeyOrderedLow9500(final KpipeKeyOrderedLow9500 arm) {
    arm.start();
    arm.await();
  }

  // ───────────────────────────── Atleon ─────────────────────────────

  public abstract static class AtleonArm extends Arm {

    Disposable subscription;
    Scheduler scheduler;
    KafkaReceiverOptions<byte[], byte[]> options;

    @Setup(Level.Invocation)
    public void setup(final KafkaContext kafka, final Work work) {
      workMicros = work.workMicros;
      scheduler = Schedulers.fromExecutorService(Executors.newVirtualThreadPerTaskExecutor());
      final var props = kafka.consumerProps("atleon-group");
      final var timed = timed(kafka, props.getProperty(ConsumerConfig.GROUP_ID_CONFIG));
      final Map<String, Object> map = props
        .entrySet()
        .stream()
        .collect(Collectors.toMap(it -> it.getKey().toString(), Map.Entry::getValue));
      // The timed consumer was built from a second set of properties with a group of its own.
      options = KafkaReceiverOptions.<byte[], byte[]>newBuilder(_ -> timed)
        .consumerProperties(map)
        .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, props.getProperty(ConsumerConfig.GROUP_ID_CONFIG))
        .maxActiveInFlight(BackpressureController.DEFAULT_HIGH_WATERMARK)
        .acknowledgementQueueMode(AcknowledgementQueueMode.COMPACT_EAGER)
        .build();
      subscription = null;
    }

    abstract AloFlux<Void> applyProcessing(AloFlux<ConsumerRecord<byte[], byte[]>> records);

    void work() {
      simulateWork(workMicros);
      processed.incrementAndGet();
    }

    void start() {
      timeline.startCpuNanos = Report.cpuNanos();
      timeline.startNanos = System.nanoTime();
      subscription = KafkaReceiver.create(options)
        .receiveManual(List.of(TOPIC))
        .as(AloFlux.wrapper(KafkaReceiverRecord::toAloConsumerRecord))
        .transform(this::applyProcessing)
        .subscribe();
    }

    @TearDown(Level.Invocation)
    public void tearDown() {
      try {
        if (subscription != null && !subscription.isDisposed()) subscription.dispose();
      } finally {
        if (scheduler != null) scheduler.dispose();
      }
    }
  }

  @State(Scope.Thread)
  public static class AtleonParallel extends AtleonArm {

    @Override
    String name() {
      return "atleonParallel";
    }

    @Override
    AloFlux<Void> applyProcessing(final AloFlux<ConsumerRecord<byte[], byte[]>> records) {
      return records.flatMap(_ -> Mono.<Void>fromRunnable(this::work).subscribeOn(scheduler), Integer.MAX_VALUE);
    }
  }

  @State(Scope.Thread)
  public static class AtleonKey extends AtleonArm {

    @Override
    String name() {
      return "atleonKey";
    }

    @Override
    AloFlux<Void> applyProcessing(final AloFlux<ConsumerRecord<byte[], byte[]>> records) {
      return records
        .groupByWithAutoComplete(it -> ByteBuffer.wrap(it.key()), Integer.MAX_VALUE)
        .innerPublishOn(scheduler)
        .innerConsume(_ -> work())
        .flatMapAlo();
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void atleonParallel(final AtleonParallel arm) {
    arm.start();
    arm.await();
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void atleonKey(final AtleonKey arm) {
    arm.start();
    arm.await();
  }

  // ───────────────────────────── Raw loop ─────────────────────────────

  @State(Scope.Thread)
  public static class Raw extends Arm {

    final AtomicBoolean running = new AtomicBoolean(true);
    Consumer<byte[], byte[]> consumer;
    ExecutorService executor;
    Thread pollLoop;

    @Override
    String name() {
      return "raw";
    }

    @Setup(Level.Invocation)
    public void setup(final KafkaContext kafka, final Work work) {
      workMicros = work.workMicros;
      running.set(true);
      consumer = timed(kafka, "raw-group");
      consumer.subscribe(List.of(TOPIC));
      executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    Thread.Builder pollThread() {
      return Thread.ofPlatform().daemon();
    }

    void start() {
      timeline.startCpuNanos = Report.cpuNanos();
      timeline.startNanos = System.nanoTime();
      final var count = processed;
      final var micros = workMicros;
      pollLoop = pollThread().start(() -> {
        while (running.get()) {
          final var records = consumer.poll(Duration.ofMillis(100));
          for (final var record : records) {
            executor.submit(() -> {
              simulateWork(micros);
              count.incrementAndGet();
            });
          }
        }
      });
    }

    @TearDown(Level.Invocation)
    public void tearDown() {
      ParallelProcessingBenchmarkInfrastructure.stopPollLoopAndExecutor(running, pollLoop, executor);
      consumer.close();
    }
  }

  @State(Scope.Thread)
  public static class RawVirtual extends Raw {

    @Override
    String name() {
      return "rawVirtual";
    }

    @Override
    Thread.Builder pollThread() {
      return Thread.ofVirtual();
    }
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void rawVirtual(final RawVirtual arm) {
    arm.start();
    arm.await();
  }

  @Benchmark
  @OperationsPerInvocation(TARGET_MESSAGES)
  public void raw(final Raw arm) {
    arm.start();
    arm.await();
  }
}
