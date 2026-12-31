# KPipe Benchmark Methodology

This document is how to read the numbers in `benchmarks/results/` and how to reproduce them. If you're tempted to quote
a single number from a single run, read this first.

## What the suite measures

| Bench                                | Question it answers                                                                                                                                                                                       |
| ------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `JsonPipelineBenchmark`              | What does KPipe's single-SerDe-cycle save vs naive byte-to-byte chaining? (Design validation, not competitive.)                                                                                           |
| `AvroPipelineBenchmark`              | What does zero-copy magic-byte handling save vs `Arrays.copyOfRange`? (Design validation.)                                                                                                                |
| `ParallelProcessingBenchmark`        | How does **throughput** compare across KPipe (PARALLEL + KEY_ORDERED), the Kafka Share Consumer (KIP-932), Parallel Consumer, Reactor Kafka, Atleon, and a hand-rolled `KafkaConsumer + virtual threads`? |
| `ParallelProcessingLatencyBenchmark` | How do KPipe, Parallel Consumer, Reactor, Atleon, and raw `KafkaConsumer + VT` compare on **batch-amortized latency** (p50, p95, p99)?                                                                    |
| `PerRecordLatencyHarness`            | How long does a **single record** take (p50 to p99.9) in KPipe SEQUENTIAL, PARALLEL and KEY_ORDERED, next to raw `KafkaConsumer + VT`? (Not JMH — see below.)                                             |
| `BatchSinkLatencyBenchmark`          | What does `Stream.toBatch(...)` save when the destination has nontrivial per-call cost?                                                                                                                   |
| `ConsumerLoopBenchmark`              | How much time does the consumer loop itself take in KPipe, Atleon and a raw loop, and how much of it is offset tracking? No broker.                                                                       |

The first two are KPipe-vs-straw-man. They show the design choices paid off but are not competitive claims. Use them in
design docs, not in pitches.

The next two are the competitive suite. **These are the ones to quote** when comparing KPipe to the alternatives a JVM
team would actually pick.

`BatchSinkLatencyBenchmark` is KPipe alone, parameterised across batch size and sink latency.

`ConsumerLoopBenchmark` is for finding where time goes and for checking a change to the loop. It leaves out the broker,
the fetch and record parsing, so its ratios are larger than the ones an application sees. Don't quote them as
competitive numbers.

## What the parallel runtimes look like

| Runtime                                   | Concurrency primitive                                                                       | Ordering          | Configured concurrency                                                                |
| ----------------------------------------- | ------------------------------------------------------------------------------------------- | ----------------- | ------------------------------------------------------------------------------------- |
| **Single-threaded `KafkaConsumer`**       | One platform thread, `poll()` + inline processing, no fan-out                               | **per-partition** | 1 thread (the floor; the default most teams ship with)                                |
| **KPipe (PARALLEL)**                      | Virtual thread per record (Loom)                                                            | none              | Unbounded (virtual-thread-per-record); the consumer's in-flight watermark caps memory |
| **KPipe (KEY_ORDERED)**                   | Per-key serial queues, each drained by a virtual thread                                     | **per-key**       | Unbounded across keys; serial within a key                                            |
| **Kafka Share Consumer (KIP-932)**        | One `KafkaShareConsumer` + `newVirtualThreadPerTaskExecutor`, per-poll-batch barrier        | none              | Unbounded virtual threads; barrier bounds it to one in-flight batch                   |
| **Parallel Consumer (UNORDERED)**         | Platform-thread worker pool, `ProcessingOrder.UNORDERED`                                    | none              | `maxConcurrency=1000`                                                                 |
| **Parallel Consumer (KEY)**               | Same pool, `ProcessingOrder.KEY`                                                            | **per-key**       | `maxConcurrency=1000`; at most one in-flight per key                                  |
| **Parallel Consumer (PARTITION)**         | Same pool, `ProcessingOrder.PARTITION`                                                      | **per-partition** | `maxConcurrency=1000`; capped at partition count (8)                                  |
| **Reactor Kafka**                         | `Flux.parallel(N)` rails on a virtual-thread scheduler                                      | none              | `parallel(1000)` to match Parallel Consumer's pool size                               |
| **Atleon (PARALLEL)**                     | Alo `flatMap` on a virtual-thread-per-task scheduler                                        | none              | `Integer.MAX_VALUE` concurrency; 10,000-record in-flight limit (matches KPipe)        |
| **Atleon (KEY_ORDERED)**                  | Alo `groupByWithAutoComplete` with groups on a virtual-thread scheduler                     | **per-key**       | `Integer.MAX_VALUE` group concurrency; serial within a key                            |
| **Atleon (PARTITION)**                    | Alo `groupBy(ConsumerRecord::partition, Integer.MAX_VALUE)` with a virtual-thread scheduler | **per-partition** | Up to 8 partition workers; serial within a partition                                  |
| **Raw `KafkaConsumer` + virtual threads** | `Executors.newVirtualThreadPerTaskExecutor()` driven from a platform-thread poll loop       | none              | Unbounded virtual threads                                                             |

> **Which Parallel Consumer.** The arms use [`astubbs/parallel-consumer`](https://github.com/astubbs/parallel-consumer)
> 0.6.0.0, published as `bz.stub.parallelconsumer`. It is the maintained fork of `confluentinc/parallel-consumer`, which
> is no longer maintained. The fork is built against kafka-clients 3.9.2, and the benchmarks run every arm on 4.3.0.
> Captures up to 2026-12-26 used Confluent's 0.5.3.3, and their arms are called `confluent`, `confluentKey` and
> `confluentPartition`.
>
> **How many records at a time.** Parallel Consumer and Reactor Kafka process at most 1,000 records at a time, the value
> in the setup example of Parallel Consumer's README. Captures up to 2026-12-26 used 100. Parallel Consumer needs one
> platform thread for each record it processes, so the arms do not use the 10,000 of KPipe and Atleon.

Two axes to look at. **Threading model**: Loom-based (KPipe `PARALLEL`/`KEY_ORDERED`, Atleon, Reactor, share, raw) vs
platform-threaded (single-threaded, Parallel Consumer's three modes) — Loom absorbs blocking work; platform pools don't.
**Ordering coordination**: light (UNORDERED, KEY across many keys) vs heavy (PARTITION, one record at a time per
partition). `parallelConsumerPartition` runs on the library's default buffer, and its throughput hardly changes with the
work per record. The library's README advises setting `messageBufferSize` for this mode, so do not read that arm as what
the library can reach. At `workMicros=0` the suite measures framework overhead; at `workMicros=1000` it measures
blocking-work scheduling. Those two questions often have different winners.

Atleon's broker-backed partition arm sets `max.poll.records=50` and uses greatest-batch-lag polling. The parallel and
key-ordered arms use the receiver defaults for these settings. Both grouped arms use the default `innerPublishOn`
prefetch. All three use a 10,000-record active in-flight limit, matching KPipe's default high watermark, and the
explicit `AcknowledgementQueueMode.COMPACT_EAGER`. This mode compacts contiguous completed acknowledgments and
replenishes upstream demand when each record completes. KPipe releases processing capacity independently of ordered
offset advancement too, and resumes fetching one poll below the limit (10,000/9,500). Captures up to 2026-12-24 ran with
10,000/7,000. Historical captures may use different receiver settings; consult each capture's configuration notes when
interpreting runtime comparisons.

### Which arms track and commit offsets

| Arm                                   | Offset tracking                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| KPipe `PARALLEL` and `KEY_ORDERED`    | Track every record and commit the lowest-pending frontier through the default `KafkaOffsetManager`: every 30 seconds, on rebalance, and at shutdown                                                                                                                                                                                                                                                                                                                                                                            |
| Atleon                                | Acknowledges every record (`receiveManual` with Alo acknowledgement); the receiver commits acknowledged offsets in offset order every 5 seconds                                                                                                                                                                                                                                                                                                                                                                                |
| Reactor Kafka                         | Acknowledges every record through `ReceiverOffset.acknowledge()`, with `maxDeferredCommits` at its maximum: the receiver commits acknowledged offsets in order every 5 seconds and never stops polling to wait for a commit. Captures up to 2026-10-23 ran with it at 0, committing the latest acknowledged offset per partition, which is not a lowest-pending frontier. Later captures up to 2026-12-24 ran with it at 10,000, which made the arm wait for the 5 second commit at 0 and 100 µs, so those cells are not valid |
| Parallel Consumer                     | Tracks its own offsets and commits them with its default `PERIODIC_CONSUMER_ASYNCHRONOUS` mode every 5 seconds                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Kafka Share Consumer                  | Acknowledges each batch implicitly on the next `poll()`                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Single-threaded `KafkaConsumer`       | `commitSync()` after each batch                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Raw `KafkaConsumer` + virtual threads | Never commits                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |

Captures before 2026-10-22 ran KPipe without offset tracking: until #366, a KPipe consumer built without an explicit
`OffsetManager` neither tracked nor committed offsets, so those captures leave out a cost every other framework arm
pays. The raw loop pays none of it in any capture, which is part of the gap between it and KPipe.

### When each consumer is built

Every arm builds its Kafka consumer during setup, which is not measured. Captures up to 2026-12-24 measured the Atleon
and Reactor Kafka arms differently: both libraries build their consumer on subscribe, so those runs include the time it
takes to build one and the other arms don't.

### Apples-to-apples — read these comparisons honestly

The share consumer and the key-ordered dispatcher do **not** solve the same problem, so the suite pins every variable
except the consumption mechanism (same broker, same seeded data, same `workMicros`, same `@OperationsPerInvocation`
throughput metric, work fanned to virtual threads everywhere) and you read each pairing for what it actually isolates:

- **KPipe PARALLEL vs Share Consumer** is the fair head-to-head: both unordered, both at-least-once, both one process
  with virtual-thread fan-out. The only difference is the fetch+durability protocol — KPipe's fetch + lowest-pending
  offset commit vs the share-acquire + per-record acknowledgement path. The share arm's per-poll-batch barrier (process
  the batch, then poll again, which implicitly ACCEPTs it) is the honest cost of processing a share batch concurrently
  while staying at-least-once, not a handicap.
- **KPipe `PARALLEL` vs Atleon `atleonParallel`** compares unordered virtual-thread processing with different receiver
  and dispatch implementations. Include the polling and in-flight settings when reporting the result.
- **KPipe `KEY_ORDERED` vs Parallel Consumer KEY or Atleon `atleonKey`** compares per-key FIFO implementations: KPipe's
  per-key virtual-thread queues, Parallel Consumer's platform-thread pool with key gating, and Atleon's auto-completing
  Alo groups.
- **Compare matching ordering guarantees.** Use the unordered arms to measure unordered processing, the three
  key-ordered arms for per-key processing, and `atleonPartition` versus `parallelConsumerPartition` for per-partition
  processing. KPipe has no `PARTITION` mode. Comparing a grouped arm to an unordered arm also measures ordering cost.
- **Single process, not scale-out.** Every arm is one consuming process. This deliberately does **not** test the share
  consumer's headline feature — members beyond partition count — which would need a multi-instance share group. That's a
  separate experiment; the numbers here say nothing about it.

## JMH configuration

The Gradle JMH plugin is configured in `benchmarks/build.gradle.kts`. Defaults:

| Parameter              | Default              | Override                   |
| ---------------------- | -------------------- | -------------------------- |
| Warmup iterations      | 3                    | `-Pjmh.warmupIterations=N` |
| Measurement iterations | 5                    | `-Pjmh.iterations=N`       |
| Forks                  | 1                    | `-Pjmh.fork=N`             |
| Threads                | 1                    | `-Pjmh.threads=N`          |
| Benchmark mode         | `thrpt`              | n/a (per-benchmark)        |
| Time unit              | `s`                  | n/a                        |
| Failure handling       | `failOnError = true` | n/a                        |
| Forced GC              | `forceGC = false`    | n/a                        |
| Log level              | `WARN`               | n/a                        |
| Result format          | `TEXT`               | `-Pjmh.resultFormat=JSON`  |

JMH can run a full garbage collection before each iteration. It is off, because a running Kafka consumer does not get
one, and because it changes how often each arm collects while it is being measured. Every JMH capture up to and
including 2026-12-24 had it on, so compare a later capture with those with care.

The `jmh` Gradle task sets the log level to `WARN` for every arm. Each invocation creates a Kafka client, and at `INFO`
that client logs its whole configuration. What remains is one warning per KPipe invocation that reaches the in-flight
limit. Captures up to and including run [51900493638](https://github.com/eschizoid/kpipe/actions/runs/51900493638)
logged at `INFO`, and the number of lines written during the measurement differs per arm, so do not compare later
captures with those.

Per-benchmark overrides:

- `ParallelProcessingLatencyBenchmark` sets `Mode.SampleTime + Mode.AverageTime` and `OutputTimeUnit.MILLISECONDS` to
  publish percentile histograms.
- `BatchSinkLatencyBenchmark` parameterises over `batchSize × sinkLatencyMicros`.
- `ParallelProcessingBenchmark` parameterises over `workMicros` (`0 / 100 / 1000 / 10000 / 35000 / 50000 / 100000`). The
  bottom three values isolate framework overhead through 1ms blocking work; the upper four cover the 10-100ms regime
  that most real Kafka consumers actually live in (HTTP/DB hops).

### Recommended publishing run

A full local capture covers what the CI job cannot: every arm, each benchmark's full `workMicros` sweep (no `workMicros`
override — including the 10–100ms regime where most real consumers live), latency percentiles included, on a quiesced
box (no browser, no IDE indexing, mains power). Plan for a weekend, not an overnight: the single-threaded arm is the
long pole — 25k records × 100ms ≈ 42 min per iteration at the top cell, which at fork=5 is a multi-day tail (and why
this run cannot fit CI's 6-hour cap). To fit an actual overnight window, exclude the serial arm's pathological cells
with the include-regex trick from the CI section and capture `singleThread` separately at lower fork counts. Publish a
local capture as a supplement labeled with its machine; the numbers KPipe reports come from CI captures (see
[Which capture is the reference](#which-capture-is-the-reference)).

```bash
./gradlew :benchmarks:jmh \
  -Pjmh.includes='ParallelProcessingBenchmark|ParallelProcessingLatencyBenchmark' \
  -Pjmh.warmupIterations=15 \
  -Pjmh.iterations=5 \
  -Pjmh.fork=5 \
  -Pjmh.profilers='gc' \
  -Pjmh.resultFormat=JSON
```

Use 15 warmup iterations for `ParallelProcessingBenchmark`. The latency benchmark gets the same number when both run in
one command. After three, every fast arm is still speeding up while it is measured. In a
[run with 15](https://github.com/eschizoid/kpipe/actions/runs/51900493638), the KPipe and Atleon arms gained most of
their speed in the first ten. The KPipe arms still gained 5 to 13% from the first to the last measured iteration in five
of six cells, and Atleon parallel gained at most 2%. The arms do not process the same number of records in an iteration,
because closing the consumer takes part of the iteration in the KPipe arms and in the raw loop, but not in the Atleon
arms. An arm that is measured too early therefore loses more if it processes fewer records per iteration.

Use five forks wherever the run fits. The 2026-06-20 CI capture at fork=2 produced 25%+ error bars and two cells where
JMH could not compute a stable cross-fork stddev at all (`NaN` score-error). The CI job's limit is 360 minutes, the most
a GitHub-hosted job can run. With 15 warmup iterations and five forks, nine arms fit at one `workMicros` value, so
dispatch one run per value. Compare arms within a value only, because each run gets its own machine. Captures taken
under the earlier 180-minute limit used three forks for throughput and two for the latency benchmark. Every capture
states its fork count in its summary. The `gc` profiler adds allocation rate and GC count per benchmark — required input
to the "throughput vs allocation-cost" trade-off. Afterwards, copy `build/results/jmh/results.json` into a folder for
the capture's date, `results/YYYY-MM-DD/`, alongside a dated markdown snapshot per
[What to write down with every published number](#what-to-write-down-with-every-published-number).

### Quick smoke run (for local sanity-check)

```bash
./gradlew :benchmarks:jmh \
  -Pjmh.includes='ParallelProcessingBenchmark\.kpipe$' \
  -Pjmh.iterations=1 \
  -Pjmh.warmupIterations=1 \
  -Pjmh.fork=1
```

One iteration, one warmup, one fork, only the KPipe arm. Useful for verifying the harness didn't break after changes;
meaningless as a measurement. Note: `-Pjmh.includes` is a regex matched against the benchmark FQN — `@Param` values
(like `workMicros`) are **not** part of the FQN and can't be filtered through this property, so the smoke run exercises
all configured `workMicros` cells of the included arm. Swap `kpipe` for any other arm name (`share`, `kpipeKeyOrdered`,
`singleThread`, `parallelConsumerKey`, etc.) to spot-check that one.

### Running in GitHub CI (what fits, what doesn't)

The Benchmarks workflow runs on a shared 4-vCPU GitHub-hosted runner, and its captures are the reference for the numbers
KPipe reports (see [Which capture is the reference](#which-capture-is-the-reference)). Read ratios between arms of the
same run rather than absolute records/s. Two things bound what's runnable:

1. **`workMicros` is now overridable** via `-Pjmh.workMicros=<csv>` (wired to JMH `benchmarkParameters`). Empty = the
   benchmark's full `@Param` sweep (an overnight run); pass a subset for CI.
2. **The serial arms don't fit a high-`workMicros` run.** `singleThread` is serial (25k records × 100ms ≈ 42 min /
   iteration at `workMicros=100000`) and `parallelConsumerPartition` is capped at the partition count (8-way), so both
   blow past GitHub's 6-hour job cap in the `10ms–100ms` regime. Exclude them and the parallel arms fit.

**One run per `workMicros` value, for example at 100µs:**

```bash
# Leaves out singleThread, parallelConsumerPartition and atleonPartition. The `$` anchors keep `parallelConsumer` from also matching
# `parallelConsumerPartition` (JMH includes are substring regexes over the FQN, method name last).
gh workflow run benchmarks.yaml \
  -f includes='ParallelProcessingBenchmark\.(kpipe$|kpipeKeyOrdered$|parallelConsumer$|parallelConsumerKey$|reactor$|atleonParallel$|atleonKey$|raw$|share$)' \
  -f warmup=15 -f iterations=5 -f fork=5 -f profilers=gc -f workMicros=100
```

Arms and cells that do not fit the job limit, such as `singleThread` across the full sweep, can still be captured
locally. Label such captures by machine, as described in
[Which capture is the reference](#which-capture-is-the-reference).

### Latency percentiles

`ParallelProcessingLatencyBenchmark` declares `@BenchmarkMode({SampleTime, AverageTime})`. The Gradle config does
**not** set a global `benchmarkMode` (doing so would override that annotation and force throughput mode — which silently
happened in the first CI capture, producing no percentiles). To capture p50/p95/p99, just run the latency bench; its
annotation drives the mode:

```bash
./gradlew :benchmarks:jmh \
  -Pjmh.includes='ParallelProcessingLatencyBenchmark' \
  -Pjmh.fork=2 -Pjmh.resultFormat=JSON \
  -Pjmh.workMicros='100'
```

(fork=2 is also what fits the CI job for the latency benchmark today, so published CI percentiles come from a two-fork
run, and their summaries state the fork count.)

### Per-record latency harness (true tail latency)

`PerRecordLatencyHarness` measures how long each single record takes, which the JMH latency benchmark above does not. It
is a plain `main()` program, because JMH samples the duration of a method call and here one sample is a pair of
timestamps per record. The Latency workflow makes a capture: 20 runs, each on a runner of its own, and a summary with
error bars. It takes no inputs.

```bash
gh workflow run latency.yaml
```

One run on your own machine needs Docker and takes over half an hour with the defaults, which are shown here:

```bash
./gradlew :benchmarks:perRecordLatency \
  -Platency.arms=kpipeSequential,kpipeParallel,kpipeKeyOrdered,rawVirtualThreads \
  -Platency.loads=500:0:1000,500:1000:1000,500:10000:1000,500:10000:10 \
  -Platency.warmupSeconds=60 \
  -Platency.measuredSeconds=60 \
  -Platency.seed=1
```

A load is `records per second:microseconds of work:number of keys`. There is one more arm, `parallelConsumerUnordered`.
The results go to `benchmarks/build/results/per-record-latency/results.json` (`-Platency.output=<path>` to change it),
and `python3 benchmarks/graphs/summarize_latency.py <files>` puts 8 or more runs with different seeds together.

How it works:

- **Each arm and load gets a JVM of its own**, in random order, against one broker. No arm starts with code that another
  one has compiled.
- **Records arrive at random moments and with random keys**, both taken from the seed, so every arm of a run gets the
  same ones. Evenly spaced records hardly ever wait for each other, which hides what the modes differ in.
- **Latency starts when a record should have been sent**, not when it was. When the producer falls behind, the delay
  counts. Latency ends when the record's work is done.
- **Every sample is kept**, so the percentiles are exact.

Reading the numbers:

- Each figure is the median of the runs, with an interval that contains the true median with at least 99% confidence.
  One run counts as one observation, however many records it measured. The interval assumes no distribution. JMH's error
  does, and one shared runner that stalls for 100 ms makes it larger than the figure itself.
- An arm that has more than a second of records left to process cannot keep up with the load. It has no percentiles,
  because they would describe how long the run was. The summary says how many records it processed per second instead.
- The figures include the producer, the broker in Docker and the network between them, and so does `rawVirtualThreads`,
  a consumer without a framework that starts a virtual thread per record. It commits no offsets.
- What an arm adds to the raw consumer is not all overhead. In `SEQUENTIAL` a record waits for the ones before it, and
  in `KEY_ORDERED` for the ones with the same key. That wait is what the order costs, and it grows with the load.
- The producer and the consumer share a JVM, because `System.nanoTime()` values of two JVMs cannot be compared.
- The work is a wait, like a call to a database. Work that uses the CPU behaves differently once the cores are busy.
- The last column compares an arm with the raw consumer in the same run, so differences between machines cancel out.
- The line below the tables says how the median changed from the first to the second half of a measurement. A large
  change means that the warm-up was too short, or that an arm is slightly too slow for the load and falls behind.

## Which capture is the reference

The numbers KPipe reports in the README, the comparison graph and release notes come from captures run by the Benchmarks
workflow on a GitHub-hosted runner. Anyone can rerun the workflow on the same kind of machine, and every arm in a
capture runs in one job, so each ratio compares arms under the same conditions. New captures from other machines go in
`results/` with the machine in the file name (older captures name the machine in their environment table), and the
README links them and states when they disagree with the CI captures.

Because the runner is shared, two rules apply to anything reported from it:

1. Report ratios between arms of the same run, not absolute records/s compared across runs.
2. Two CI runs a day apart, which differed only in JMH version (1.36, then 1.37), gave KPipe ÷ Atleon ratios up to 0.3
   apart, and every throughput figure was higher in the second run. Whether the JMH version or the runner caused that is
   not yet known. Before claiming that one library leads, check that the two arms' 99.9% error bands do not overlap, or
   that the lead holds in at least two runs on the same JMH version.

## What to write down with every published number

A bench number without context is unverifiable. Each entry in `results/` should record:

1. **Date** — when the run completed.
2. **Hardware** — CPU model, core count, RAM. (Apple Silicon M2 Pro 10c/16GB, AWS m7i.4xlarge, GitHub Actions Linux
   runner spec, etc.)
3. **OS + kernel** — affects scheduler behaviour, especially for Loom.
4. **JDK build** — `java -version`. Loom semantics changed across 21 → 25. The CI captures from 2026-12-24 to 2026-12-30
   ran on GraalVM, and later ones run on Temurin.
5. **JMH config** — iterations / warmup / forks / profilers actually used.
6. **Benchmark scope** — which classes and which `@Param` cells.
7. **Result file** — the raw `results.json` or `results.text` from the run, committed alongside the summary.

## Reading the numbers

### Throughput mode (`ops/s`)

The `ParallelProcessingBenchmark` uses `@OperationsPerInvocation(TARGET_MESSAGES)` where `TARGET_MESSAGES = 25_000`. So
the JMH "ops/s" number is **records processed per second**.

Don't multiply by `TARGET_MESSAGES`. The `@OperationsPerInvocation` annotation already normalises.

### Sample-time mode (latency percentiles)

`ParallelProcessingLatencyBenchmark` reports per-op time in milliseconds. Same `@OperationsPerInvocation` so an "op" is
one record — but the sampled duration is the whole 25k-record drain, so its "percentiles" are **batch completion time
amortized per record**, not a per-record tail (the 2026-07-09 capture documents this). Do not quote them as "p99
latency"; for that, use the [per-record latency harness](#per-record-latency-harness-true-tail-latency). For true
per-record distributions:

- **p50** — typical record. Lower is better.
- **p95 / p99** — tail. This is what matters when SLA-bound consumers are involved.
- **p100 / max** — the worst observation in the run. Highly noisy; don't quote.

A runtime can win on average throughput while losing on p99 — `Flux.parallel(N)` schedules records in a fan-out / fan-in
pattern that produces good average throughput but occasional stragglers.

### Within-iteration vs cross-fork variance

The default `forks=1` means all iterations share the same JVM process. Cross-fork variance (JIT warmup differences, GC
profile differences across forks) doesn't get exposed. `forks=2` is the minimum that exposes cross-fork variance at all;
use five forks for published numbers wherever the run fits, and state the fork count where it does not (see
[Recommended publishing run](#recommended-publishing-run) and
[Which capture is the reference](#which-capture-is-the-reference); the 2026-06-20 fork=2 capture produced 25%+ error
bars and NaN score-errors).

## Caveats

A few things to keep in mind whenever you quote a number from this suite:

- **Broker runs in Docker (Testcontainers Kafka 4.3.0), not in-process.** That's the right call for a competitive bench
  — the broker isn't fighting consumers for cores — but it also means network IO is real (loopback to a container) and
  absolute numbers are still **lower than a production setup with a network broker on dedicated hardware**. The headline
  _ordering_ between runtimes is what's meaningful; absolute records-per-second is a function of how much of the host's
  cores Docker / the container runtime is giving the broker.
- **Single-broker, single-container.** No replication, no leader election, no rebalance under load. The broker container
  runs replication factor 1 and `min.insync.replicas=1`. Real failure modes won't show up.
- **Single payload size.** The seed payload is small JSON (~50 bytes). Reactor Kafka's parallel-rail strategy can behave
  differently under 10KB payloads.
- **Throughput and latency are separate questions.** The JMH suite measures how fast a backlog is worked off. How long a
  record takes at a steady rate is what the [per-record latency harness](#per-record-latency-harness-true-tail-latency)
  measures.
- **Docker overhead is real.** The first iteration of every trial pays the container-startup cost. JMH's warmup phase
  absorbs most of that; if you're spot-checking with `-wi 0`, expect the first measurement iteration to look slow.
- **Share-group setup is validated end-to-end (Docker, Kafka 4.3.0).** The share arm needs broker-side KIP-932 support
  (the `share` rebalance protocol + the `__share_group_state` topic, set via container env) and the share group's start
  offset reset to `earliest` (a group config set via Admin — the default `latest` would skip every seeded record and
  time the bench out). A smoke run confirmed the group forms, assigns all 8 partitions, and consumes the seeded records.
  If a future run regresses and the `share` cell times out, check those two things first: broker share coordinator logs,
  and whether `share.auto.offset.reset` took.
- **The `share` arm looks protocol-bound, not work-bound.** In the publishing runs (see
  `results/2026-05-29/2026-05-29.md` and `results/2026-05-30/2026-05-30.md`) its throughput is roughly flat across
  `workMicros` — the share-acquire/ack path (and `__share_group_state` writes per ack batch) dominates, not the
  per-record work. Tune poll batch size / ack batching and re-measure before quoting share numbers, and never read the
  share ↔ KEY_ORDERED gap as an ordering verdict — they are not rivals.

## When the numbers should change

Re-publish the results file when **any** of these change:

- A new runtime is added or an existing one is upgraded (Parallel Consumer version bump, Reactor Kafka version bump,
  Kafka client version bump).
- KPipe's hot-path code changes (offset manager, pipeline builder, consumer thread loop).
- The JMH config changes (different iteration count, different fork count).
- The hardware changes.

A single number without a date is misleading. The `results/` directory holds dated snapshots.
