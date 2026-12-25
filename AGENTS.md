# KPipe Architecture and Design Principles

This file is the long-term memory for working in this repo: the non-obvious invariants, the footguns that have already
burned us, and the architectural decisions that are not recoverable by reading the code. It is the agent-instructions
file for this repository — `.claude/CLAUDE.md` is a one-line pointer at it, so there is one copy and it is the one under
version control and open to review.

Things that _are_ recoverable from the code — type signatures, who calls what, package layout — are omitted on purpose,
because a second copy drifts from the first and the copy is the one that lies. Where a section restates something the
build already declares, the build is the authority and the section is a reading aid; the package ownership list below is
the standing example, and it had drifted in three places before anyone checked it against `module-info.java`.

When a claim here disagrees with the code, the code is right and this file is a bug. Fix it in the same change.

## Core invariants

- **Byte boundary at the consumer entry.** `KPipeConsumer` operates on `byte[]` values. Format SerDe lives inside the
  pipeline. Mixed wire formats and Confluent magic-byte prefixes are handled inside operators (`skipBytes(n)`), not at
  the consumer level. The key type parameter is gone — it was vestigial ceremony carrying a
  witness/deserializer-mismatch footgun, and it was deleted rather than deprecated. Keys are routing metadata
  (partitioning, KEY_ORDERED dispatch), and `KeyOrderedDispatcher` normalizes them internally (`byte[]` → `ByteBuffer`).
- **Single SerDe cycle per record.** Deserialize once → chain `UnaryOperator<T>` transforms on the typed object →
  serialize once. Never compose `Function<byte[], byte[]>` chains; that's the "SerDe tax" the typed pipeline was built
  to eliminate.
- **Lowest-pending-offset commits.** `PartitionOffsets` keeps each partition's unfinished offsets; offset 102 is not
  committed until 101 also finishes. This is what makes "at-least-once with parallel processing" honest.

## Coding standards

- **Java 25 triple-slash Javadoc** (`///`), markdown code blocks (`java ... `). No legacy `/** ... */` or HTML
  `<pre>{@code ... }</pre>`.
- **`final var` for locals** wherever possible. Exception: accumulator patterns inside loops
  (`var total = ...; for (var x : xs) total += x.foo();`) — the reassignment is the point.
- **`java.lang.System.Logger`** — not SLF4J, not direct Log4j. Keeps the core library dependency-free.
- **No `e.printStackTrace()`** — always use the logger.
- **No fully-qualified class names in code** — if you have to write `java.util.concurrent.ConcurrentHashMap` instead of
  just `ConcurrentHashMap`, add an import and reformat the code.

## Testing strategy

- **Unit tests**: `lib/{module}/src/test/java`. Focus on pure function transformations.
- **Integration tests**: `examples/{format}/src/test/java`.
- **Testcontainers** for end-to-end with Kafka / Schema Registry. Use a `CapturingSink` to verify the actual payload
  transformation.
- **Virtual-thread tests** use `Thread.ofVirtual()` directly (not `CompletableFuture`) with `CountDownLatch` for sync.
  Exercises real VT behaviour.

---

## §3 Virtual Threads + ScopedValue doctrine

VT is used everywhere (consumer poll → record processing). Per-record state is a `ScopedValue`, never a `ThreadLocal`:
`RecordContext` binds the record being processed and `TraceContext` binds its span. A scoped value follows the record
into `StructuredTaskScope` forks and cannot leak to another record on a reused thread, and it avoids the
inheritable-thread-local cost on a thread-per-record consumer. New per-record state follows the same rule.

## §5 Backpressure

`BackpressureController` decides from one signal in every processing mode: records in flight, buffered batch records
included, with a high watermark that is the limit and a low watermark one poll below it by default, so a consumer at its
limit fetches again as soon as there is room for a poll. The rule behind it is that a pause may only wait for work the
consumer holds itself. Never pause on consumer lag: a paused consumer fetches nothing, so its lag cannot fall and the
pause never ends. When buffered records are what keeps the count above the low watermark,
`KPipeConsumer.flushBatchesHoldingBackpressure` flushes them, because a paused consumer cannot fetch the records that
would fill the batch.

## §7 Pipeline builder

**One entry point.** `Pipeline.from(format)` starts every explicit pipeline and returns a `Pipeline.Builder<T>`, whose
constructor is package-private. Operators are plain `UnaryOperator<T>` values passed to `pipe`. A sink is a
`MessageSink<T>` passed to `toSink`, or several passed to `toMulti`. KPipe keeps no store of named operators or sinks.
Code that assembles a pipeline from configuration keeps its own `Map<String, UnaryOperator<T>>` and looks the names up
while it builds. A built `Pipeline` keeps no state of its own between records, so one instance can be passed to several
consumers. The pipeline keeps no metrics; the consumer counts every record in `MetricsSnapshot`.

## §8 Centralized error handling

Outside `toMulti`, which is best effort by design, a failure fails the record: it is retried, then handed to the error
handler and, when one is configured, the DLQ. An `Error` other than the JVM's own failures is not retried; it reaches
the error handler as an `UncaughtErrorException`. There is no operator or sink wrapper that logs a failure and passes
the record as delivered. Two hooks hear failures, both consumer-wide and both handed a `ProcessingError`:
`withErrorHandler` once per record that fails for good, and `onAttemptFailed` once per failed attempt at every stage.

## §9 Modular architecture

`kpipe-core` ← `kpipe-producer` ← `kpipe-consumer`. Each module is published individually to Maven Central;
`kpipe-consumer` transitively pulls the other two.

**Split-package rule (JPMS):** no two modules may export the same Java package. When a class references types from
another module, it stays in the module that owns those types.

Package ownership, as declared by the `exports` clauses in each `module-info.java`:

- `io.github.eschizoid.kpipe` → `kpipe-api`
- `io.github.eschizoid.kpipe.pipeline` → `kpipe-core`
- `io.github.eschizoid.kpipe.sink` → `kpipe-core` (this is where `MessageSink` and `CompositeMessageSink` live)
- `io.github.eschizoid.kpipe.producer`, `.producer.config`, `.producer.sink` → `kpipe-producer`
- `io.github.eschizoid.kpipe.consumer`, `.consumer.config` → `kpipe-consumer`
- `io.github.eschizoid.kpipe.health` → `kpipe-consumer`
- `io.github.eschizoid.kpipe.format.json` → `kpipe-format-json`
- `io.github.eschizoid.kpipe.format.avro` → `kpipe-format-avro`
- `io.github.eschizoid.kpipe.format.protobuf` → `kpipe-format-protobuf` (incl. the `ProtobufDescriptorCompiler` SPI)
- `io.github.eschizoid.kpipe.schemaregistry.confluent` → `kpipe-schema-registry-confluent`
- `io.github.eschizoid.kpipe.tracing` → `kpipe-tracing` (the `Tracer` SPI module — a root like `kpipe-core`)
- `io.github.eschizoid.kpipe.otel` → `kpipe-otel` (its only public type is `KPipeOtel`)
- `io.github.eschizoid.kpipe.test` → `kpipe-test`

`kpipe-format-protobuf-confluent` ships the shaded Confluent compiler impl and is an automatic module, so it declares no
`exports` and does not appear above. `kpipe-bom` publishes no packages.

**Facade opt-in (1.18.0):** `kpipe-api` `requires static` the JSON/Avro/Protobuf format modules — formats are opt-in, so
a consumer only pulls the format it actually uses (§19).

## §10 Metrics

The consumer counts every record once, in `ConsumerCounters`. `KPipeConsumer.metrics()` / `Handle.metrics()` return a
typed `MetricsSnapshot` read from there, including each topic's lag. The poll loop reads it at most once a second: from
the client's fetch state for fetching partitions, and from the broker's end offsets (100 ms timeout) for paused ones,
whose fetch state stops moving.

Export is opt-in through a `MetricsExporter` passed to `.withMetrics(...)`. `kpipe-otel` is the only module that brings
`opentelemetry-api`; the user adds an SDK (`opentelemetry-sdk`) and an exporter (Prometheus, OTLP). The same module
holds the OpenTelemetry tracer. `KPipeOtel.metrics(otel)` returns an exporter with one OTel batch callback that reads
every live consumer's `MetricsSnapshot`, so each consumer reports the numbers its `Handle.metrics()` returns. One
exporter serves any number of consumers (create one per `OpenTelemetry` and share it, since its callback stays
registered with the SDK): `start` returns each consumer's `Export`, which the consumer closes after flushing batches,
committing offsets and closing the DLQ producer. Closing moves the consumer's final counts into retired totals the
callback keeps reporting, so counters never go down. Without an exporter nothing is exported.

There are no producer metrics: a DLQ write counts as `dlq.sent` / `dlq.failed`, and a `KafkaMessageSink` send, which
waits for the broker's ack, counts as processed or failed.

| Instrument                                                                             | Type                       |
| -------------------------------------------------------------------------------------- | -------------------------- |
| `kpipe.consumer.records.{received,processed,filtered,failed,retries}`                  | counter, per topic         |
| `kpipe.consumer.dlq.{sent,failed}`                                                     | counter, per topic         |
| `kpipe.consumer.records.in_flight`                                                     | up-down counter            |
| `kpipe.consumer.lag`                                                                   | up-down counter, per topic |
| `kpipe.consumer.processing.duration` (seconds)                                         | histogram, per topic       |
| `kpipe.consumer.backpressure.{pauses,time}`                                            | counter                    |
| `kpipe.consumer.circuit_breaker.{trips,open_time}`                                     | counter                    |
| `kpipe.consumer.circuit_breaker.state` (consumers per state)                           | up-down counter            |
| `kpipe.consumer.offsets.{commits,commit_failures}` (default offset manager only)       | counter                    |
| `kpipe.consumer.poll.failures`                                                         | counter                    |
| `kpipe.consumer.unhealthy`                                                             | up-down counter            |
| `kpipe.schema_registry.cache.{hits,misses,size}` (via `KPipeOtel.schemaRegistryCache`) | counter / gauge            |

Log-based fallback: `withMetricsLog(Duration)` writes one `key=value` line per interval to the
`io.github.eschizoid.kpipe.metrics.log` logger, plus a final line at close after the last flush.

## §11 KPipeConsumer concurrency & safety patterns

- **State machine.** All transitions use single-read `compareAndSet` — read once into a local, decide, CAS. Never two
  sequential CAS calls (double-CAS window). Shared helper `transitionToClosing()` is used by `close()` and
  `uncaughtExceptionHandler`.
- **Error handler safety.** Every `errorHandler.accept()` call site is wrapped in try-catch. A throwing user callback
  must never crash the consumer thread, leak in-flight counts, or skip offset marking. When `markOffsetProcessed()` is
  called on the per-record error paths (`handleProcessingError`, batch callback) it is always called **before**
  `errorHandler.accept()`. Exceptions where it is NOT called at all: (1) `handleParallelRejection` (executor rejected a
  record during shutdown) skips both — the record never started processing, and at shutdown re-fetch on restart is the
  right recovery, not a poisoned mark; (2) **DLQ send failure** — when a DLQ is configured but `sendToDlq` returns
  `false`, the record is neither processed nor durably parked, so the offset is left pending (reprocessed on restart)
  and the `dlqFailed` counter is incremented. A down DLQ stalls the commit point rather than silently dropping; the
  consumer is not paused and keeps fetching. The no-DLQ-configured path still marks (log-and-advance is the caller's
  explicit opt-in).
- **Shutdown guarantee.** `state.set(CLOSED)` lives in a nested `finally` inside the consumer thread's outer `finally`.
  Even if `kafkaConsumer.close()` throws, the consumer always reaches terminal state.
- **Paused = keep polling.** A paused consumer does not park: each iteration flushes commands, defensively re-issues
  `pause(assignment())` (per-partition pause doesn't survive revoke/assign, and this closes the
  state-flipped-before-command-queued race), then polls normally. Paused partitions fetch nothing, but the poll (a)
  keeps group membership alive — Kafka's pause+poll contract, which kills the silent `max.poll.interval.ms` eviction for
  ALL pause sources, and (b) bounds the iteration to `pollTimeout` so `tickBackpressure` re-evaluates on a fixed
  cadence. A failed poll is the exception: the loop then waits up to 10 seconds, in short parks that check
  `isRunning()`, before it polls again. Records slipping through a mid-poll rebalance are processed, never dropped
  (positions already advanced; dropping would lose data on commit). Resume latency is ≤ `pollTimeout` (100ms default)
  rather than an instant unpark; the remaining unparks (pause and resume edges, `close`) are best-effort latency nudges
  for the teardown-drain `parkNanos` path, and `wakeIfBackpressureDrained` ends an in-flight backpressure wait early
  (see the load-drop callback below).
- **Pipeline null handling.** A null, empty or too-short record value throws `MalformedRecordException` (not retried)
  with a message naming which. Null `process()` result is intentional filtering — mark offset processed, count as
  success, no error.
- **Metrics snapshots.** `metrics()` returns an immutable `MetricsSnapshot` record.
- **Thread-safety boundaries.** `processCommands()` is package-private — external callers can't invoke
  `kafkaConsumer.pause()`/`resume()`/`commitSync()` from arbitrary threads. `isRunning()` snapshots `state.get()` into a
  local before comparing.

## §12 Explicit pipeline error semantics — no silent failures

**Doctrine:** `Pipeline.process()` returns sealed `Result<T>` (`Passed | Filtered | Failed`). The three outcomes are
distinct compiler-enforced types — the §12 rule moved from "convention" to "guarantee enforced by exhaustive pattern
matching" in 1.13.0.

**Real-world burn:** before 1.9, `apply()` caught all exceptions and returned `null`, and the downstream consumer
treated `processed == null` as intentional filtering and incremented `messagesProcessed` — masking deserialization
errors as successes. Discovered during a Grafana session: protobuf seed messages all failed deserialization
(`skipBytes(5)` was wrong) but were reported as processed. The only signal was `messagesProcessed` rising while
`sinkInvocationCount` stayed at 0.

**Invariants:**

- **Bad bytes throw `MalformedRecordException`, which is not retried.** It extends `NonRetryableException`. Every
  read-path failure that the same bytes would hit again throws it: a null, empty or too-short value (the built
  pipeline's `deserialize` never returns null), a bad Confluent envelope, a bad Protobuf message index, and a decode
  failure in JSON, Avro or Protobuf. `PipelineDiagnostics.wrap` keeps the type when it adds the hex dump. Two boundaries
  are deliberate: a `SchemaResolver` failure propagates unchanged and is retried, and so does a schema text that does
  not parse or compile, because both come from the registry side. **Write-path** `serialize` failures stay
  `RuntimeException`.
- `process()` returns `Result.Passed` / `Result.Filtered` / `Result.Failed(cause)`. `Result.filtered()` is a **shared
  singleton** to avoid per-record allocation; `Passed` and `Failed` allocate one record per call.
- Operators (`UnaryOperator<T>`) still return `T` or null-for-filter — `Result` wrapping lives at the pipeline level.
  `Pipeline.Builder.build()` catches `RuntimeException` from operators → `Result.failed(...)`; null returns →
  `Result.filtered()`.
- **No byte-level convenience entry points.** Callers do `deserializeOrFail(bytes)` then `switch (process(value))`
  directly — the architecture-deepening pass removed the legacy `apply` / `processToSink` / `processToValue` shims that
  unwrapped `Result` back to null-for-filter / rethrow-for-failure. Recreating that overloaded-null shape would defeat
  the type-level enforcement §12 exists for.

**Generalizable rule:** when composing `Function<T, R>` chains, never use `null`/`Optional.empty()` to signal both
"filtered" and "failed." Model them as distinct types or distinct exceptions. **Triage heuristic:** when a "processed"
counter rises but downstream invocations stay at 0, suspect overloaded null semantics first.

## §13 Fluent facade (1.10.0+)

**Layered API.** Two public surfaces:

1. **`io.github.eschizoid.kpipe.KPipe.json/avro/protobuf/bytes/custom(...)`** — fluent, immutable, returns `Stream<T>` →
   `Sink<T>` → `Handle`. The 80% path. The `custom(topic, props, format)` overload accepts any user-supplied
   `MessageFormat<T>` for payload types not covered by the bundled format modules.
2. **`Pipeline.from(format)` + `KPipeConsumerBuilder`** — explicit, multi-step. The 20% path.

**Immutability contract.** `DefaultStream` is a Java record; every fluent method returns a NEW instance carrying updated
config. Operators are stored as `List.copyOf(...)`. Branching from a common root is safe: `s.pipe(a)` and `s.pipe(b)`
produce independent streams. Adding a new fluent setter is a one-place change: declare the component, add the `with*`
method, reference in `DefaultSink.buildPipeline` if it affects pipeline construction.

`Handle` is `AutoCloseable` with a default `close()` that calls `shutdownGracefully(Duration.ofSeconds(5))`. `metrics()`
returns a `MetricsSnapshot` record.

## §14 Audit-derived concurrency patterns

These came out of deep internal audit work — preserve across the codebase.

- **Atomic remove-if-empty on `ConcurrentHashMap` of mutable collections.** Never do
  `if (set.isEmpty()) map.remove(key)` after a separate `set.remove(value)` — non-atomic, a concurrent `computeIfAbsent`
  can repopulate the set between the check and the map removal. Use
  `map.computeIfPresent(key, (k, v) -> { v.remove(value); return v.isEmpty() ? null : v; })`. The bucket lock makes the
  whole sequence atomic.
- **`ConcurrentSkipListSet.first()` is a check-then-act trap.** `if (!set.isEmpty()) set.first()` can throw
  `NoSuchElementException` under contention. Wrap in `safeFirst` returning `null` on `NoSuchElementException`. Same for
  `last()`.
- **`(Properties) parent.clone()`, NOT `new Properties(parent)`.** The latter makes parent a _fallback for
  `getProperty()`_, not a copy. `putIfAbsent` operates on the new instance only and silently shadows parent entries.
  Always `clone()` when deriving a copy.
- **CAS-to-CAS happens-before doesn't extend to post-CAS field writes.** If `start()` does `state.compareAndSet(...)`
  then assigns `scheduler = ...`, a concurrent `close()` doing its own CAS is NOT guaranteed to see `scheduler`. Mark
  such fields `volatile`, or move the assignment inside the CAS-protected critical section.
- **`Kafka.endOffsets(...)` without a `Duration`** uses `default.api.timeout.ms` (60s default). On a hot path, a slow
  broker stalls the entire consumer. Always pass a bounded timeout.
- **`catch (Exception) { return defaultValue; }` is a silent-failure trap.** Never swallow without logging at WARNING.
  If you catch `InterruptException` (Kafka) or `InterruptedException`, **always** call
  `Thread.currentThread().interrupt()` to restore the flag.
- **Don't expose internal counters through public APIs.** A method taking `AtomicLong` for "optionally update this
  counter on success" leaks implementation detail. Return `boolean` and let the caller update its own counter.

## §15 Multi-topic dispatch (1.11.0)

One `KPipeConsumer`, one Kafka consumer, one consumer-group, one offset manager. Either a single shared pipeline across
N topics (homogeneous, `Builder.withPipeline(...)`) or a per-topic pipeline map (heterogeneous,
`Builder.withPipelines(Map)`).

**Unrouted-topic policy.** If a record arrives for a topic with no registered pipeline (rebalance race, config error):
**drop + log at WARNING + mark offset processed.** Never throw (would crash the consumer thread for a config error) and
never DLQ (no per-topic DLQ exists). The "mark processed" part is critical — without it, the same record gets re-fetched
forever.

**Config-error rejection.** Mixing `withTopic`/`withTopics` with `withPipelines` is rejected as a config error (silent
override would mask user mistakes).

## §16 No-deprecation policy

When a public API has to go: **delete it and migrate all callers in the same PR.** No `@Deprecated`, no `@deprecated`
Javadoc, no `since = "..."`.

**Reasoning:** deprecation cycles bloat the surface, train users to ignore warnings, and rot in place when the promised
"removal in next major" never happens. The PR description mentions the removal explicitly so callers always have a
working reference.

**This rule expires at 2.0.** It favours the codebase over its users, which is right while the API is still finding its
shape and wrong once people depend on it. `docs/VERSIONING.md` is the written promise: minors may remove public API
through 1.x with a migration table in the release notes; 2.0 onward is strict semver with a deprecation cycle. That
document also fixes the public / SPI / internal boundary. Note what does **not** draw it: every package in every module
here is exported and there are no qualified exports anywhere, so the `exports` clauses hide nothing and cannot be read
as the API surface. Package-private is the real internal boundary — which is why types like `KeyOrderedDispatcher`,
`OffsetLedger` and `PartitionOffsets` carry no guarantees despite the modules around them being fully open. Keep that
document current when the surface moves; it is the only page an evaluator reads before deciding whether to depend on
this.

## §17 Core ↔ Facade capability mapping

Source of truth for which capabilities are on the fluent facade (`KPipe.X(...)` → `Stream<T>` → `Sink<T>` → `Handle`,
plus `KPipe.multi(props)` → `MultiBuilder`) versus only via the explicit API (`Pipeline.from(format)` +
`KPipeConsumerBuilder`).

When adding a new consumer/builder feature: decide whether it belongs on the 80% path (add to `Stream<T>` and
`MultiBuilder`) or stays as an escape hatch (explicit-only). Update this table in the same PR. Rows in **bold** are
deliberately escape-hatch-only.

| Capability                                     | Source module                                                                                   | Facade path                                                                                                                            | Explicit-API path                                                                                                                  | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ---------------------------------------------- | ----------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Format selection                               | `kpipe-format-*`                                                                                | `KPipe.json/avro/protobuf/bytes/custom(...)`                                                                                           | `Pipeline.from(format)`                                                                                                            | Custom format: pass any `MessageFormat<T>` to `KPipe.custom(topic, props, format)` for the fluent path, or to `Pipeline.from(format)` for the explicit path.                                                                                                                                                                                                                                                                                                                                                                |
| Topic subscription (homogeneous)               | `kpipe-consumer`                                                                                | `KPipe.X(topic, props)`                                                                                                                | `Builder.withTopic(s) / withTopics(...)`                                                                                           | One topic-set, one shared pipeline.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Topic subscription (heterogeneous)             | `kpipe-consumer`                                                                                | `KPipe.multi(props).json(...).avro(...)...start()`                                                                                     | `Builder.withPipelines(Map<String, Pipeline<?>>)`                                                                                  | Per-topic dispatch (§15).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Operator chain (`pipe/filter/peek/when`)       | `kpipe-core`                                                                                    | `Stream.pipe / filter / peek / when`                                                                                                   | `Pipeline.from(format).pipe / filter / peek / when`                                                                                | Identical operator semantics.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Custom terminal sink                           | `kpipe-core`                                                                                    | `Stream.toCustom(MessageSink<T>)`                                                                                                      | `Pipeline.from(format).toSink(MessageSink<T>)`                                                                                     | Any `MessageSink<T>`; facade also offers `.toConsole()`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| Change the key or add a header                 | `kpipe-core`                                                                                    | `Stream.rekey / rekeyString / withHeader`                                                                                              | `Pipeline.from(format).rekey / rekeyString / withHeader`, or `RecordContext.rekey(...)` / `withHeader(...)` as operators           | Lasts for the rest of the attempt; the consumed record, `KEY_ORDERED` dispatch, the error handler and the DLQ keep the consumed key and headers.                                                                                                                                                                                                                                                                                                                                                                            |
| Produce to a Kafka topic                       | `kpipe-producer`                                                                                | `Stream.toKafka(topic)`                                                                                                                | `KafkaMessageSink.of(producer, topic, serializer)`                                                                                 | Keeps each record's key and headers, after any `rekey` or `withHeader`; the facade builds the producer from the consumer properties and shares it with the DLQ. Each record carries the trace of the record it came from, read from `TraceContext.current()`.                                                                                                                                                                                                                                                               |
| Read the record (key, headers, topic, offset)  | `kpipe-core`                                                                                    | `RecordContext.current()` inside any operator or sink                                                                                  | Same                                                                                                                               | Bound per processing attempt on the processing thread; throws elsewhere. A batch sink reads `RecordContext.currentBatch()` instead.                                                                                                                                                                                                                                                                                                                                                                                         |
| Multi-sink fanout                              | `kpipe-core`                                                                                    | `Stream.toMulti(sinks...)`                                                                                                             | `Pipeline.from(format).toMulti(...)` or `new CompositeMessageSink<>(...)`                                                          | Best-effort delivery; per-sink errors logged + suppressed.                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Batch sink (size + age flush)                  | `kpipe-core`                                                                                    | `Stream.toBatch(BatchSink<T>, BatchPolicy)`                                                                                            | `Builder.withBatchPipeline(topic, pipeline, sink, policy)` (multi-call for heterogeneous batch)                                    | `BatchSink<T>` returns `BatchResult` for per-record DLQ; `BatchSink.ofVoid(consumer)` wraps void-style sinks (whole-batch DLQ on throw). Both sequential and parallel modes. See §18.                                                                                                                                                                                                                                                                                                                                       |
| Batch sink (multi-topic via `MultiBuilder`)    | `kpipe-api`                                                                                     | `KPipe.multi(props).json(topic, s -> s.toBatch(sink, policy))...start()`                                                               | `Builder.withBatchPipeline(...)` × N                                                                                               | One consumer-group, mixed batch + non-batch routes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Skip wire-format prefix                        | `kpipe-core`                                                                                    | `Stream.skipBytes(int)`                                                                                                                | `Pipeline.Builder.skipBytes(int)`                                                                                                  | Confluent envelope: 5 (Avro) / 6 (Proto single-msg).                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Confluent SR per-record auto-lookup (Avro)     | `kpipe-format-avro` + `kpipe-schema-registry-confluent`                                         | `KPipe.avro(topic, props, resolver)` / `MultiBuilder.avro(topic, resolver, cfg)` / `Stream.withSchemaRegistry(SchemaResolver)`         | `AvroFormat.withRegistry(SchemaResolver)`                                                                                          | Reads the 5-byte wire envelope, caches schemas by ID (immutable in SR; no TTL). Schema parser bundled in `kpipe-format-avro`, so no `-confluent` module needed. See §19.                                                                                                                                                                                                                                                                                                                                                    |
| Confluent SR per-record auto-lookup (Protobuf) | `kpipe-format-protobuf` + `kpipe-format-protobuf-confluent` + `kpipe-schema-registry-confluent` | `KPipe.protobuf(topic, props, resolver)` / `MultiBuilder.protobuf(topic, resolver, cfg)` / `Stream.withSchemaRegistry(SchemaResolver)` | `ProtobufFormat.withRegistry(SchemaResolver)`                                                                                      | Mirror of the Avro row. Reads the 6-byte envelope (magic + id + message-index varints), compiles `.proto` text → `Descriptor` via the `ProtobufDescriptorCompiler` discovered from the opt-in shaded `kpipe-format-protobuf-confluent` (protobuf-java has no `.proto` parser). Proven wire-compatible with Confluent's `KafkaProtobufSerializer`. See §19.                                                                                                                                                                  |
| Retry policy                                   | `kpipe-consumer`                                                                                | `Stream.withRetry(int, Duration)` / `MultiBuilder.withRetry(...)`                                                                      | `Builder.withRetry(int, Duration)`                                                                                                 |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Circuit breaker                                | `kpipe-consumer`                                                                                | `Stream.withCircuitBreaker(CircuitBreakerController)` / `MultiBuilder.withCircuitBreaker(...)`                                         | `Builder.withCircuitBreaker(CircuitBreakerController)`                                                                             | Rolling-window failure-rate trip. CLOSED → OPEN once both `windowSize` samples and `failureThreshold` rate are met. OPEN → HALF_OPEN via a one-shot scheduled task after `openDuration` (no periodic tick — the delay encodes the threshold). HALF_OPEN → CLOSED on next success, → OPEN on next failure (window restarts). End-to-end coverage in `KPipeCircuitBreakerIntegrationTest`.                                                                                                                                    |
| Backpressure (default watermarks)              | `kpipe-consumer`                                                                                | `Stream.withBackpressure()` / `MultiBuilder.withBackpressure()`                                                                        | `Builder.withBackpressure()`                                                                                                       | Defaults: pause 10k, resume 7k.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Backpressure (custom watermarks)               | `kpipe-consumer`                                                                                | `Stream.withBackpressure(high, low)` / `MultiBuilder.withBackpressure(high, low)`                                                      | `Builder.withBackpressure(high, low)`                                                                                              | Counted in records in flight (§5).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Processing mode                                | `kpipe-consumer`                                                                                | `Stream.withProcessingMode(ProcessingMode)`                                                                                            | `Builder.withProcessingMode(ProcessingMode)`                                                                                       | Three modes: `SEQUENTIAL`, `PARALLEL` (default), `KEY_ORDERED` (per-key serial via `KeyOrderedDispatcher`). See §20.                                                                                                                                                                                                                                                                                                                                                                                                        |
| Key-ordered LRU cap                            | `kpipe-consumer`                                                                                | `Stream.withKeyOrderedMaxKeys(int)`                                                                                                    | `Builder.withKeyOrderedMaxKeys(int)`                                                                                               | Default 10,000 distinct keys held in memory. Only meaningful for `KEY_ORDERED`. Null-keyed records share a single sentinel queue.                                                                                                                                                                                                                                                                                                                                                                                           |
| OTel/custom metrics                            | `kpipe-otel`                                                                                    | `Stream.withMetrics(metrics)` (one shared `KPipeOtel.metrics(otel)`) / `MultiBuilder.withMetrics(...)`                                 | `Builder.withMetrics(MetricsExporter)`                                                                                             | Single-format and multi-topic both supported.                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Tracing                                        | `kpipe-otel` + `kpipe-tracing`                                                                  | `Stream.withTracer(Tracer)` / `MultiBuilder.withTracer(Tracer)`                                                                        | `Builder.withTracer(Tracer)`                                                                                                       | `Tracer` is the SPI, in its own module `kpipe-tracing` (package `io.github.eschizoid.kpipe.tracing`). It is a functional interface that starts one span per consumed record, continuing the trace in the record's headers. `KPipeOtel.tracer(OpenTelemetry)` in `kpipe-otel` implements it through the instance's text-map propagator. The consumer binds the record's span in `TraceContext`, and Kafka sinks and the DLQ write it into the headers of the records they send. The default, `Tracer.noop()`, costs nothing. |
| Custom error handler                           | `kpipe-consumer`                                                                                | `Stream.withErrorHandler(...)` / `MultiBuilder.withErrorHandler(...)`                                                                  | `Builder.withErrorHandler(ErrorHandler)`                                                                                           | Default logs at WARNING (§11). Facade handler is `Consumer<KPipeConsumer.ProcessingError>`.                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Dead-letter topic                              | `kpipe-consumer`                                                                                | `Stream.withDeadLetterTopic(String)` / `MultiBuilder.withDeadLetterTopic(String)`                                                      | `Builder.withDeadLetterTopic(String)` / `Builder.withDeadLetterQueue(String, KPipeProducer)`                                       | One DLQ for the whole consumer (no per-route DLQ). The two-arg builder form pairs the topic and a pre-built producer atomically — preferred over calling `withDeadLetterTopic` and `withKafkaProducer` separately because it makes the producer's role (DLQ-specific, not generic) explicit and stops the two settings from drifting out of sync.                                                                                                                                                                           |
| Poll timeout                                   | `kpipe-consumer`                                                                                | `Stream.withPollTimeout(Duration)` / `MultiBuilder.withPollTimeout(Duration)`                                                          | `Builder.withPollTimeout(Duration)`                                                                                                | Default 100ms.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Offset commit interval                         | `kpipe-consumer`                                                                                | `Stream.withCommitInterval(Duration)` / `MultiBuilder.withCommitInterval(Duration)`                                                    | `Builder.withCommitInterval(Duration)`                                                                                             | Default 30 seconds. Configures the default `KafkaOffsetManager`; rejected alongside a custom `OffsetManager`.                                                                                                                                                                                                                                                                                                                                                                                                               |
| Lifecycle handle                               | `kpipe-api`                                                                                     | `Handle.health / metrics / awaitShutdown / close`                                                                                      | `KPipeConsumer.start / awaitShutdown / shutdownGracefully / awaitDispatchIdle`                                                     | `Handle` is `AutoCloseable` (5s graceful default). Since 1.13: consumer hosts the lifecycle directly — no separate `KPipeRunner`.                                                                                                                                                                                                                                                                                                                                                                                           |
| **External offset store**                      | `kpipe-consumer`                                                                                | `Stream.withOffsetStore(OffsetStore)` / `MultiBuilder.withOffsetStore(OffsetStore)`                                                    | `Builder.withOffsetStore(OffsetStore)`                                                                                             | Keeps committed offsets in a database instead of Kafka; the default manager still computes the frontier. Rejected alongside a custom `OffsetManager`.                                                                                                                                                                                                                                                                                                                                                                       |
| **Custom `OffsetManager`**                     | `kpipe-consumer`                                                                                | — (escape hatch only)                                                                                                                  | `Builder.withOffsetManager(OffsetManager)` / `Builder.withOffsetManagerProvider(Function<Consumer<byte[],byte[]>, OffsetManager>)` | Replaces frontier tracking too. The `Provider` form gets the Kafka consumer to build a manager around it; only the consumer thread may call that consumer, so timed commits go through `Builder.getCommitExecutor()`. `build()` rejects both forms together (`IllegalArgumentException`) and a second `build()` reusing one `withOffsetManager` instance (`IllegalStateException`).                                                                                                                                         |
| **Custom Kafka `Consumer` factory**            | `kpipe-consumer`                                                                                | —                                                                                                                                      | `Builder.withConsumer(Supplier<Consumer<byte[],byte[]>>)`                                                                          | Test seam / SSL configurators.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| **Custom DLQ `KafkaProducer`**                 | `kpipe-producer`                                                                                | —                                                                                                                                      | `Builder.withKafkaProducer(Producer<byte[],byte[]>)` / `Builder.withKafkaProducer(KPipeProducer<byte[],byte[]>)`                   | Override default producer for the DLQ. Use the `Producer` overload to hand in a raw Kafka producer; use the `KPipeProducer` overload to share an already-wrapped instance. Either way, each DLQ record carries the failed record's trace.                                                                                                                                                                                                                                                                                   |
| **Rebalance listener**                         | `kpipe-consumer`                                                                                | —                                                                                                                                      | Owned by `OffsetManager` — override `OffsetManager.createRebalanceListener()` in a custom manager                                  | No standalone `withRebalanceListener` — the Builder sets it from whatever `OffsetManager` is registered. External offset commit hooks live alongside that manager.                                                                                                                                                                                                                                                                                                                                                          |
| **Custom command queue**                       | `kpipe-consumer`                                                                                | —                                                                                                                                      | `Builder.withCommandQueue(Queue<ConsumerCommand>)`                                                                                 | Test seam (rarely needed).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Thread/executor termination                    | `kpipe-consumer`                                                                                | `Stream.withThreadTerminationTimeout(Duration)` / `.withWaitForMessagesTimeout(Duration)`, and the `MultiBuilder` mirrors              | `Builder.withThreadTerminationTimeout / withWaitForMessagesTimeout`                                                                | Shutdown tuning; operational rather than pipeline shape, so it lives on both surfaces. The executor-drain timeout stays non-tunable at `ConsumerDefaults.EXECUTOR_TERMINATION`.                                                                                                                                                                                                                                                                                                                                             |
| Metrics log + shutdown hook                    | `kpipe-consumer`                                                                                | `Stream.withMetricsLog(Duration)` / `.withShutdownHook(boolean)`, and the `MultiBuilder` mirrors                                       | `Builder.withMetricsLog(Duration) / withShutdownHook(true)`                                                                        | The log-based path for deployments without OTel — independent of `withMetrics`. One `key=value` line per interval to the `io.github.eschizoid.kpipe.metrics.log` logger, plus a final line at close. The shutdown hook covers SIGTERM, which try-with-resources on `Handle` does not.                                                                                                                                                                                                                                       |
| **Health endpoint**                            | `kpipe-consumer`                                                                                | compose it from `Handle`                                                                                                               | `HttpHealthServer.fromEnv(...)`                                                                                                    | Not a facade gap: `fromEnv` takes a `HealthSnapshot` supplier and reads host/port/path from the environment, so a facade user wires `HttpHealthServer.fromEnv(handle::health, "app")` alongside the handle; each probe reads one snapshot. It is a separate process concern, not pipeline configuration.                                                                                                                                                                                                                    |
| In-flight drain                                | `kpipe-consumer`                                                                                | `Handle.shutdownGracefully(Duration)`                                                                                                  | `KPipeConsumer.awaitDispatchIdle(Duration) / shutdownGracefully(Duration)`                                                         | `awaitDispatchIdle` waits for dispatched records only: buffered batch records never flush mid-drain, so waiting on them would only burn the timeout. `shutdownGracefully` then closes, which flushes them, and returns `true` only when nothing is left in flight, buffered records included.                                                                                                                                                                                                                               |
| **Pre-built `Pipeline`**                       | `kpipe-core`                                                                                    | —                                                                                                                                      | `Pipeline.from(format)...build()`, then `Builder.withPipeline(pipeline)` on each consumer                                          | One built pipeline passed to several consumers. Build it once and hand the same instance to each `KPipeConsumer.builder()`.                                                                                                                                                                                                                                                                                                                                                                                                 |

## §18 Batch sink architecture (1.12.0)

- **One `BatchSink<T> extends Function<List<T>, BatchResult>`.** Implementations that report per-record outcomes return
  `BatchResult` directly; void-style consumers wrap with `BatchSink.ofVoid(consumer::accept)` — normal return →
  `BatchResult.allSucceeded(size)`, throw → `BatchResult.allFailed(size, e)`. **No separate `PartialBatchSink`** — the
  void shape is just a special case (collapsed in 1.12.0).
- **Coverage contract enforced.** A `BatchResult` whose `succeededIndexes` ∪ `failedByIndex.keys()` doesn't cover every
  `[0, batchSize)` is a contract violation. `BatchPipelineWrapper` flags missing indexes with a synthetic
  `IllegalStateException` and routes them to the DLQ rather than silently marking them processed (§12). Out-of-range
  indexes are logged at WARNING; a `null` `BatchResult` is treated as whole-batch failure.
- **`BatchPipelineWrapper` owns buffer + lock + gauge + age-tick.** One wrapper per topic; a single `ReentrantLock`
  serializes `enqueue` / `tick` / `close` / `flushLocked`, and one flush per topic is in flight at a time. What runs
  under that lock is now deliberately split. `flushLocked` calls the user's `BatchSink` while holding it and then
  returns the per-record outcome dispatch to its caller, which runs it **after** releasing the lock. The sink keeps the
  lock because `BatchSink`'s contract promises implementers that flushes never overlap; it is arbitrary user code of
  unbounded duration, and that, not any assumption that it performs I/O, is why holding the lock across it matters. The
  dispatch carries no such promise and runs outside the lock — `markProcessed` reaches a user-supplied `OffsetManager`,
  possibly Postgres- or Redis-backed, and `onBatchFailure` reaches a synchronous DLQ produce that waits for the broker
  ack, once per record and serially on the whole-batch failure path. `BatchFlushLockHoldTest` holds the line: a
  competing `enqueue` must block for under a quarter of the dispatch budget. In production the per-record wait is
  bounded by `max.block.ms` plus `delivery.timeout.ms`, which add, so a 500-record batch against a dead DLQ held the
  lock for hours — less once something interrupts, since the producer restores the interrupt flag and every later send
  then fails on entry. `bufferedCount` still comes down only after the dispatch runs, so the gauge keeps counting
  records the wrapper still owns. The consequence to know is that dispatches may now overlap each other, and nothing
  downstream depends on them not doing so: two dispatches share no mutable wrapper state beyond the gauge, the commit
  frontier is a pure function of a set and a max, and `OffsetLedger.markProcessed` records the mark in one
  compare-and-set that every reader applies first, so concurrent marks linearize to some sequential order and any
  sequential order is safe. Those are two claims needing two instruments: `OffsetConcurrencyStressTest` marks
  concurrently and covers the linearizing half, while `OffsetOrderingPropertyTest`'s full-shuffle property covers the
  any-order half — being single-threaded is what makes it the right instrument there, not a disqualification.

  The age tick adds a second dimension: the scheduler is a **single** thread shared by every topic's tick, by the
  flushes backpressure or a waiting circuit-breaker probe asks for and by the breaker's timer, so a flush there that
  blocks also delays age flushes on every other topic and the breaker's OPEN → `HALF_OPEN` transition. Size-triggered
  flushes run wherever the dispatcher placed the record — a worker virtual thread under PARALLEL and KEY_ORDERED, but
  the **consumer thread itself under SEQUENTIAL**, where a blocking sink stalls the poll loop and risks
  `max.poll.interval.ms` eviction, the same end state the paused loop keeps polling to avoid. One-flush-at-a-time per
  route is a **guarantee**, not an accident of lock placement: `BatchSink`'s javadoc tells implementers their sink need
  not be thread-safe, so relaxing it would silently break any sink holding per-instance state.
  `BatchPipelineWrapperConcurrencyTest.flushesForOneRouteNeverOverlap` asserts it — moving `sink.apply` outside the lock
  fails that test with the observed concurrency. Only the sink runs under the lock; the per-record outcome dispatch does
  not. Constructed in the consumer ctor, started in `start()`, drained in `close()` — and the drain also waits on a
  dispatch the scheduler started, which the flush lock alone does not cover.

- **Backpressure participation in parallel mode.** `inFlightCount` is decremented as soon as `processRecord` returns —
  for batch paths that's "the record was buffered," which would make buffered records invisible to the in-flight
  watermark. The wrapper's `bufferedCount()` is added to `KPipeConsumer.inFlight()` to close that gap.
- **Offset bookkeeping calls `OffsetManager` directly, not the command queue.** The command queue's job is serializing
  Kafka-consumer calls (`commitSync`) that need the consumer thread; the poll loop applies the pause sources to Kafka
  itself on every pass. `trackOffset` runs on the consumer thread before dispatch. `markOffsetProcessed` runs on
  whichever thread finished the record (worker virtual threads, batch flush threads, the consumer thread), so the
  manager must be thread-safe; the default keeps one `PartitionOffsets` per partition, which a worker marks without
  taking a lock. A hop through the queue would add consumer-thread latency to every record, and the direct call lets the
  shutdown drain mark offsets after the consumer thread has exited. Both calls are wrapped: a manager that throws is
  logged at ERROR, the sink does not run again, and the consumer keeps going.
- **Whole-batch shutdown drain happens BEFORE `offsetManager.close()`.** The consumer's `close()` is split into four
  named phases — `closeNeverStarted` (fast path), `initiateShutdown` (queue Close + signal dispatcher + wait for
  in-flight drain), `waitForConsumerThreadToJoin` (wakeup + unpark + join), `finalizeAfterThreadJoined` (idempotent
  safety net). `releaseConstructedResources` runs in order: `dispatcher.close()` → drain all batch wrappers (flushes
  remaining buffers, marks their offsets via the now-direct `OffsetManager` call) → health shutdown → scheduler →
  `offsetManager.close()` (final commit: `commitSync`, or a store write with an `OffsetStore`) → producer close → state
  = CLOSED. CAS-guarded so it runs exactly once whether triggered by external `close()` or by a self-terminating
  consumer thread.
- **Multi-topic batching is heterogeneous-only via `MultiBuilder`.** A consumer can host any mix of regular and batch
  routes, but a single topic can only appear in one or the other — the disjoint-set check fires in `Builder.build()`.
- **Bench harness** lives in `benchmarks/`. `BatchSinkLatencyBenchmark` drives the public facade through `MockConsumer`
  so `BatchPipelineWrapper` stays package-private.

## §19 Confluent SR auto-lookup (1.14.0)

**Two modes, one format class.** `AvroFormat` now operates in either static mode (`new AvroFormat(schema)` — single
schema for the lifetime of the codec) or registry mode (`AvroFormat.withRegistry(SchemaResolver)` — per-record envelope
read + schema lookup). The mode is decided at construction and never changes. Registry mode rejects `serialize` with
`UnsupportedOperationException` — KPipe is consumer-first; if you need writer-side SR, construct the format in static
mode with the writer schema you want.

**Why per-record lookup matters even with FORWARD-compatible evolution.** A static-fetch-at-startup codec reads the
schema once and treats it as both writer and reader. When the producer rolls v2, v2 bytes hit the consumer and the
static reader decodes them against v1 — silently corrupting the output (extra v2 fields read as part of the next field,
or v1 fields offset wrong if a field was removed). FORWARD compatibility at the SR level allows non-append evolution
(field removal with defaults, type promotion, union reordering) which the static path can't decode safely. Per-record
auto-lookup uses the actual writer schema for each record, then projects to the reader schema via
`GenericDatumReader(writerSchema, readerSchema)` — Avro's schema-resolution rules handle the evolution.

**Cache design.** `CachedSchemaResolver` in `kpipe-schema-registry-confluent` wraps any `SchemaResolver` with a
`ConcurrentHashMap<Integer, String>` cache. No TTL, no LRU eviction — Confluent SR schema IDs are immutable, so
cache-by-ID is trivially correct and cardinality is naturally bounded (typically tens of distinct schemas across the
lifetime of a topic). `computeIfAbsent` atomicizes load+store so concurrent misses on the same ID collapse to one HTTP
call. The format itself caches _parsed_ `Schema` instances by ID on top of the resolver — two-level cache, both correct
because IDs never reassign.

**No `skipBytes(5)` when registry-backed.** The format reads the 5-byte envelope itself. Combining
`.withSchemaRegistry(...)` with `.skipBytes(5)` would strip the envelope before the format sees it, leaving the schema
ID unreadable. Users who set both get a decode error; documented in `Stream.skipBytes` Javadoc.

**Protobuf SR now ships (two-module design).** Confluent Protobuf SR returns `.proto` _source text_ (not a binary
descriptor), and `protobuf-java` has **no `.proto`-text parser** (it only builds a `Descriptor` from a binary
`FileDescriptorProto`). This is the key asymmetry with Avro: Avro compiles its JSON schema text with its **own** bundled
parser (`Schema.Parser`), so `AvroFormat.withRegistry` needs no extra module; Protobuf's compiler is heavy and
JPMS-hostile, so it lives in a **separate module**. The split mirrors the `Tracer` → `kpipe-otel` SPI/impl pattern:

- **`kpipe-format-protobuf`** (base, stays a tiny real JPMS module, ~12K): the `ProtobufDescriptorCompiler` SPI +
  `ProtobufFormat.withRegistry(SchemaResolver)` — **single-param, an exact mirror of `AvroFormat.withRegistry`**. The
  compiler is discovered via `ServiceLoader` (`uses ProtobufDescriptorCompiler` in module-info); no Confluent/Wire dep.
- **`kpipe-format-protobuf-confluent`** (impl, opt-in): `ConfluentProtobufDescriptorCompiler` using Confluent's
  `ProtobufSchema` (which parses `.proto` text → `Descriptor` and knows the message-index → message mapping + schema
  references). Ships a `META-INF/services` entry so `ServiceLoader` finds it even though the jar is an **automatic
  module** — the unavoidable JPMS tradeoff of **shading** Square Wire (its `wire-schema-jvm`/`wire-runtime-jvm` split
  `com.squareup.wire`, illegal on the module path, so it's relocated to `io.github.eschizoid.kpipe.shaded.wire` and
  bundled → ~17M). That weight + the automatic-module status fall **only on opt-in SR users**; JSON/Avro/static-Protobuf
  users carry nothing.

The wire envelope (magic + 4-byte schema id + a **message-index varint array** — Kafka `ByteUtils` zig-zag varints, with
the `0x00`→`[0]` single-message shorthand) is parsed in `ProtobufFormat.deserializeFromEnvelope`, the
`(schemaId, message-index)` pair keys a `ConcurrentHashMap` descriptor cache (mirroring Avro's two-level cache), then
`DynamicMessage.parseFrom`. **Proven wire-compatible against Confluent's own `KafkaProtobufSerializer`** (gold-standard
round-trip test in the `-confluent` module). Registry mode rejects `serialize` (`UnsupportedOperationException`, §19
consumer-first); combining registry mode with `.skipBytes(6)` is an error (double-strip) — same rules as Avro. The
static `new ProtobufFormat(descriptor)` + `.skipBytes(6)` path is unchanged for the descriptor-in-hand case.

**Facade formats are opt-in.** `kpipe-api` now `requires static` the JSON/Avro/Protobuf format modules (not
`requires transitive`), so a consumer only pulls the format it uses. This was made possible by the two-module split (the
base protobuf module is tiny); it also means a `KPipe.avro(...)` / `KPipe.protobuf(...)` caller must add that format
module to their own build.

**Generalizable rule:** when SR returns by-ID, cache forever in-process — the immutability of the key removes every
cache-coherence concern that would otherwise need TTLs or invalidation protocols.

## §20 Dispatcher abstraction (1.15.0)

**Three-way dispatch.** `KPipeConsumer` does not branch on a `sequentialProcessing` boolean. A sealed `Dispatcher<K>`
interface has three implementations selected at construction time from a `ProcessingMode` enum:

- `SequentialDispatcher` — runs each record inline on the consumer thread. `drainableCount()` returns 0 or 1
  (incremented around the inline `processTask.run()`) so `inFlight` metrics and `shutdownGracefully(timeout)` drain
  reporting stay accurate.
- `ParallelDispatcher` — owns the virtual-thread executor and an `AtomicLong` in-flight counter. Submits per-record.
- `KeyOrderedDispatcher` — LRU map keyed by record key (null → single sentinel). Each key gets its own serial queue
  drained by a virtual-thread worker. Workers exit when the queue empties; new records for the same key start a fresh
  worker. Cap on distinct keys is configurable (`withKeyOrderedMaxKeys`, default 10,000); eviction walks LRU from
  oldest, skipping non-empty queues. If all queues at cap are non-empty, dispatch holds (releases lock, yields, retries)
  — implicit backpressure for the KEY_ORDERED path.

**In-flight ownership.** Pre-1.15 `KPipeConsumer` held `AtomicLong inFlightCount` directly and called
`incrementAndGet()` in `processRecords` and `decrementAndGet()` in `processRecord`'s finally. 1.15 moved that ownership
into each dispatcher: all three now own their own `drainableCount()`. `SequentialDispatcher` tracks a 0/1 counter
incremented around the inline `processTask.run()`, which `inFlight` metrics and `shutdownGracefully(timeout)` drain
reporting read. `ParallelDispatcher` and `KeyOrderedDispatcher` each own a real counter exposed via `drainableCount()`.
`KPipeConsumer.inFlight()` is `dispatcher.drainableCount() + Σ batchWrappers.bufferedCount()`.

**Load-drop callback.** The unpark that backpressure needs lives in `KPipeConsumer.wakeIfBackpressureDrained()`. The
dispatcher invokes it through the `onComplete` argument to `dispatch()`, and each batch wrapper invokes it through
`BatchCallbacks.onBufferReleased()` after a flush lowers its buffered count, because a batch route's records finish as
soon as they are buffered. This keeps the dispatcher mode-agnostic about the consumer's internal state. During an
in-flight backpressure hold the consumer parks for up to one poll timeout instead of running a paused poll, and the
unpark ends that park once the load reaches the low watermark, or once flushing the batch buffers would bring it there.
The park is bounded, so the unpark sets resume latency; it is not a liveness invariant.

**Migration (§16 delete + migrate).** `withSequentialProcessing(boolean)` deleted from both `KPipeConsumerBuilder` and
the fluent `Stream` facade. Callers migrate to `withProcessingMode(ProcessingMode.SEQUENTIAL)` /
`withProcessingMode(ProcessingMode.PARALLEL)`. Every call site across lib, tests, benchmarks, examples and docs was
updated in the same PR per the no-deprecation policy.

**KEY_ORDERED operability bundle.** Three observability/diagnostic additions ship alongside the dispatcher:

- **One-shot stall WARN.** `KeyOrderedDispatcher.allocateNewQueue` logs a WARNING the first time the LRU cap saturates
  with every queue non-empty (guarded by `AtomicBoolean.compareAndSet`). Repeating per stall would flood logs under
  sustained saturation; one signal is enough to tell an operator to raise `withKeyOrderedMaxKeys`.
- **`topKeyQueueDepths(int n)`** on `Dispatcher` + `KPipeConsumer` + `Handle`. Snapshot of the deepest `n` per-key
  queues for ad-hoc diagnostics (heap-dump replacement, JMX, REPL). Default returns empty list for SEQUENTIAL /
  PARALLEL. Deliberately NOT wired to OTel — per-key cardinality is unbounded.
- **Builder warn-log on silent-ignore.** `KPipeConsumerBuilder.build()` logs WARNING when `withKeyOrderedMaxKeys` was
  set but mode != KEY_ORDERED. Java builders silent-ignore by convention; this surfaces the misconfig without breaking
  chaining.

**Lock contention — resolved in the v2 dispatcher (2026-07-21).** `benchmarks/KeyOrderedDispatchBenchmark` measures
`KEY_ORDERED` vs PARALLEL throughput via MockConsumer (no Docker), parametrized over key cardinality. v1 used a single
`ReentrantLock` for all LRU + queue mutations and flatlined ~380k ops/s regardless of cardinality; v2 replaced it with
`ConcurrentHashMap` + one monitor per key queue (eviction via `computeIfPresent` + a `dead` tombstone set atomically
with removal; a dispatcher holding a stale queue reference observes the tombstone under the monitor and retries).
Interleaved A/B with the PARALLEL arm as drift canary: **+122% at 10k keys, +112% at 100, +18% at 1, control flat** —
`benchmarks/results/2026-07-21/2026-07-21-keyordered-dispatch-ab.md`. Key insight: LRU _ordering_ was never a
correctness requirement (only empty+idle queues are ever evicted), so v2 drops the coldest-first preference. Future
dispatcher work: same rule — re-run the bench and demonstrate a measurable win before landing.

**Generalizable rule:** when adding a third mode to a binary switch, do the rename in the same PR. Trying to keep the
old boolean alongside a new enum creates "which one wins?" footguns that always come back as bugs.

## §21 kpipe-test module (Docker-free test kit)

`lib/kpipe-test` publishes `TestStream<T>` + `CapturingSink<T>` (package and JPMS module
`io.github.eschizoid.kpipe.test`) so users can unit-test pipelines without Testcontainers. Full compile artifact, not a
test-classifier jar — it's a runtime tool for users' test suites.

- **Drive model: real consumer, mock transport.** `TestStream` builds a real `KPipeConsumer<String>` over a seeded
  `MockConsumer` (subscribe stubbed to a no-op so the manual `assign` survives — same pattern as
  `ProcessingModeSinkDlqMatrixTest` and the JMH harness). Chosen over direct pipeline invocation so tests exercise the
  production dispatcher / offset / sink code paths and stay in sync as the consumer evolves, at roughly an order of
  magnitude more time per test than direct pipeline invocation. Default mode is SEQUENTIAL so capture order equals send
  order; `withProcessingMode` opts into PARALLEL / KEY_ORDERED (assertions must then be order-insensitive).
- **Deterministic `flush()` contract.** Returns only when every sent record is (1) polled (`received` ≥ sent), (2)
  accounted for (`processed + filtered + failed + inFlight` ≥ sent), and (3) drained (`awaitDispatchIdle`, then a
  re-read of (1)+(2)). Records move strictly forward (unpolled → in-flight → buffered/terminal), so this check order
  cannot false-positive. On timeout (default 10s) it throws `AssertionError` carrying the metrics snapshot.
- **Batch v1 semantics: size + shutdown flush only.** `toBatch(sink, maxSize)` flushes on the size trigger while running
  and drains the trailing partial batch on `close()` (the production shutdown-drain guarantee). The age trigger is
  deliberately disabled (1-day age cap) — a virtual-clock age-flush is a follow-up because it has to interact with the
  batch wrapper's scheduled tick.
- **`CapturingSink` has no assertion DSL, on purpose.** `captured()` returns an immutable snapshot `List<T>`; users
  assert with JUnit / AssertJ / Hamcrest. A bespoke DSL was considered and rejected — the value is the deterministic
  drive + capture, not a new assertion vocabulary.
- **Records, not just values.** `TestRecord.of(value).withKey(...).withHeader(...).withTimestamp(...)` is what
  `TestStream.send` and `CrashRestartHarness.seedRecords` take when keys, headers or timestamps matter; its `context()`
  presents the record as the consumer would, for `RecordContext.callWith` in operator unit tests. `CapturingSink` keeps
  each value with the record its sink saw (`records()`, after any `rekey` or `withHeader`), and `asBatchSink()` captures
  a batch route through `RecordContext.currentBatch()`. `TestStream.Builder` has `rekey`, `rekeyString` and
  `withHeader`, so its operator vocabulary stays 1:1 with the facade.
- **`CrashRestartHarness` — deterministic resume-window verification (also public).**
  `CrashRestartHarness.builder(fmt).pipe(op).seed(values).commitUpTo(k).crashAfter(P).restart()` →
  `CrashRestartResult<T>` (`firstRun` / `secondRun` / `committedOffset` / `uncommittedTail`, all immutable, no assertion
  DSL; single-use — `restart()` throws on re-invocation). Two real consumer phases: A processes `[0,P)` and commits `k`,
  "crashes", then B is driven over the resume window `[k,N)`. **Honest scope (a 4-lens review sharpened this — the
  naming originally overclaimed).** B is a _separate_ `MockConsumer` **seeded** with `[k,N)`, so the harness _supplies_
  the resume window rather than making the consumer _seek_ to a committed offset — it therefore pins the resume-window
  **delivery** path (poll→dispatch→operator→sink over `[k,N)`, deterministically, where a live broker is flaky), NOT
  that the consumer resumes from the right offset. That seek + the commit-frontier math (lowest-pending,
  no-commit-ahead) stay covered by the offset Fray/property suites and the broker E2E
  `CrashRestartReprocessingIntegrationTest`. **No-op offset manager on purpose:** a deterministic uncommitted tail
  requires controlling the commit point out-of-band; a real-manager partial commit is the mid-processing timing race
  this guards. `uncommittedTail()` applies the operators to the seeded `[k,P)` (filter-aware) so it matches the sink's
  post-pipeline shape under any mode — computing it from `firstRun.subList` would be wrong under PARALLEL (capture order
  ≠ offset order). A genuinely load-bearing resume-seek assertion (consumer skips `[0,k)` on its own) is tracked in the
  verification epic, #312.
- **Spotless has three footguns worth knowing before you touch a file.** The Java block sets
  `ratchetFrom("origin/main")`, so it judges only files a change actually touches — `main` therefore reports clean while
  individual files still carry violations, and the first edit to such a file drags the whole file's reformatting into
  your diff. Expect unrelated hunks and a `codecov/patch` drop when that happens. Second, the markdown formatter
  deliberately does **not** load `prettier-plugin-java`: it reformats Java inside fenced code blocks and disagrees with
  google-java-format about lambda parameters, writing `(order) ->` where the Java formatter writes `order ->`, which
  silently rewrote the README quickstart out of step with the compiled `ReadmeQuickstart.java` that
  `scripts/check-docs.sh` compares line by line.
- **The prose formatter swallows text between underscores, and one `spotlessApply` does it.** One bounded rule covers
  every case: the scan runs from an opening `_` to the end of the **innermost** thing enclosing it — emphasis, link
  text, table cell, list item, otherwise the block — and within that range the first `_` that is followed by a non-word
  character, **or that ends the block**, closes it. Everything between is eaten. A code span is the exception rather
  than another bound: its contents are never parsed at all, so nothing inside one ever fires. So
  `KEY_ORDERED and *behind*` becomes `KEY*ORDERED and \_behind*`, rendering as `KEYORDERED _behind`, because pass one
  rewrites `*behind*` to `_behind_` and supplies the closer. A word-final underscore does the same job with no emphasis
  present: `A_B and C_D_` becomes `A*B and C_D*` — note that the victim is `A_B`, several words earlier, carrying no
  trailing underscore of its own, and that an ordinary English word (`and_`) is a perfectly good closer. `a_b_c` is safe
  because no `_` in it qualifies. Two traps in reading the rule: **assume any `_` can open** — a space after it is no
  defence, `A_ B_` still corrupts — and "non-word" means ASCII, so a digit does not close (`max_keys_1` is safe) while
  an accented letter or an em dash does, which matters in a file this full of `—`.
- **The bound is the shield: enclose the identifier and nothing after it can reach.** `` `KEY_ORDERED` ``,
  `**KEY_ORDERED**`, `*KEY_ORDERED*` and `[KEY_ORDERED](url)` all survive anything that follows, because the scan stops
  at the enclosure's end — and a code span is stronger still, since nothing inside one is parsed either. A container
  that merely opens _later_ is no help — `KEY_ORDERED and **a *b* c**` corrupts and takes the bold with it, as does
  `KEY_ORDERED and [*behind*](url)`. Enclosing bounds one scan only: in `**KEY_ORDERED** and max_keys_` the shielded
  identifier is fine and the bare one still corrupts. With no enclosure the bound is the **block**, not the line, so a
  bare identifier reaches a closer across a soft wrap. `<!-- prettier-ignore -->` and code blocks (fenced or indented)
  are absolute too, but they cost more: each covers exactly one block (`-start` / `-end` for a run), the comment does
  nothing written as a list item, and it freezes that block's wrapping and alignment. Prefer a code span, and note the
  three are not interchangeable — a table cell takes backticks but cannot hold a code block at all. The hazard is not
  only in the identifiers you write, but in the emphasis you add around them. A single-asterisk span corrupts a bare
  underscore-bearing word _earlier_ in the same block, because the span's own underscores supply the closer that word
  was missing; the victim is the earliest such word still unconsumed rather than the nearest, since everything from it
  up to the closer is absorbed into the run. Do not try to bound the damage from there. A single span can take two words
  when its text opens with punctuation and a bare word sits inside it, because its own opening underscore then closes a
  run as well — `A_B and *"q" X_Y bit*` breaks both, and an em dash arms it exactly as a quote does. An ordinary
  word-final underscore closes just as well and may take the span's victim first, leaving the span harmless; one that
  finds no closer at all is escaped beyond reach before the span's asterisks are rewritten as underscores. Two things
  are reliably harmless: a span with nothing bare before it, and `**strong**` in any position, because the formatter
  leaves it as asterisks and it never supplies an underscore. The damaged line does show up in `git diff`, but an edit
  that reflows the paragraph rewrites every line around it, so it arrives buried rather than standing alone. Treat any
  block holding both a bare underscore-bearing word and any closer — an underscore ending a word, or an emphasis span —
  as hazardous, and enclose the word.
- **`spotlessCheck` catches this, and its own advice is the weapon.** The gate passes only when `apply(f) == f`, so a
  hazardous file fails it — which is why CI runs `spotlessCheck` rather than `spotlessApply`. The failure ends with
  `Run './gradlew spotlessApply' to fix all violations`, and following that is what destroys the file. **Never apply to
  clear this class; backtick the identifier and re-run the check.** Do not rely on spotting the damage in the printed
  hunk either: spotless caps its diff output at fifty lines with a non-tunable constant, so one verbose violation
  elsewhere reduces later hazardous files to a bare filename with no hunk at all, a re-wrapped line buries the change
  among reflowed text, and harmless violations look identical. If an apply has already happened, find it in the result
  instead — `grep -nE '\\_|[A-Za-z0-9]\*[A-Za-z0-9]'` over the tracked `.md` files. The gate is blind only to text
  arriving already corrupted from outside it, which is how these notes rotted: untracked in `.claude/`, rewritten across
  many local runs, then copied into a tracked file. Unrelated: `__dunder__` becomes `**dunder**`, which renders
  identically since GFM bolds both, but the source loses its underscores.
- **`///` Javadoc + google-java-format footgun.** spotless (google-java-format) wraps any `///` doc line **>100
  columns** into a `//` continuation — which the IDE then flags as _dangling Javadoc_ (a real, recurring paper-cut).
  Keep every `///` line ≤ ~95 cols; hand-joining a long line is silently reverted on the next `spotlessApply`. This is
  why some test-tree dangling-Javadoc kept reappearing.

---

## Deliberately deferred

Things decided against, with the reason. Re-proposing any of these needs new evidence, not a new argument — the argument
was already had. Moved here from an untracked roadmap file so the decisions are reviewable; the forward-looking roadmap
lives in the GitHub epics instead (verification in #312, architecture in #313), where it is visible.

- **`Stream.strict()` / `.lenient()` toggle, `KPipe.from(props)` short-form, a `just new-format` scaffold.** Surface
  area without a demonstrated need.
- **Transient-vs-permanent DLQ-send classification.** A failed DLQ send increments a counter, logs at ERROR, and leaves
  the offset pending so the record is reprocessed on restart. A down DLQ stalls the commit point rather than silently
  dropping; the consumer is not paused.
- **A unified metrics collector / `MetricsContext` bundle, and a `RegistryModeFormat` base class.** Extract when a third
  implementation arrives, not before.
- **`Tracer.isEnabled()`.** `Tracer.noop()` already makes the guard free, so the method would buy nothing.
- **Further dispatcher performance work.** Measured in
  `benchmarks/results/2026-07-21/2026-07-21-keyordered-dispatch-ab.md`: dispatch is a rounding error at the broker level
  once per-record work reaches a millisecond, and the v2 broker verify came back flat. Re-open only with evidence of a
  dispatch-bound production workload, and re-run `KeyOrderedDispatchBenchmark` before landing anything.
- **Three refuted audit claims.** `send()` cannot hang forever — both of its phases are bounded, and they add rather
  than substitute; the javadoc on `KPipeProducer.send` carries which knob governs which phase. There is no `Pattern`
  subscription, so no per-topic cardinality bomb. Protobuf message-index over-allocation is rejected before the
  allocation. Do not re-raise without new facts.
- **Header-based schema envelopes** (Azure SR style, schema id in Kafka headers). `MessageFormat.deserialize(byte[])`
  cannot see headers, so this needs a contract extension, not an implementation. Only on real demand.
- **A Spring Boot starter.** Only on a real ask from a Spring shop — that trigger is the whole decision.
- **An aggregated NOTICE for the shaded `-confluent` jar.** Shadow's default merge keeps the first-seen LICENSE and
  NOTICE. A hand-curated aggregate would be better attribution hygiene, not a correctness fix — and if the entry count
  matters, assert it in the build rather than in prose here.

**Still open, and not deferred:** whether tracing should default on when `kpipe-otel` is present on the classpath, or
stay explicit.

**Two standing facts about this repo, recorded because nothing else holds them.** Copilot code review is effectively
off: adding `copilot-pull-request-reviewer[bot]` as a requested reviewer returns success and attaches nobody, and the
`reviews` array stays empty, so a Copilot done-signal never arrives and any workflow waiting for one will not terminate.
Re-enabling it is a repository setting.
