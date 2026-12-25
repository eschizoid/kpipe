# Working in KPipe

KPipe is a Kafka consumer library for Java 25 that runs records on virtual threads. This file holds what the code cannot
tell you: rules, invariants and decisions. `.claude/CLAUDE.md` only points here. When a claim here disagrees with the
code, the code is right, so fix this file in the same change. `scripts/check-docs.sh` limits its size, because it is
loaded into every agent session. Put explanations of one class in its Javadoc and anything a user needs in `docs/`.

## Where things are

| Look in                                          | For                                                                         |
| ------------------------------------------------ | --------------------------------------------------------------------------- |
| `docs/GUARANTEES.md`                             | What users are promised about delivery, ordering, backpressure and shutdown |
| `docs/OFFSET-INVARIANTS.md`                      | The commit rules and the test that guards each one                          |
| `docs/ESCAPE-HATCHES.md`                         | Which capability is on the fluent facade and which is only on the builder   |
| `docs/VERSIONING.md`                             | What counts as public, SPI and internal                                     |
| `docs/MODULES.md`, each `module-info.java`       | Modules and the packages they own                                           |
| `docs/OBSERVABILITY.md`, `docs/RUNBOOK.md`       | Metrics, and what an operator does with them                                |
| `docs/FORMATS.md`                                | Formats and Schema Registry                                                 |
| `docs/adr/`                                      | Decision records, and how to run Fray in a container                        |
| `benchmarks/METHODOLOGY.md`                      | How published numbers are measured                                          |
| Javadoc of `KPipeConsumer` and `RecordProcessor` | Lifecycle and shutdown order, and the path of one record                    |
| Javadoc of `BatchPipelineWrapper`                | Batch flushes and their lock                                                |
| Javadoc of `KeyOrderedDispatcher`                | Per-key queues, eviction and their locks                                    |

## Commands

```bash
./gradlew :lib:kpipe-consumer:test --tests '*StartCloseRaceTest'   # one test class of one module
./gradlew :lib:kpipe-consumer:compileFrayTestJava                  # Fray tests compile; they run in CI
./gradlew :benchmarks:compileJmhJava                               # benchmarks still compile
./gradlew spotlessCheck && ./scripts/check-docs.sh                 # run both before a commit
./gradlew spotlessApply                                            # format; see Markdown below first
```

- Without Docker most broker tests are skipped and the build stays green, and a few fail with `initializationError`. A
  green local run does not cover them. CI runs them all.
- `frayTest` controls the thread schedule only on Linux x86-64, Windows x86-64 and macOS arm64. Elsewhere its self-check
  fails on purpose; see `docs/adr/running-fray-locally.md`.
- When Spotless reports that Prettier failed, run Gradle with `env -u NODE_OPTIONS`. Spotless does not work in a linked
  git worktree; use a clone.
- Benchmark numbers that are published come from the `Benchmarks` workflow on GitHub's standard runner.

## Core invariants

- **Bytes at the consumer, types in the pipeline.** `KPipeConsumer` handles `byte[]` keys and values. A record is
  deserialized once, transformed by `UnaryOperator<T>` values, and serialized once. Never chain
  `Function<byte[], byte[]>`.
- **Commit only the finished prefix.** Offset 102 is not committed until 101 is finished. This is what makes parallel
  processing at-least-once.
- **One thread owns the Kafka consumer.** Only the consumer thread calls it. Other threads ask through `CommitExecutor`
  or change a pause source, and the poll loop applies the pause sources on every pass.
- **Offset tracking bypasses the command queue.** `trackOffset` runs on the consumer thread before dispatch.
  `markOffsetProcessed` runs on whichever thread finished the record, so an `OffsetManager` must be thread-safe.
- **Virtual threads and `ScopedValue`.** Per-record state is a `ScopedValue` (`RecordContext`, `TraceContext`), never a
  `ThreadLocal`, so it follows a record into `StructuredTaskScope` forks and cannot reach another record.
- **A pause may only wait for work the consumer itself holds.** Backpressure counts records in flight plus buffered
  batch records. Never pause on lag: a paused consumer fetches nothing, so the lag cannot fall.
- **A paused consumer keeps polling.** Polling keeps it in the group, and pausing the whole assignment again on each
  pass covers partitions assigned since. A record that arrives anyway is processed or its position is moved back; it is
  never dropped.
- **Every failure is visible.** `Pipeline.process()` returns the sealed `Result` (`Passed`, `Filtered`, `Failed`). Never
  let `null` mean both filtered and failed. When the processed count rises and the sink gets nothing, look for that
  first.

## Failure rules

- Every call to user code from the consumer (error handler, observer, offset manager, tracer, metrics exporter) is
  guarded. A callback that throws must not end the consumer thread, leak an in-flight count or skip a mark.
- On the per-record error path the offset is marked before the error handler runs. It is not marked when the dead-letter
  send failed, or when the dispatcher rejected the record during shutdown. Those records are processed again.
- Bytes that will fail again throw `MalformedRecordException`, which is not retried. A `SchemaResolver` failure, or a
  schema that does not parse, comes from the registry and is retried.
- A record for a topic without a pipeline is logged at WARNING, dropped and marked. Unmarked, it would hold the commit
  point forever.
- Outside `toMulti`, which is best effort, a failed sink fails the record.
- Log every caught exception, at WARNING or above. Restore the interrupt flag after `InterruptedException` or Kafka's
  `InterruptException`.

## Concurrency rules

- Change `state` with one read and one `compareAndSet`. `transitionToClosing()` is the only way into `CLOSING` apart
  from the `Close` command.
- `state = CLOSED` and the shutdown latch sit in the innermost `finally` of the consumer thread, so the consumer reaches
  its end state even when closing Kafka throws.
- Shutdown order is dispatcher, batch buffers, health timer, offset manager, producer, metrics export. Batch flushes
  mark offsets, so they come before the final commit.
- A field written after a `compareAndSet` is not covered by it. Make such a field `volatile`.
- To remove an empty collection from a `ConcurrentHashMap`, change and test it inside `computeIfPresent`. A separate
  `isEmpty()` and `remove()` lose a concurrent insert.
- One flush per batch route at a time is a promise to `BatchSink` authors. The sink runs under the route's lock, and the
  per-record outcomes are handled after the lock is released.
- One scheduler thread serves every route's age flush and the circuit breaker's timer, so a sink that blocks there
  delays them all. In `SEQUENTIAL` mode a size flush runs on the consumer thread.
- `Dispatcher` is sealed. A mode is added inside the library and has to pass the whole correctness suite.
- Give a Kafka query on the poll path, such as `endOffsets`, a short `Duration`. The client's own default is 60 seconds,
  and the whole consumer waits for it.
- Copy `Properties` with `clone()`. `new Properties(parent)` only makes `parent` a fallback for `getProperty`.

## Code

- Doc comments are `///` with Markdown, at most 95 columns. The formatter splits a longer line, and `check-docs.sh`
  reports the split.
- A comment states a rule or a fact about the code. It does not tell the story of a bug, a review or an earlier version.
- `final var` for locals, except accumulators in a loop. Import classes; never write a fully qualified name in code.
- Log with `System.Logger`. The core modules have no other logging dependency.
- Do not take an `AtomicLong` in a method to count for the caller. Return a value.

## Tests

- No reflection. Add a package-private test seam.
- Prove a fix: the new test has to fail without it.
- Wait for a condition with `TestAwaits.pollUntil`, not for a fixed time.
- A test of virtual-thread code starts real virtual threads.
- Pick the suite by what can go wrong: Fray for interleavings, `*MemoryOrderingTest` on arm64 for a missing `volatile`,
  jqwik for the offset math, Testcontainers for Kafka's own behaviour, the soak for leaks.
- `kpipe-test` runs a real consumer over a `MockConsumer`. `CapturingSink` has no assertion methods on purpose.
  `CrashRestartHarness` supplies the records after a restart; it does not prove that the consumer seeks to the right
  offset.

## Changing the public API

- **No deprecation before 2.0.** Delete the old form and move every caller in the same change. The PR title carries `!`
  and the body shows the new form.
- A new consumer-wide setting goes in `ConsumerSettings` and is delegated by `KPipeConsumerBuilder`, `Stream`,
  `DefaultStream` and `MultiBuilder`. Keep it on the builder alone only when it is a deliberate escape hatch. Update the
  table in `docs/ESCAPE-HATCHES.md` either way.
- A new operator goes in `Pipeline.Builder`, `Stream` and `DefaultStream`, and in `TestStream.Builder`.
- Every method of `Stream` and `ConsumerSettings` returns a new instance, so streams branched from one root do not affect
  each other. The builders change themselves.
- A built `Pipeline` holds no state and no counters, so one instance can serve several consumers.
- Update `docs/VERSIONING.md` when the public surface moves.
- Every package is exported, so package-private is the only internal boundary. No package may be split across modules.
- Formats are opt-in: `kpipe-api` uses `requires static` for them. OpenTelemetry stays in `kpipe-otel`, and Confluent's
  Protobuf compiler stays in `kpipe-format-protobuf-confluent`, found through `ServiceLoader`.
- Schema Registry ids never change their schema, so caches keyed by id need no expiry.

## Markdown

- **Put every identifier that has an underscore in backticks.** The formatter reads a bare `_` as emphasis and can
  delete underscores several words away.
- When `spotlessCheck` fails on a Markdown file, find a bare identifier and add backticks before running
  `spotlessApply`. Applying first writes the damage into the file. `grep -nE '\\_|[A-Za-z0-9]\*[A-Za-z0-9]'` finds it
  afterwards.
- The Java formatter checks only files that differ from `origin/main`, so the first edit of an old file can bring
  unrelated formatting changes.

## Decided against

Proposing one of these again needs new evidence.

- `Stream.strict()` and `.lenient()`, a `KPipe.from(props)` short form, and a scaffold for new formats: no demand.
- Telling temporary from permanent dead-letter failures: a failed send already keeps the record pending.
- A shared metrics context, or a base class for registry formats, before there is a third implementation.
- `Tracer.isEnabled()`: `Tracer.noop()` already costs nothing.
- More dispatcher tuning without a measured need. Once a record takes a millisecond, dispatch cost does not show. Run
  `KeyOrderedDispatchBenchmark` before and after any change there.
- Schema ids in Kafka headers: `MessageFormat.deserialize(byte[])` cannot see headers, so it needs a wider contract.
- A Spring Boot starter, until a Spring user asks for one.
- An aggregated NOTICE file for the shaded Protobuf jar.
- Three audit claims that were checked and are wrong: `KPipeProducer.send` cannot hang forever, there is no topic
  pattern subscription, and an oversized Protobuf message index is rejected before anything is allocated.

Still open: whether tracing should turn on by itself when `kpipe-otel` is on the classpath.

Copilot review is off for this repository. Requesting it succeeds and attaches nobody, so do not wait for it.
