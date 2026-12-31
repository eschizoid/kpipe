# Delivery and ordering guarantees

What KPipe guarantees, the exact boundary of each guarantee, and the failure matrix. Everything on this page is verified
against the `kpipe-consumer` source; the machine-checkable invariants (Fray + property suites) are written down in
[OFFSET-INVARIANTS.md](OFFSET-INVARIANTS.md).

## The headline guarantee

**At-least-once delivery under the documented configuration and failure model.** Concretely: a record's offset is never
committed until that record has reached a terminal state — sink completed, intentionally filtered, or durably parked in
the DLQ. If the process dies at any point before that, the record is redelivered after restart. The costs of this
guarantee are the standard ones: some records will be **reprocessed** after a crash or rebalance (your sink should
tolerate duplicates), and KPipe does **not** provide exactly-once semantics — there is no transactional producer, no
`sendOffsetsToTransaction`, no read-process-write EOS anywhere in the library.

Terminology used below:

- **tracked** — the offset is registered as in-flight, before processing starts.
- **processed / marked** — the record is done for good (processed, filtered, unrouted, parked in the DLQ, or failed with
  no DLQ configured); the offset is eligible for commit.
- **committed** — sent to Kafka via `commitSync`. The committed value follows Kafka's next-to-read convention (processed
  offset + 1).
- **commit frontier** — the lowest offset per partition that is still in-flight; commits never pass it.

## Offset lifecycle

1. On poll, each record's offset is **tracked** before it is dispatched to a worker.
2. The worker runs deserialize → operators → sink as one unit. The offset is **marked** processed only once the record
   is done for good: the unit completed, the record was filtered or unrouted, it was parked in the DLQ, or it failed
   with no DLQ configured.
3. A scheduler enqueues a commit every 30 seconds by default (`withCommitInterval`). The commit computes the frontier
   per partition — the lowest still-pending offset, or highest-processed + 1 when nothing is pending — and executes
   `commitSync` on the consumer thread. Rebalance revocation and shutdown also commit synchronously.
4. A failed commit is logged at WARNING and counted in `MetricsSnapshot.commits().failed()`. A failed periodic commit
   leaves the ledger as it was, so the next interval or the final commit at close carries the then-current frontier. A
   failed commit on revoke or at close is not retried: a revoke forgets the revoked partitions whether or not its commit
   succeeds, so their committed offset stays where the previous commit left it. Either way nothing is skipped; the worst
   case is a wider reprocessing window.

Because of the frontier rule, offset 102 finishing before offset 101 does not let 102 commit; the frontier holds at 101
until it completes. This is what makes at-least-once true _with parallel processing_ — and note it constrains **commit
order**, not side-effect order (see [Ordering](#ordering)).

## Broker settings the guarantee depends on

A committed offset is only as durable as the `__consumer_offsets` partition that holds it, and a record parked in the
DLQ only as durable as the DLQ topic. A write sent with `acks=all` is acknowledged once every replica in the partition's
in-sync replica set has it, and `min.insync.replicas` is the floor: below it the broker refuses the write instead of
acknowledging it with fewer copies. Offset commits are always written this way. A DLQ send is covered only when its
producer uses `acks=all`, which is Kafka's default and what the DLQ producer KPipe builds uses unless the consumer's
properties set `acks`. Set `min.insync.replicas` to at least 2, with a replication factor of 3, for both topics.

In a KRaft cluster the effective value can come from a cluster-wide default rather than from each broker's own
configuration. On Kafka 4.3.0 with a dedicated controller left at its default, brokers configured with 2 still gave
every topic, `__consumer_offsets` included, a minimum of 1, sourced from `DYNAMIC_DEFAULT_BROKER_CONFIG`; with the
controller configured with 2 as well, every topic got 2. Check what a topic actually gets with
`kafka-configs.sh --bootstrap-server <broker> --entity-type topics --entity-name __consumer_offsets --describe --all`,
which shows `min.insync.replicas` and its source, and set the cluster-wide default with
`kafka-configs.sh --bootstrap-server <broker> --entity-type brokers --entity-default --alter --add-config min.insync.replicas=2`.

If the broker coordinating the consumer group stops answering without closing its connections, commits stall until the
client's request to it times out (`request.timeout.ms`, 30 seconds by default) and the client finds the new coordinator.
Nothing is lost meanwhile; a shorter timeout shortens the stall.

## Failure matrix

| Situation                                                                                                                                                                                                                   | What happens                                                                                                                                                                                                                                                                                                                                                                                                                                                | Redelivered on restart?                     |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------- |
| Operator throws, retries remain                                                                                                                                                                                             | Record is retried from raw bytes after a fixed backoff (a mutated payload cannot poison the retry). `onAttemptFailed` hears each failed attempt.                                                                                                                                                                                                                                                                                                            | n/a                                         |
| Operator throws, retries exhausted                                                                                                                                                                                          | Error handler is invoked once; with a DLQ configured, the record is sent there.                                                                                                                                                                                                                                                                                                                                                                             | Only if the DLQ send also fails             |
| An operator, the deserializer or a sink throws `NonRetryableException`, or a failure caused by one                                                                                                                          | Not retried: the error handler is invoked once and, with a DLQ configured, the record is sent there. It counts toward the circuit breaker only if the DLQ send fails. Throw it for a failure the same record would hit again, such as a missing field.                                                                                                                                                                                                      | Only if the DLQ send also fails             |
| The bytes do not decode: a null, empty or too-short value, a bad envelope, or a payload the format cannot parse                                                                                                             | `MalformedRecordException`, a `NonRetryableException`: not retried, the error handler is invoked once and, with a DLQ configured, the record is sent there. It counts toward the circuit breaker only if the DLQ send fails.                                                                                                                                                                                                                                | Only if the DLQ send also fails             |
| A Schema Registry lookup fails                                                                                                                                                                                              | Retried like an operator failure, since the registry may come back; `onAttemptFailed` hears each failed attempt.                                                                                                                                                                                                                                                                                                                                            | Only if the DLQ send also fails             |
| Sink throws                                                                                                                                                                                                                 | Same path; `onAttemptFailed` hears each failed attempt.                                                                                                                                                                                                                                                                                                                                                                                                     | Only if the DLQ send also fails             |
| An operator, the deserializer or a sink throws an `Error`, such as `StackOverflowError` or `AssertionError`                                                                                                                 | Not retried: the error handler is invoked once with an `UncaughtErrorException` that wraps the `Error` and, with a DLQ configured, the record is sent there. It counts toward the circuit breaker, so with a breaker configured, an `Error` every record hits opens it; without one, each record is handled and its offset advances, as for an exception. `OutOfMemoryError` and the JVM's other failures, apart from `StackOverflowError`, are not caught. | Only if the DLQ send also fails             |
| **DLQ send succeeds**                                                                                                                                                                                                       | The record is durably parked; its offset is **marked processed** and commits. Successful DLQ publication counts as successful processing.                                                                                                                                                                                                                                                                                                                   | No — replay it from the DLQ topic if needed |
| **DLQ send fails**                                                                                                                                                                                                          | The offset is left pending: it blocks the commit frontier and the record is redelivered on restart. A down DLQ stalls the commit point instead of dropping records; the consumer is not paused and keeps fetching. `kpipe.consumer.dlq.failed` increments, and the record counts toward the circuit breaker whatever its failure.                                                                                                                           | Yes                                         |
| No DLQ configured, retries exhausted                                                                                                                                                                                        | The error handler is the terminal step; the offset is then marked processed (log-and-advance is the explicit opt-in of not configuring a DLQ).                                                                                                                                                                                                                                                                                                              | No                                          |
| Error handler itself throws                                                                                                                                                                                                 | Caught, logged; it cannot crash the worker, leak in-flight counts, or skip offset marking.                                                                                                                                                                                                                                                                                                                                                                  | Per the underlying outcome                  |
| Record filtered (`filter` false / operator returns null)                                                                                                                                                                    | Counts as success: offset marked, sink skipped, the `filtered` metric counts it.                                                                                                                                                                                                                                                                                                                                                                            | No                                          |
| Sink succeeded, crash before commit                                                                                                                                                                                         | The offset was marked but not yet committed — the record is **reprocessed** after restart. This is the at-least-once window; its size is the commit interval, 30s by default (`withCommitInterval`).                                                                                                                                                                                                                                                        | Yes                                         |
| Rebalance revokes partitions                                                                                                                                                                                                | Revocation commits the current frontier synchronously; in-flight records for revoked partitions may still complete, and any not-yet-committed work is redelivered to the new assignee.                                                                                                                                                                                                                                                                      | Possibly (standard at-least-once)           |
| Graceful shutdown                                                                                                                                                                                                           | In-flight records get a bounded drain (default 5s via `Handle.close()`); buffered batch sinks flush; a final synchronous commit runs before the consumer closes. Records that do not finish within the budget stay uncommitted.                                                                                                                                                                                                                             | Only those that missed the drain            |
| Shutdown timeout exceeded                                                                                                                                                                                                   | Remaining workers are interrupted; their offsets stay uncommitted.                                                                                                                                                                                                                                                                                                                                                                                          | Yes                                         |
| Kafka polls throw, such as a denied topic or bad credentials                                                                                                                                                                | The consumer polls again after a delay that grows from 100 ms to 10 seconds. Once failures span 30 seconds, `health().healthy()` is false. It checks a denied topic itself, and subscribes again once the topic is allowed.                                                                                                                                                                                                                                 | Nothing was consumed                        |
| The Kafka client cannot recover: another member took over the `group.instance.id`, or, with `group.protocol=consumer`, the group rejected a member that had joined, for example because its ACL or credentials were removed | The consumer stops. If the client does not report the error, or the group rejected the member before it had a partition, the consumer keeps running but stays unhealthy. Restart the process once the cause is fixed.                                                                                                                                                                                                                                       | Records it had not finished                 |
| The consumer thread is interrupted                                                                                                                                                                                          | The consumer stops, after committing the records that finished.                                                                                                                                                                                                                                                                                                                                                                                             | Records it had not finished                 |
| `toMulti` fan-out, one sink throws                                                                                                                                                                                          | **Best effort by design:** the failure is logged and suppressed, other sinks run, the record counts as processed and commits. The DLQ is not invoked. Do not use `toMulti` where every sink must durably receive every record.                                                                                                                                                                                                                              | No                                          |
| Unknown topic in `KPipe.multi(...)` (config error / rebalance race)                                                                                                                                                         | Dropped at WARNING and the offset **is committed** — a config error must not wedge the consumer into infinite refetch.                                                                                                                                                                                                                                                                                                                                      | No                                          |
| Interrupt during processing                                                                                                                                                                                                 | Interruption is not retried; a coordinated shutdown begins. Offsets of interrupted records are not marked.                                                                                                                                                                                                                                                                                                                                                  | Yes                                         |

## Ordering

Three distinct things, often conflated:

- **Kafka orders within a partition.** Records with the same key land on the same partition only if your _producer_
  partitions by key (the default partitioner does). KPipe cannot create ordering the topic doesn't have.
- **Processing order** is what `ProcessingMode` controls:
  - `PARALLEL` (default): no ordering. Each record gets its own virtual thread; side effects for offsets 5 and 6 can run
    concurrently or out of order.
  - `SEQUENTIAL`: strictly one record at a time for the whole consumer, in poll order (per-partition offset order,
    partitions interleaved). Use it when any cross-record ordering matters and throughput can afford it.
  - `KEY_ORDERED`: records sharing a key are processed serially in offset order; different keys run in parallel. Key
    equality is byte-equality of the Kafka key; all `null`-keyed records serialize through one queue. The dispatcher
    tracks up to `withKeyOrderedMaxKeys` distinct keys (default 10,000); at the cap, idle queues are evicted, and if
    every tracked key still has work queued, dispatch stalls the consumer thread until one drains (implicit
    backpressure, with a WARNING once per saturation episode). A record that shutdown skips or interrupts is redelivered
    after a restart, and no later record of its key runs before that.
- **Commit order** is the frontier rule above. It is a durability property, not an execution-ordering property.

So for "Authorize must apply before Capture for the same account": key the _producer_ by account id (so both land on one
partition) **and** run KPipe in `KEY_ORDERED` (or `SEQUENTIAL`). Offset tracking alone does not give you this — in
`PARALLEL` mode the two side effects can interleave even though the commit frontier is correct.

To keep that order in an output topic, produce with `toKafka` or `KafkaMessageSink`. Each output record carries its
input key, or the key a `rekey` gave it. With the default partitioner, records with the same non-null key go to one
output partition, and in `KEY_ORDERED` and `SEQUENTIAL` mode each send waits for its acknowledgement before the next
record with the same consumed key runs. `KEY_ORDERED` orders by the consumed key even after a `rekey`, so records that
share a new key but were consumed with different keys can reach the output in any order.

## Keys and headers

`rekey` and `withHeader` change the record that later operators and sinks read through `RecordContext.current()`, and
that a batch sink reads through `RecordContext.currentBatch()`. Two rules hold whatever they change:

- **On failure the consumed record wins.** The error handler's `ProcessingError` and the dead-letter topic carry the
  record as it was consumed: its key and headers, without what `rekey` or `withHeader` set. The dead-letter topic is
  there to replay the input, and each retry starts again from the consumed record.
- **`KEY_ORDERED` orders by the consumed key.** The dispatcher picks a record's queue before any operator runs, so a
  `rekey` does not move a record to another queue (see [Ordering](#ordering)).

## Backpressure

Enabled by default. KPipe counts the records in flight: being processed, queued behind their key, or buffered for a
batch flush. At the high watermark (default 10,000) it pauses all assigned partitions; at the low watermark (default
9,500) it resumes. The default gap is one poll of `max.poll.records` (500), so a consumer at its limit fetches again as
soon as there is room for the next poll and stays close to the limit. A wider gap makes pauses fewer and longer and
leaves less in flight between them, which in `KEY_ORDERED` mode also means fewer keys with a record to run. If you raise
`max.poll.records`, widen the gap to match. A paused consumer **keeps polling**: paused partitions fetch nothing, but
the poll keeps the consumer's group membership alive (no `max.poll.interval.ms` eviction).

In `KEY_ORDERED` mode the partitions that have records to read share the limit. The Kafka client returns the records it
fetched from one partition before it moves to the next, so the limit could otherwise stay full of the keys of a few
partitions while the keys of the others wait. When the next poll could fill the limit, it skips every partition that has
at least `max.poll.records` more records in flight than the least loaded partition with records left. If the partitions
that are not skipped have nothing ready, the consumer polls all of them again at once. Below that point no partition is
skipped, so a partition with slow records can still use the room that the others leave. This applies to the classic
group protocol, which is Kafka's default. With `group.protocol=consumer`, or with a consumer from `withConsumer` whose
properties do not set `group.protocol=classic`, a poll returns whatever the client has fetched.

A consumer that stays at its limit pauses after almost every poll. Each pause is counted in the metrics, and the
`Backpressure triggered` log line appears at most once every 30 seconds, with the number of pauses since the last one. A
pause that lasts is logged again about every 30 seconds until it ends, with how long it has lasted and the records in
flight. The consumer writes these lines between polls, so a long poll timeout can delay them.

The count is the same in every processing mode, and only the consumer's own work brings it down, so a pause ends as that
work finishes. Work that never finishes can hold it: more records than the low watermark stuck in your operators or
sinks, or one batch sink that hangs, because flushes that are not triggered by size share one thread across topics.
KPipe does not time out your code, so give the calls it makes timeouts. `SEQUENTIAL` finishes each poll's records before
it polls again, so without a batch sink it never reaches the watermark; it falls behind in the topic instead, which
shows up as lag. Lag never pauses a consumer.

When the records still being processed are at or below the low watermark and buffered ones keep the count above it,
KPipe flushes the buffers, because a paused consumer cannot fetch the records that would fill the batch. A `BatchPolicy`
with a `maxSize` above the high watermark therefore gets batches of at most the high watermark plus one poll's records;
raise the watermark to get larger ones. A consumer that also has routes without a batch sink can get smaller batches,
because each pause may flush what is buffered at that moment. A wider gap between the watermarks makes those flushes
rarer.

During a backpressure hold the consumer parks for up to the poll timeout and then polls with a zero timeout; a
completion that drains in-flight work to the low watermark ends the park early. The consumer waits the same way for the
record that tests a half-open circuit breaker. A manual pause and an open circuit breaker keep the blocking poll. With
the classic group protocol, a zero-timeout poll advances a rebalance one step, where a blocking poll finishes it in one
call, so a rebalance that starts during a backpressure hold takes one or two extra poll timeouts to complete: roughly
100 to 200 ms at the default 100 ms poll timeout, estimated from a probe at a 3 s timeout, where a joining member waited
about 6.0 s instead of 2.8 s. The consumer group protocol (`group.protocol=consumer`) runs the rebalance on the broker
and is unaffected.

## What actually limits scale

A virtual thread per record removes the worker pool, not the physics. The resources that bound a KPipe consumer in
practice: **partition count** caps fetch parallelism (Kafka delivers a partition's records in order, so more in-flight
work than the topic's partitions can supply never materializes); **heap** grows with in-flight records × payload size,
which is exactly what the backpressure watermark bounds; **pinned virtual threads** — third-party clients that block
inside `synchronized` can pin their carrier and erode the overlap the model relies on (prefer lock-based or
Loom-friendly clients on the hot path); **retry amplification** — `withRetry(n)` multiplies a failing sink's load by up
to n+1; and the usual downstream limits (connection pools, rate limits, file descriptors) arrive sooner than thread
limits do. CPU-bound work gains little from any of this — virtual threads overlap waiting, not computation.

## Sinks

The guarantee boundary is the sink invocation: KPipe guarantees your sink is invoked at least once per non-filtered
record, and that the offset only commits afterward. What the sink does with the record — idempotency, its own
durability, partial writes — is outside KPipe's control. Two documented weakenings: `toMulti` is best-effort per sink
(above), and a batch sink's records are only as durable as the batch flush (the coverage contract and shutdown drain are
described in [SINKS.md](SINKS.md#batch-sinks)).

## External offset stores and managers

With an `OffsetStore` (`Builder.withOffsetStore` or `Stream.withOffsetStore`), at-least-once and the commit frontier
hold unchanged: the default `KafkaOffsetManager` still computes the frontier and commits it on the same schedule. Three
things differ from Kafka offsets:

- Periodic commits run on the manager's scheduler thread rather than the consumer thread, and the offsets are only as
  durable as the store.
- The store gets none of Kafka's group-generation fencing. A lost partition is dropped without a write, but a consumer
  evicted from the group keeps writing its partitions on the commit interval until its next poll learns of the eviction.
  Such a write can move the stored offset backwards (more reprocessing), never forwards past an unfinished record. A
  store shared by several regions must fence writers itself if the stored offset has to move only forwards.
- On assignment the consumer seeks each partition the store returns an offset for. A failed load is retried, and the
  consumer does not poll while it retries, so a store that stays down past `max.poll.interval.ms` gets the consumer
  evicted. A partition the store has no offset for starts from the group's Kafka offset or `auto.offset.reset`; use
  `auto.offset.reset=earliest`, so a partition with no row is read from the start rather than the end. A stale row from
  a replicated store holds a frontier some consumer already wrote, so it means reprocessing, never skipping; strongly
  consistent reads only narrow how much. A load result that cannot be applied, a null map or a null or negative offset,
  is logged at ERROR and the load retried, never applied. An offset for a partition that was not requested is ignored
  with a WARNING.

With a custom `OffsetManager`, KPipe still guarantees the _call points_: track before dispatch, and mark once the record
is done for good (processed, filtered, unrouted, parked in the DLQ, or failed with no DLQ configured), never for a
record whose DLQ send failed. A `trackOffset` or `markOffsetProcessed` that throws is logged at ERROR and does not stop
the consumer or run the sink again; a mark that throws leaves the offset pending, so the commit point holds there until
the next restart or rebalance. The frontier logic itself (lowest-pending, no-commit-ahead) lives in the default
`KafkaOffsetManager`. A custom implementation takes on that responsibility; the invariants it must uphold are specified
in [OFFSET-INVARIANTS.md](OFFSET-INVARIANTS.md). Storing each finished record's offset does not uphold them: in
`PARALLEL` and `KEY_ORDERED` mode a later offset can be stored while an earlier record is still running.

## What this is not

No exactly-once. No Kafka transactions. No guarantee that your side effects are idempotent — at-least-once explicitly
means your sink may see a record twice after a crash, and correctness under duplicates is the application's job.
