# Runbook

This page says what to do when a KPipe consumer has a problem, which alerts to set up, and how much memory to give it.
[OBSERVABILITY.md](OBSERVABILITY.md) describes each metric, and [GUARANTEES.md](GUARANTEES.md) explains why the steps
below are safe.

## Alerts

Start with these thresholds and adjust them to your traffic. The queries use the metric names that Prometheus shows when
you run the collector from [`infra/observability/`](../infra/observability).

| Alert                  | Query                                                                                                      | For    | Severity | Go to                                                                       |
| ---------------------- | ---------------------------------------------------------------------------------------------------------- | ------ | -------- | --------------------------------------------------------------------------- |
| Consumer unhealthy     | `kpipe_consumer_unhealthy > 0`                                                                             | 5 min  | Page     | [No records are consumed](#no-records-are-consumed)                         |
| Consumer gone          | `absent(kpipe_consumer_records_in_flight{messaging_consumer_group_name="<group>"})`                        | 5 min  | Page     | [No records are consumed](#no-records-are-consumed)                         |
| No records consumed    | `kpipe_consumer_lag > 0 unless rate(kpipe_consumer_records_received_total[5m]) > 0`                        | 5 min  | Page     | [No records are consumed](#no-records-are-consumed)                         |
| Dead-letter sends fail | `increase(kpipe_consumer_dlq_failed_total[5m]) > 0`                                                        | 0      | Page     | [Dead-letter sends fail](#dead-letter-sends-fail)                           |
| Lag keeps growing      | `kpipe_consumer_lag > 1000 and deriv(kpipe_consumer_lag[15m]) > 0`                                         | 30 min | Page     | [Lag keeps growing](#lag-keeps-growing)                                     |
| Records fail           | `rate(kpipe_consumer_records_failed_total[10m]) > 0.01 * rate(kpipe_consumer_records_received_total[10m])` | 10 min | Ticket   | [Records go to the dead-letter topic](#records-go-to-the-dead-letter-topic) |
| Offset commits fail    | `increase(kpipe_consumer_offsets_commit_failures_total[15m]) > 0`                                          | 15 min | Ticket   | [The committed offset stops](#the-committed-offset-stops)                   |

The `kpipe_consumer_unhealthy` metric counts the running consumers whose circuit breaker is open or whose Kafka polls
keep failing. A consumer that stopped sends no metrics, so the second alert looks for a group without any consumer. It
does not fire while one consumer of the group still runs, so also alert on containers that restart.

Also set an alert on the consumer group's lag in your Kafka monitoring, because Kafka measures it from the committed
offset. The `kpipe.consumer.lag` metric is measured from the last record KPipe fetched, so it stays low when records are
fetched but their offsets are not committed.

## No records are consumed

1. Check whether the consumer stopped. If the process ended, or `health().running()` is false, find the last error in
   the log.
   - `Kafka poll failed in a way this client cannot recover from` comes with the cause. With a
     `FencedInstanceIdException` or an `UnreleasedInstanceIdException`, two consumers use the same `group.instance.id`,
     so give each its own. With a `GroupAuthorizationException`, restore the group's ACL. Then restart the consumer.
   - `The consumer thread was interrupted` means that code in your operator or sink set the thread's interrupt flag, in
     `SEQUENTIAL` mode. Fix that code, and restart the consumer.
2. If `health().pollsFailing()` is true, look for `Kafka poll failed` in the log. The exception gives the cause, e.g., a
   missing ACL or wrong credentials.
   - Fix the cause. The consumer then continues by itself and is healthy again within about a minute.
   - If it is still unhealthy after two minutes, restart it. With `group.protocol=consumer`, the Kafka client can leave
     its group for good without reporting it, and only a new client can join again.
3. If `health().pauseSources()` is not empty, the consumer is paused.
   - `CIRCUIT_BREAKER` means that too many records failed. Go to
     [The circuit breaker opened](#the-circuit-breaker-opened).
   - `MANUAL` means that your code called `pause()`. Call `resume()` to continue.
   - `BACKPRESSURE` means that KPipe is holding too many unfinished records. Look for a call that hangs, as described in
     [The committed offset stops](#the-committed-offset-stops).
4. In `KEY_ORDERED` mode, look for `KEY_ORDERED dispatch stalled` in the log, and go to
   [KEY_ORDERED dispatch stalled](#key_ordered-dispatch-stalled).

## Records go to the dead-letter topic

The `kpipe.consumer.dlq.sent` metric counts these records. They are stored in the dead-letter topic and their offsets
are committed, so the consumer continues with the next records.

1. Group the records by their `x-dlq-exception-class` header.
   - `MalformedRecordException` means that KPipe could not decode the bytes. Check whether a producer changed its format
     or its schema.
   - `UncaughtErrorException` means that your code or a library threw an `Error`. The message names it, and a
     `NoClassDefFoundError` usually comes from the last deploy.
   - Any other class comes from your operator or sink, after its retries.
2. Fix the cause before you replay the records, because otherwise they fail again.
3. To replay, produce the records to their source topic. The key, the value and the original headers are unchanged. The
   replayed records arrive after newer records with the same key, so check that your sink accepts older records.

KPipe adds these headers to each record. A record that failed twice has two of each, so read the last one.

| Header                                                                | Content                           |
| --------------------------------------------------------------------- | --------------------------------- |
| `x-dlq-exception-class`, `x-dlq-exception-message`                    | The exception                     |
| `x-dlq-source-topic`, `x-dlq-source-partition`, `x-dlq-source-offset` | Where the record came from        |
| `x-dlq-source-timestamp`                                              | The source record's own timestamp |

## Dead-letter sends fail

The `kpipe.consumer.dlq.failed` metric counts these records. KPipe does not commit their offsets, so no record is lost.

1. Fix the dead-letter topic. Check that the topic exists, that the producer may write to it, and that enough replicas
   are in sync for `min.insync.replicas`.
2. Restart the consumer. KPipe tries these records again only when it reads the partition from the committed offset. It
   also processes every record after that offset again.

## The circuit breaker opened

The breaker opens when too many of the last records failed, and KPipe then stops fetching. The usual cause is a failure
in a system that your sink calls.

1. Check the systems that your sink calls, and fix the one that fails. The log line `Circuit breaker tripped` shows the
   failure rate.
2. Wait for `openDuration`. KPipe then lets records through again. The breaker closes if the first record succeeds, and
   it opens again if the first record fails. You do not need to restart the consumer.
3. Replay the dead-letter topic. It has the records that opened the breaker, and also the records that were already
   being processed and failed. In `SEQUENTIAL` mode, the second group is at most the rest of the last poll. In the other
   modes, it can be as many records as the high watermark allows.

Do not restart a consumer because its breaker is open, and do not use `health().healthy()` for a Kubernetes liveness
probe. A restart does not fix the failing system. The new process also has to fail enough records to open its breaker
again. Use `health().healthy()` for alerts and readiness probes, and `health().running()` for liveness probes.

## Lag keeps growing

1. Compare `kpipe.consumer.processing.duration` with last week. If each record takes longer, look at the sink and at the
   calls in your operators.
2. If `kpipe.consumer.backpressure.time` grows, the consumer already holds as many records as it is allowed to. Raise
   the high watermark only if your sink can take more calls at the same time.
3. If the mode is `SEQUENTIAL`, KPipe processes one record at a time. Use `KEY_ORDERED` if you only need order within a
   key.
4. If the steps above do not help, add consumers, up to the number of partitions.

A `SEQUENTIAL` consumer finishes all the records from one poll before it polls again. Multiply `max.poll.records` (500
by default) by the time that one record takes. If the result is close to `max.poll.interval.ms` (5 minutes by default),
lower `max.poll.records`, because Kafka removes a consumer that polls too late from its group.

## The committed offset stops

KPipe commits up to the first unfinished record in each partition. If one record never finishes, the committed offset
stays there while later records are processed. No record is lost, but a restart processes the later records again.

1. Run `kafka-consumer-groups.sh --bootstrap-server <broker> --describe --group <group>` twice, one minute apart. If a
   partition's `CURRENT-OFFSET` did not change while its records were processed, the record at that offset is
   unfinished.
2. If `kpipe.consumer.dlq.failed` went up, go to [Dead-letter sends fail](#dead-letter-sends-fail).
3. If `kpipe.consumer.offsets.commit_failures` keeps going up, the commits themselves fail. The exceptions are in the
   log lines from `KafkaOffsetManager`. A few failures during a rebalance are normal.
4. If neither metric changed, a call in your code probably hangs. Run
   `jcmd <pid> Thread.dump_to_file -overwrite /tmp/threads.txt` and search the file for your operator or sink. Do not
   use `jstack`, because it does not list virtual threads.
5. Restart the consumer to process the record again, and add a timeout to the call that hung. KPipe does not stop a call
   in your code.

## KEY_ORDERED dispatch stalled

KPipe logs this warning when it tracks the maximum number of keys and all of them have unfinished records. The consumer
cannot poll or commit until one key is finished. After `max.poll.interval.ms`, Kafka removes the consumer from its
group.

1. Set `withKeyOrderedMaxKeys` to at least the high watermark plus `max.poll.records`, which is 10,500 with the
   defaults. Backpressure then pauses the consumer before it reaches the maximum number of keys.
2. If records also take longer than before, fix the slow sink. A higher maximum does not make the sink faster.

## Sizing

### Memory

The memory that a consumer needs depends on how many records it holds, and the high watermark limits that number. The
table does not include the record's value. The `RetainedHeapTest` test fails if KPipe uses more than these amounts.

| What KPipe holds                                    | Heap for each one, at most |
| --------------------------------------------------- | -------------------------- |
| A record in process, in `PARALLEL` or `KEY_ORDERED` | 8 KB                       |
| A record that waits in a batch                      | 512 bytes                  |
| A key without unfinished records, in `KEY_ORDERED`  | 512 bytes                  |

Most of the 8 KB is the stack of the record's virtual thread. The test measures it with an operator that only waits, so
an operator that calls a large client library needs more.

For example, a `PARALLEL` consumer with the defaults holds up to 10,500 records, which is the high watermark plus one
poll. These records need about 84 MB plus their decoded values, so with values of 20 KB each, plan for 300 MB. Then add
the Kafka client's fetch buffers, which can take up to `fetch.max.bytes` (50 MB by default) for each broker.

To use less memory, lower the high watermark first.

### Connections

In `PARALLEL` mode, KPipe can call your sink for as many records at the same time as the high watermark allows. If your
connection pool is smaller, the other records wait for a connection. Set the pool's timeout longer than that wait, or
lower the high watermark.

### Shutdown

With the default timeouts, a shutdown can take up to 40 seconds if records are stuck. Kubernetes stops a pod after 30
seconds by default, so set `terminationGracePeriodSeconds` to at least 45. Also close the `Handle` on SIGTERM, or let
KPipe do it with `withShutdownHook(true)`.
