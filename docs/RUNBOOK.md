# Runbook

This page says what to do when a KPipe consumer has a problem, which alerts to set up, and how much memory to give it.
[OBSERVABILITY.md](OBSERVABILITY.md) describes each metric, and [GUARANTEES.md](GUARANTEES.md) explains why the steps
below are safe.

The page often mentions the high watermark. It is the number of unfinished records at which KPipe stops fetching, 10,000
by default, and you set it as the first value of `withBackpressure`.

## Alerts

Start with these thresholds and adjust them to your traffic. The queries use the metric names that Prometheus shows when
you run the collector from [`infra/observability/`](../infra/observability).

| Alert                  | Query                                                                                                                                         | For    | Severity | Go to                                                     |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ------ | -------- | --------------------------------------------------------- |
| Consumer unhealthy     | `kpipe_consumer_unhealthy > 0`                                                                                                                | 5 min  | Page     | [No records are consumed](#no-records-are-consumed)       |
| Consumer gone          | `absent(kpipe_consumer_records_in_flight{messaging_consumer_group_name="<group>"})`                                                           | 5 min  | Page     | [No records are consumed](#no-records-are-consumed)       |
| No records consumed    | `kpipe_consumer_lag > 0 unless rate(kpipe_consumer_records_received_total[5m]) > 0`                                                           | 5 min  | Page     | [No records are consumed](#no-records-are-consumed)       |
| Dead-letter sends fail | `increase(kpipe_consumer_dlq_failed_total[5m]) > 0 or (kpipe_consumer_dlq_failed_total > 0 unless kpipe_consumer_dlq_failed_total offset 5m)` | 0      | Page     | [Dead-letter sends fail](#dead-letter-sends-fail)         |
| Lag keeps growing      | `kpipe_consumer_lag > 1000 and deriv(kpipe_consumer_lag[15m]) > 0`                                                                            | 30 min | Page     | [Lag keeps growing](#lag-keeps-growing)                   |
| Records fail           | `rate(kpipe_consumer_records_failed_total[10m]) > 0.01 * rate(kpipe_consumer_records_received_total[10m])`                                    | 10 min | Ticket   | [Records fail](#records-fail)                             |
| Offset commits fail    | `increase(kpipe_consumer_offsets_commit_failures_total[15m]) > 0`                                                                             | 15 min | Ticket   | [The committed offset stops](#the-committed-offset-stops) |

- The first alert counts the running consumers whose circuit breaker is open or whose Kafka polls have failed for 30
  seconds or more.
- The second alert fires about 10 minutes after the last consumer of the group stops, because the collector keeps the
  last value for 5 minutes. It does not fire while any consumer of the group still runs, so also alert on containers
  that restart.
- The dead-letter alert can also fire once after Prometheus or the collector was down for more than 5 minutes.
- Consumers of the same group and topic in one process share their metrics. A consumer that stops receiving records can
  therefore be hidden by another one that still receives them.

Also set an alert on the consumer group's lag in your Kafka monitoring, because Kafka measures it from the committed
offset. When it grows and `kpipe.consumer.lag` does not, go to
[The committed offset stops](#the-committed-offset-stops). The `kpipe.consumer.lag` metric is measured from the last
record KPipe fetched, so it does not show records whose offsets are not committed.

The rest of this page writes metric names as KPipe defines them. In Prometheus, the dots are underscores and counters
end in `_total`, so `kpipe.consumer.dlq.failed` is `kpipe_consumer_dlq_failed_total`.

## No records are consumed

First, find out which of these states the consumer is in. The health endpoint shows it in lowercase, and
`handle.health()` shows it in capitals. If you can't reach them, use the metric or the log line.

| State                         | `health()`                        | Metric                                                                 | Log line                       |
| ----------------------------- | --------------------------------- | ---------------------------------------------------------------------- | ------------------------------ |
| Stopped                       | `running` is false                | `kpipe.consumer.records.in_flight` is missing 5 minutes after the stop | See step 1                     |
| Kafka polls fail              | `pollsFailing` is true            | `kpipe.consumer.poll.failures` went up                                 | `Kafka poll failed`            |
| Circuit breaker open          | `circuitBreaker` is `open`        | `kpipe.consumer.circuit_breaker.state` is 1 for `open`                 | `Circuit breaker tripped`      |
| Too many unfinished records   | `pauseSources` has `backpressure` | `kpipe.consumer.backpressure.time` keeps rising                        | `Backpressure triggered`       |
| Paused by your code           | `pauseSources` has `manual`       | None                                                                   | None                           |
| Out of keys, in `KEY_ORDERED` | None                              | None                                                                   | `KEY_ORDERED dispatch stalled` |

1. If the consumer stopped, find the last WARNING or ERROR line from `KPipeConsumer`.
   - `Kafka poll failed in a way this client cannot recover from` comes with the cause. With a
     `FencedInstanceIdException` or an `UnreleasedInstanceIdException`, two consumers use the same `group.instance.id`,
     so give each its own. With a `GroupAuthorizationException`, restore the group's ACL. Then restart the consumer.
   - `The consumer thread was interrupted` means that code in your operator or sink set the thread's interrupt flag, in
     `SEQUENTIAL` mode. Fix that code, and restart the consumer.
2. If Kafka polls fail, the exception in the log gives the cause, for example a missing ACL or wrong credentials.
   - Fix the cause. The consumer then continues by itself and is healthy again within about a minute. It logs
     `Kafka polls are succeeding again`.
   - If it is still unhealthy after two minutes, restart it. With `group.protocol=consumer`, the Kafka client can leave
     its group for good without reporting it, and only a new client can join again.
3. If the circuit breaker is open, go to [The circuit breaker opened](#the-circuit-breaker-opened).
4. If there are too many unfinished records, look for a call that hangs, as described in
   [The committed offset stops](#the-committed-offset-stops).
5. If your code called `pause()`, call `resume()` to continue.
6. If the consumer is out of keys, go to [KEY_ORDERED dispatch stalled](#key_ordered-dispatch-stalled).

## Records fail

The `kpipe.consumer.records.failed` metric counts the records that failed after their retries, or at once if a retry
cannot help. KPipe commits their offsets and continues with the next records. What happens to a failed record depends on
your configuration.

- With a dead-letter topic, KPipe stores the record there, and `kpipe.consumer.dlq.sent` counts it. If that send fails,
  KPipe does not commit the offset, as described in [Dead-letter sends fail](#dead-letter-sends-fail).
- Without one, KPipe calls your error handler and skips the record. The default handler only logs a warning, which
  contains `Record failed for good` and then the topic, the partition and the offset. To process the record again, read
  it from there.

If you have a dead-letter topic, follow these steps.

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
in a system that your sink calls. The records that KPipe was already processing are finished, and they can fail too. In
`PARALLEL` and `KEY_ORDERED`, they are at most the high watermark plus one poll, which is 10,500 with the defaults.

1. Check the systems that your sink calls, and fix the one that fails. The log line `Circuit breaker tripped` shows the
   failure rate.
2. Decide whether KPipe may keep testing the system during the repair. After each `openDuration`, KPipe processes one
   record as a test, in every processing mode. If the record fails, it goes to the dead-letter topic, or is skipped if
   you have none, and KPipe waits for another `openDuration`. With 30 seconds, about 120 records fail in an hour. Many
   more fail if the consumer reads several topics and only one topic's sink is down, because a test record from another
   topic closes the breaker. If you can't accept these failures, stop the tests in one of these ways.
   - Set the number of replicas of your deployment to zero. Do not only stop the consumer, because Kubernetes then
     restarts the container and the tests continue.
   - If your code builds a `KPipeConsumer` itself, you can call `pause()` instead. After the next `openDuration`, the
     paused consumer reports that it is healthy, although it does not consume.
3. After the repair, set the number of replicas back, or call `resume()` if you paused. If you did neither, wait for
   `openDuration`. The breaker closes when a test record succeeds, and KPipe then processes the records it held back.
4. Replay the records in the dead-letter topic, as described in [Records fail](#records-fail).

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

1. Run `kafka-consumer-groups.sh --bootstrap-server <broker> --describe --group <group>` twice. Wait at least twice the
   commit interval in between, which is one minute with the default of 30 seconds. If a partition's `CURRENT-OFFSET` did
   not change while its records were processed, the record at that offset is unfinished.
2. If `kpipe.consumer.dlq.failed` went up, go to [Dead-letter sends fail](#dead-letter-sends-fail).
3. If `kpipe.consumer.offsets.commit_failures` keeps going up, the commits themselves fail. The exceptions are in the
   log lines from `KafkaOffsetManager`. A few failures during a rebalance are normal.
4. If neither metric changed, a call in your code probably hangs. Run
   `jcmd <pid> Thread.dump_to_file -overwrite /tmp/threads.txt` and search the file for your operator or sink. Do not
   use `jstack`, because it does not list virtual threads. If the image has no `jcmd`, run it from a container with a
   JDK of the same version that shares the pod's processes and user. The file is then at
   `/proc/<pid>/root/tmp/threads.txt`. On JDK 25, taking the dump can crash the process in rare cases
   ([JDK-8364343](https://bugs.openjdk.org/browse/JDK-8364343)). Take it only when you are ready to restart anyway.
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
poll. They need up to 86 MB, plus each value twice, as the bytes from Kafka and as the decoded object. If both take 20
KB, plan for about 510 MB. Then add the Kafka client's fetch buffers, which can take up to `fetch.max.bytes` (50 MB by
default) for each broker.

To use less memory, lower the high watermark first.

### Connections

In `PARALLEL` mode, KPipe can call your sink for as many records at the same time as the high watermark allows. If your
connection pool is smaller, the other records wait for a connection. Set the pool's timeout longer than that wait, or
lower the high watermark.

### Shutdown

With the default timeouts, a shutdown can take up to 40 seconds if records are stuck. Kubernetes stops a pod after 30
seconds by default, so set `terminationGracePeriodSeconds` to at least 45. Also close the `Handle` on SIGTERM, or let
KPipe do it with `withShutdownHook(true)`.
