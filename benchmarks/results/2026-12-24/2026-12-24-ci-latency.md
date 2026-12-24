# Benchmark snapshot — 2026-12-24 CI record latency

How long a single record takes in each KPipe processing mode, next to a raw `KafkaConsumer` that starts a virtual thread
per record. This is the first published capture of `PerRecordLatencyHarness`.

![How long a single record takes](../../graphs/latency.svg)

## Environment

| Field         | Value                                                                         |
| ------------- | ----------------------------------------------------------------------------- |
| Date (UTC)    | 2026-12-24 14:56 → 16:14                                                      |
| Hardware      | 20 GitHub-hosted runners, standard public-repository size (4 vCPU)            |
| OS            | Ubuntu 26.04                                                                  |
| JDK           | Temurin 25.0.5.1+2                                                            |
| Kafka broker  | 4.3.0 in a Testcontainers container (`apache/kafka:4.3.0`) on the same runner |
| kafka-clients | 4.3.0, forced in `benchmarks/build.gradle.kts`                                |
| KPipe         | `main` at `dd750ac5`, with the harness of #472                                |
| Workflow run  | [51608924291](https://github.com/eschizoid/kpipe/actions/runs/51608924291)    |

## Scope

Records arrive at random moments, 500 per second on average, on a topic with 8 partitions. Each arm and load ran in a
JVM of its own for 60 seconds of warm-up and 60 seconds of measurement, which is 30,000 records. Latency runs from the
moment a record should have been sent until its work is done. The work is a wait, like a call to a database.
[METHODOLOGY.md](../../METHODOLOGY.md#per-record-latency-harness-true-tail-latency) describes the method.

## Record latency — PerRecordLatencyHarness

Milliseconds, lower is better. Each figure is the median of the 20 runs, with its 99% interval in parentheses. The last
column takes the raw consumer's p50 off the arm's p50 in each run first.

### 500 records/s, no work, 1,000 keys

| Runtime                               |                 p50 |                 p95 |                 p99 |               p99.9 |       p50 added to raw |
| ------------------------------------- | ------------------: | ------------------: | ------------------: | ------------------: | ---------------------: |
| KPipe `KEY_ORDERED`                   | 0.46 (0.35 to 0.50) | 0.67 (0.57 to 0.83) | 0.98 (0.74 to 1.26) | 2.92 (2.35 to 3.72) | +0.02 (+0.01 to +0.04) |
| KPipe `PARALLEL`                      | 0.46 (0.35 to 0.49) | 0.66 (0.58 to 0.72) | 0.94 (0.76 to 1.31) | 3.27 (2.24 to 5.50) | +0.02 (+0.01 to +0.03) |
| KPipe `SEQUENTIAL`                    | 0.44 (0.34 to 0.47) | 0.64 (0.57 to 0.78) | 0.91 (0.72 to 1.04) | 3.58 (2.44 to 5.92) | +0.00 (-0.01 to +0.01) |
| Raw `KafkaConsumer` + virtual threads | 0.44 (0.34 to 0.46) | 0.62 (0.56 to 0.76) | 0.93 (0.71 to 1.18) | 2.69 (2.13 to 4.77) |                        |

### 500 records/s, 1 ms of work, 1,000 keys

| Runtime                               |                 p50 |                 p95 |                 p99 |                 p99.9 |       p50 added to raw |
| ------------------------------------- | ------------------: | ------------------: | ------------------: | --------------------: | ---------------------: |
| KPipe `KEY_ORDERED`                   | 1.53 (1.42 to 1.57) | 1.74 (1.63 to 1.89) | 1.99 (1.83 to 2.17) |   4.23 (3.25 to 5.96) | +0.03 (+0.01 to +0.04) |
| KPipe `PARALLEL`                      | 1.54 (1.43 to 1.63) | 1.73 (1.62 to 1.89) | 2.06 (1.85 to 2.67) |   4.85 (3.63 to 6.02) | +0.02 (+0.01 to +0.03) |
| KPipe `SEQUENTIAL`                    | 1.85 (1.80 to 1.98) | 4.49 (4.29 to 4.75) | 6.48 (6.23 to 6.75) | 10.32 (9.47 to 13.15) | +0.38 (+0.31 to +0.43) |
| Raw `KafkaConsumer` + virtual threads | 1.51 (1.41 to 1.53) | 1.70 (1.61 to 1.81) | 1.96 (1.79 to 2.31) |   4.47 (3.53 to 5.95) |                        |

### 500 records/s, 10 ms of work, 1,000 keys

| Runtime                               |                                                      p50 |                    p95 |                    p99 |                  p99.9 |       p50 added to raw |
| ------------------------------------- | -------------------------------------------------------: | ---------------------: | ---------------------: | ---------------------: | ---------------------: |
| KPipe `KEY_ORDERED`                   |                                   10.53 (10.42 to 10.60) | 10.73 (10.65 to 10.90) | 11.14 (10.93 to 11.76) | 19.12 (18.77 to 19.72) | +0.02 (+0.00 to +0.04) |
| KPipe `PARALLEL`                      |                                   10.55 (10.43 to 10.58) | 10.73 (10.67 to 10.89) | 10.95 (10.85 to 11.53) | 13.75 (12.86 to 16.09) | +0.02 (+0.00 to +0.04) |
| KPipe `SEQUENTIAL`                    | did not keep up in 20 of 20 runs, processed 99 records/s |                        |                        |                        |                        |
| Raw `KafkaConsumer` + virtual threads |                                   10.51 (10.42 to 10.56) | 10.68 (10.53 to 10.83) | 10.94 (10.78 to 11.28) | 13.76 (12.87 to 16.62) |                        |

### 500 records/s, 10 ms of work, 10 keys

| Runtime                               |                                                      p50 |                    p95 |                    p99 |                  p99.9 |       p50 added to raw |
| ------------------------------------- | -------------------------------------------------------: | ---------------------: | ---------------------: | ---------------------: | ---------------------: |
| KPipe `KEY_ORDERED`                   |                                   10.91 (10.84 to 11.22) | 31.59 (31.09 to 31.93) | 44.80 (43.65 to 45.60) | 63.00 (59.05 to 71.59) | +0.44 (+0.34 to +0.68) |
| KPipe `PARALLEL`                      |                                   10.54 (10.44 to 10.59) | 10.73 (10.64 to 10.89) | 10.96 (10.82 to 11.26) | 14.46 (13.28 to 16.11) | +0.03 (+0.01 to +0.05) |
| KPipe `SEQUENTIAL`                    | did not keep up in 20 of 20 runs, processed 99 records/s |                        |                        |                        |                        |
| Raw `KafkaConsumer` + virtual threads |                                   10.50 (10.42 to 10.54) | 10.69 (10.64 to 10.83) | 10.94 (10.82 to 11.12) | 13.78 (12.89 to 15.15) |                        |

### Observations

- `PARALLEL` adds 0.02 to 0.03 ms to a typical record. The intervals of its p95 and p99 overlap with the raw consumer's
  under every load.
- `KEY_ORDERED` adds as little while few records share a key. With 10 keys that are each busy half of the time, records
  wait for earlier ones with the same key, and p99 is 44.8 ms instead of 10.9. A simulated queue for each key, at the
  same rate and with 10.06 ms of work, gives a p50, p95 and p99 of 10.2, 30.9 and 43.8 ms, so nearly all of it is the
  price of the order.
- `SEQUENTIAL` processes one record at a time for the whole consumer. With 1 ms of work it keeps up, but p99 is 6.5 ms
  instead of 2.0. With 10 ms of work it processed 98 to 99 records per second and fell behind in every run.

## What these figures do not show

- Other rates, work that uses the CPU, a broker across a network, or more than one broker.
- The time until an offset is committed. Latency ends when the work is done.
- KPipe's own cost in p95 and above. Those figures also contain the waiting that the order causes.
- A comparison with the throughput captures, which ran on GraalVM.

## Pitfalls in this run

- The median changed by -0.1% on average from the first to the second half of a measurement, and by 16.3% at most. That
  largest change is `SEQUENTIAL` without work in run 1, from 0.45 to 0.38 ms. It moved by more than 5% in 4 of the 280
  measurements that kept up.
- In run 19 the producer reached one new topic before its partitions had a leader and sent some warm-up records again.

## Raw output

[`latency/`](latency) has the JSON of each run, named after its seed. The commit in them is a temporary branch that
added a push trigger to the workflow, because GitHub starts a workflow by hand only once it is on `main`.
