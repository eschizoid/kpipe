# Benchmark snapshot — 2026-12-26 CI parallel-processing capture

`ParallelProcessingBenchmark` for the nine arms in the comparison graph, with five forks and JMH 1.37. This is the
capture behind the comparison graph and the README figures. Every ratio below compares arms from the same run.

![Throughput and allocation of each arm](../../graphs/parallel_processing_gc_comparison.svg)

## What changed since the 2026-12-24 capture

- JMH no longer runs a full garbage collection before each iteration. See
  [With and without the forced collection](#with-and-without-the-forced-collection).
- KPipe is at `6ea1d745` instead of `dd750ac5`. It marks finished offsets without a lock (#476) and resumes fetching at
  9,500 records in flight instead of 7,000 (#478).
- The Reactor arm no longer waits for its 5 second commit, so all its cells are valid.
- The Atleon and Reactor arms build their Kafka consumer before the clock starts, as the other arms do.

## Environment

| Field         | Value                                                                      |
| ------------- | -------------------------------------------------------------------------- |
| Date (UTC)    | 2026-12-26 01:23 → 04:48                                                   |
| Hardware      | GitHub-hosted runner, standard public-repository size (4 vCPU)             |
| OS            | Ubuntu 26.04                                                               |
| JDK           | 25.0.4, GraalVM                                                            |
| Kafka broker  | 4.3.0 in a Testcontainers container (`apache/kafka:4.3.0`)                 |
| kafka-clients | 4.3.0, forced for every arm in `benchmarks/build.gradle.kts`               |
| KPipe         | `main` at `6ea1d745`, with `forceGC = false` from `a28b8933` (#485)        |
| Atleon        | 0.49.0, `AcknowledgementQueueMode.COMPACT_EAGER`                           |
| Confluent PC  | 0.5.3.3                                                                    |
| Reactor Kafka | 1.3.25                                                                     |
| Workflow run  | [51877048867](https://github.com/eschizoid/kpipe/actions/runs/51877048867) |

JMH ran with 5 forks, 3 warmup iterations, 5 measurement iterations, and the `gc` profiler.

## Throughput — unordered arms

Records per second, higher is better, with the JMH 99.9% error.

| Runtime                                 |     workMicros=0 |   workMicros=100 |  workMicros=1000 |
| --------------------------------------- | ---------------: | ---------------: | ---------------: |
| Raw `KafkaConsumer` + virtual threads   | 863,573 ± 73,734 | 593,270 ± 30,482 | 576,179 ± 34,712 |
| KPipe `PARALLEL`                        | 630,834 ± 43,941 | 454,879 ± 28,082 | 458,638 ± 42,902 |
| Atleon parallel                         | 568,926 ± 16,382 | 467,709 ± 18,274 | 467,098 ± 17,257 |
| Confluent Parallel Consumer `UNORDERED` |  116,335 ± 2,064 |  108,574 ± 1,924 |     68,785 ± 540 |
| Reactor Kafka                           | 637,815 ± 17,977 |  336,010 ± 8,916 |     85,220 ± 629 |
| Kafka Share Consumer                    |       4,732 ± 16 |       4,717 ± 18 |       4,693 ± 22 |

## Throughput — per-key ordered arms

| Runtime                           |     workMicros=0 |   workMicros=100 |  workMicros=1000 |
| --------------------------------- | ---------------: | ---------------: | ---------------: |
| KPipe `KEY_ORDERED`               | 624,140 ± 47,661 | 461,251 ± 27,723 | 318,389 ± 13,023 |
| Atleon key-ordered                | 685,562 ± 24,794 | 473,501 ± 20,339 |  342,643 ± 8,641 |
| Confluent Parallel Consumer `KEY` |   99,182 ± 1,812 |   95,339 ± 1,486 |     61,332 ± 462 |

## Ratios within this run

"Apart" means the two arms' error bands do not overlap.

| Ratio                                    | workMicros=0 | workMicros=100 | workMicros=1000 |
| ---------------------------------------- | -----------: | -------------: | --------------: |
| KPipe `PARALLEL` ÷ Atleon parallel       |         1.11 |           0.97 |            0.98 |
| Error bands                              |        apart |        overlap |         overlap |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered |         0.91 |           0.97 |            0.93 |
| Error bands                              |      overlap |        overlap |           apart |
| KPipe `PARALLEL` ÷ raw loop              |         0.73 |           0.77 |            0.80 |
| Error bands                              |        apart |          apart |           apart |
| KPipe `PARALLEL` ÷ Reactor Kafka         |         0.99 |           1.35 |            5.38 |
| Error bands                              |      overlap |          apart |           apart |
| KPipe `PARALLEL` ÷ Confluent `UNORDERED` |         5.42 |           4.19 |            6.67 |
| KPipe `KEY_ORDERED` ÷ Confluent `KEY`    |         6.29 |           4.84 |            5.19 |

KPipe `PARALLEL` leads Atleon parallel by 11% with no work, where the error bands are only just apart. Atleon
key-ordered leads KPipe `KEY_ORDERED` by 8% at 1 ms. The error bands of the two libraries overlap in the other four
pairs.

## The arms are not equally warm

An invocation is one run of 25,000 records with a new consumer. For KPipe and the raw loop, about half a second of each
invocation is not measured, but it uses up the iteration. Closing the consumer is the step that the benchmark waits for
in these arms and not in Atleon and Reactor. An iteration of 10 seconds therefore holds about 18 invocations of KPipe
and the raw loop, and 132 to 257 of Atleon. After three warmup iterations, KPipe has run about 54 times and Atleon about
400 to 770 times.

| Runtime                                 | Invocations per iteration at 0 / 100 / 1000 µs | Measured share of the iteration |
| --------------------------------------- | ---------------------------------------------: | ------------------------------: |
| Raw `KafkaConsumer` + virtual threads   |                                   19 / 19 / 19 |                         5 to 8% |
| KPipe `PARALLEL`                        |                                   18 / 18 / 18 |                        7 to 10% |
| KPipe `KEY_ORDERED`                     |                                   18 / 18 / 18 |                        7 to 14% |
| Confluent Parallel Consumer `UNORDERED` |                                   17 / 17 / 17 |                       37 to 62% |
| Atleon parallel                         |                                215 / 178 / 178 |                             95% |
| Atleon key-ordered                      |                                257 / 180 / 132 |                       94 to 96% |
| Reactor Kafka                           |                                 241 / 130 / 34 |                       94 to 99% |

These counts come from the bytes allocated per second and per record. The consumers of Atleon and Reactor close in the
background while the next invocations are measured, which works against those two arms. We did not measure how much.

All of the faster arms were still speeding up during the measurement. The table shows thousands of records per second in
the first and the last measured iteration, as the mean of the five forks.

| Runtime                               | workMicros=0 | workMicros=100 | workMicros=1000 |
| ------------------------------------- | -----------: | -------------: | --------------: |
| Raw `KafkaConsumer` + virtual threads |    761 → 998 |      555 → 645 |       530 → 640 |
| KPipe `PARALLEL`                      |    550 → 709 |      409 → 489 |       391 → 512 |
| Atleon parallel                       |    539 → 592 |      430 → 494 |       432 → 491 |
| KPipe `KEY_ORDERED`                   |    553 → 679 |      415 → 500 |       293 → 338 |
| Atleon key-ordered                    |    632 → 704 |      437 → 499 |       325 → 356 |

So this capture compares a KPipe that has processed about a tenth as many records as Atleon. The capture cannot say how
the two compare once both are warm.

## With and without the forced collection

A second run on the same day used `main` at `6ea1d745`, where JMH still forced a collection before each iteration.
Everything else was the same, but it ran on another runner. Its throughput was up to 1.6 times as high, and the data
does not show how much of that comes from the runner.

| Ratio                                    | Forced collection | workMicros=0 | workMicros=100 | workMicros=1000 |
| ---------------------------------------- | ----------------- | -----------: | -------------: | --------------: |
| KPipe `PARALLEL` ÷ Atleon parallel       | no                |         1.11 |           0.97 |            0.98 |
| KPipe `PARALLEL` ÷ Atleon parallel       | yes               |         1.03 |           0.79 |            0.81 |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered | no                |         0.91 |           0.97 |            0.93 |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered | yes               |         0.86 |           0.94 |            0.90 |

In that run Atleon parallel led `PARALLEL` by 26% at 100 µs and by 23% at 1 ms, and Atleon key-ordered led `KEY_ORDERED`
by 17% with no work and by 11% at 1 ms. The error bands are apart in all four pairs.

These two runs cannot separate the setting from the runner. At 100 µs and 1 ms, KPipe `PARALLEL` collected 2.6 to 3.2
times as often in the run with the forced collection. It spent 1.2% of the 250 seconds collecting there, but only about
8% of those seconds are measured for KPipe, so collections may have taken up to 15% of its measured time. Atleon's lead
over `PARALLEL` at 100 µs is larger in the captures where the raw loop is faster, so "level" may hold only on runners as
slow as this one.

The run with the forced collection is [51877060597](https://github.com/eschizoid/kpipe/actions/runs/51877060597).

## Throughput at 10 ms of work

A third run measured 10 ms per record with the same settings as the main capture, on another runner.

| Runtime                                 |        Records/s |
| --------------------------------------- | ---------------: |
| Raw `KafkaConsumer` + virtual threads   | 648,303 ± 40,223 |
| KPipe `PARALLEL`                        | 383,929 ± 23,392 |
| Atleon parallel                         | 418,394 ± 12,700 |
| KPipe `KEY_ORDERED`                     |     53,828 ± 354 |
| Atleon key-ordered                      |     54,618 ± 599 |
| Confluent Parallel Consumer `UNORDERED` |       9,694 ± 55 |
| Confluent Parallel Consumer `KEY`       |       9,695 ± 31 |
| Reactor Kafka                           |       9,782 ± 15 |
| Kafka Share Consumer                    |       4,463 ± 20 |

KPipe `PARALLEL` runs at 0.92 of Atleon parallel, and `KEY_ORDERED` at 0.99 of Atleon key-ordered. The error bands
overlap in both pairs. The Confluent and Reactor arms process at most 100 records at a time, which allows at most 10,000
records per second here and at most 100,000 at 1 ms. The run is
[51877072359](https://github.com/eschizoid/kpipe/actions/runs/51877072359).

## Allocation (gc profiler)

`gc.alloc.rate.norm`, bytes per record, lower is better.

| Runtime                                 | workMicros=0 | workMicros=100 | workMicros=1000 |
| --------------------------------------- | -----------: | -------------: | --------------: |
| Raw `KafkaConsumer` + virtual threads   |        1,002 |          1,422 |           1,456 |
| KPipe `PARALLEL`                        |        1,268 |          2,106 |           2,080 |
| Atleon parallel                         |        1,679 |          2,258 |           2,216 |
| Confluent Parallel Consumer `UNORDERED` |        3,327 |          3,171 |           3,203 |
| Reactor Kafka                           |          959 |          1,017 |           1,027 |
| Kafka Share Consumer                    |        1,446 |          1,915 |           1,900 |
| KPipe `KEY_ORDERED`                     |        1,130 |          1,137 |           1,135 |
| Atleon key-ordered                      |        1,401 |          1,415 |           1,409 |
| Confluent Parallel Consumer `KEY`       |        3,617 |          3,431 |           3,438 |

Each KPipe mode allocates less than the Atleon arm with the same ordering at every delay, at 0.76 to 0.94 of it.

Time spent collecting garbage, in milliseconds per million records. It includes collections during the setup and the
teardown of each invocation, which take most of the time of the KPipe arms.

| Runtime             | workMicros=0 | workMicros=100 | workMicros=1000 |
| ------------------- | -----------: | -------------: | --------------: |
| KPipe `PARALLEL`    |           46 |            137 |             142 |
| Atleon parallel     |           55 |             69 |              68 |
| KPipe `KEY_ORDERED` |           43 |             90 |              83 |
| Atleon key-ordered  |           51 |             53 |              57 |

KPipe spends less time per record than Atleon with no work, and more at 100 µs and 1 ms.

## Not in this capture

The latency benchmarks and the batch sink benchmark were not run. The latest record latency is in the
[2026-12-24 latency capture](../2026-12-24/2026-12-24-ci-latency.md).

## Raw output

Each file is the full JMH output of one run, including the `gc` profiler metrics.

- [`2026-12-26-ci-parallel.json`](2026-12-26-ci-parallel.json) is the main capture.
- [`2026-12-26-ci-parallel-forced-gc.json`](2026-12-26-ci-parallel-forced-gc.json) is the run with the forced
  collection.
- [`2026-12-26-ci-parallel-10ms.json`](2026-12-26-ci-parallel-10ms.json) is the run at 10 ms.
