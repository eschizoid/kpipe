# Benchmark snapshot — 2026-12-30 CI parallel-processing capture

`ParallelProcessingBenchmark` for the nine arms in the comparison graph, with five forks, 15 warmup iterations and JMH
1.37. This is the capture behind the comparison graph and the README figures. Each time per record is a run of its own
on its own machine, so every ratio below compares arms from one run. Do not compare the columns with each other.

![Throughput and allocation of each arm](../../graphs/parallel_processing_gc_comparison.svg)

## What changed since the 2026-12-26 capture

- The Parallel Consumer arms use the maintained fork, `bz.stub.parallelconsumer` 0.6.0.0, instead of Confluent's 0.5.3.3
  (#492).
- Parallel Consumer and Reactor Kafka may process 1,000 records at a time instead of 100. See
  [The limit of 1,000 records](#the-limit-of-1000-records).
- KPipe starts a key worker with less work in `KEY_ORDERED` mode (#489).

## Environment

| Field             | Value                                                                       |
| ----------------- | --------------------------------------------------------------------------- |
| Date (UTC)        | 2026-12-30 19:57 → 23:18                                                    |
| Hardware          | GitHub-hosted runners, standard public-repository size (4 vCPU)             |
| OS                | Ubuntu 26.04                                                                |
| JDK               | 25.0.4, GraalVM                                                             |
| Kafka broker      | 4.3.0 in a Testcontainers container (`apache/kafka:4.3.0`)                  |
| kafka-clients     | 4.3.0, forced for every arm in `benchmarks/build.gradle.kts`                |
| KPipe             | the library at `2f0af98d` and the benchmark settings of #492, at `6c28ce28` |
| Atleon            | 0.49.0, `AcknowledgementQueueMode.COMPACT_EAGER`                            |
| Parallel Consumer | `bz.stub.parallelconsumer` 0.6.0.0, `maxConcurrency=1000`                   |
| Reactor Kafka     | 1.3.25, `parallel(1000)`                                                    |

JMH ran with 5 forks, 15 warmup iterations, 5 measurement iterations, and the `gc` profiler. The work per record is a
wait, like a call to a database, and does not use the CPU.

| Work per record | Workflow run                                                               | Raw output                                                               |
| --------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| none            | [52828494253](https://github.com/eschizoid/kpipe/actions/runs/52828494253) | [`2026-12-30-ci-parallel-0us.json`](2026-12-30-ci-parallel-0us.json)     |
| 100 µs          | [52828500251](https://github.com/eschizoid/kpipe/actions/runs/52828500251) | [`2026-12-30-ci-parallel-100us.json`](2026-12-30-ci-parallel-100us.json) |
| 1 ms            | [52828506543](https://github.com/eschizoid/kpipe/actions/runs/52828506543) | [`2026-12-30-ci-parallel-1ms.json`](2026-12-30-ci-parallel-1ms.json)     |
| 10 ms           | [52828512198](https://github.com/eschizoid/kpipe/actions/runs/52828512198) | [`2026-12-30-ci-parallel-10ms.json`](2026-12-30-ci-parallel-10ms.json)   |
| 50 ms           | [52828518188](https://github.com/eschizoid/kpipe/actions/runs/52828518188) | [`2026-12-30-ci-parallel-50ms.json`](2026-12-30-ci-parallel-50ms.json)   |
| 100 ms          | [52828524008](https://github.com/eschizoid/kpipe/actions/runs/52828524008) | [`2026-12-30-ci-parallel-100ms.json`](2026-12-30-ci-parallel-100ms.json) |

## Throughput — unordered arms

Records per second, higher is better, with the JMH 99.9% error.

| Runtime                               |            no work |           100 µs |             1 ms |            10 ms |           50 ms |          100 ms |
| ------------------------------------- | -----------------: | ---------------: | ---------------: | ---------------: | --------------: | --------------: |
| Raw `KafkaConsumer` + virtual threads | 1,263,834 ± 48,074 | 950,269 ± 41,920 | 896,805 ± 30,682 | 736,434 ± 31,760 | 345,392 ± 6,033 | 196,952 ± 1,276 |
| KPipe `PARALLEL`                      |   960,861 ± 28,818 | 710,921 ± 37,678 | 690,788 ± 24,998 | 477,453 ± 10,358 | 146,431 ± 1,143 |    76,845 ± 419 |
| Atleon parallel                       |   781,765 ± 11,102 | 726,820 ± 14,525 | 697,978 ± 12,320 |  467,328 ± 8,599 | 144,605 ± 1,063 |    75,956 ± 283 |
| Parallel Consumer `UNORDERED`         |    172,183 ± 3,817 |  100,411 ± 2,290 |   90,807 ± 2,092 |     62,711 ± 775 |    17,731 ± 101 |      9,461 ± 29 |
| Reactor Kafka                         |   498,085 ± 14,757 | 475,295 ± 16,784 |  424,631 ± 6,388 |     93,701 ± 270 |     19,413 ± 95 |      9,864 ± 17 |
| Kafka Share Consumer                  |         4,803 ± 12 |       4,770 ± 17 |       4,725 ± 15 |       4,472 ± 11 |      3,457 ± 31 |      2,846 ± 68 |

## Throughput — per-key ordered arms

| Runtime                 |          no work |           100 µs |             1 ms |          10 ms |          50 ms |        100 ms |
| ----------------------- | ---------------: | ---------------: | ---------------: | -------------: | -------------: | ------------: |
| KPipe `KEY_ORDERED`     | 983,126 ± 45,695 | 723,026 ± 32,287 | 461,114 ± 11,355 |   75,649 ± 483 |    15,869 ± 66 |    7,991 ± 28 |
| Atleon key-ordered      | 941,633 ± 18,352 | 696,387 ± 15,963 |  385,401 ± 3,240 |   55,382 ± 219 |    11,473 ± 11 |     5,764 ± 5 |
| Parallel Consumer `KEY` |  130,343 ± 2,294 |   86,539 ± 1,685 |   70,590 ± 2,513 | 47,840 ± 1,193 | 16,022 ± 1,582 | 7,735 ± 1,567 |

## Ratios

"Level" means that the error bands of the two arms overlap. In every other cell they are apart.

| Ratio                                                    |      no work |       100 µs |         1 ms |        10 ms |        50 ms |       100 ms |
| -------------------------------------------------------- | -----------: | -----------: | -----------: | -----------: | -----------: | -----------: |
| KPipe `PARALLEL` ÷ Atleon parallel                       |         1.23 | 0.98 (level) | 0.99 (level) | 1.02 (level) | 1.01 (level) |         1.01 |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered                 | 1.04 (level) | 1.04 (level) |         1.20 |         1.37 |         1.38 |         1.39 |
| KPipe `PARALLEL` ÷ Reactor Kafka                         |         1.93 |         1.50 |         1.63 |         5.10 |         7.54 |         7.79 |
| KPipe `PARALLEL` ÷ Parallel Consumer `UNORDERED`         |         5.58 |         7.08 |         7.61 |         7.61 |         8.26 |         8.12 |
| KPipe `KEY_ORDERED` ÷ Parallel Consumer `KEY`            |         7.54 |         8.35 |         6.53 |         1.58 | 0.99 (level) | 1.03 (level) |
| KPipe `PARALLEL` ÷ Raw `KafkaConsumer` + virtual threads |         0.76 |         0.75 |         0.77 |         0.65 |         0.42 |         0.39 |

KPipe `PARALLEL` is 23% faster than Atleon parallel with no work. The two are level from 100 µs to 50 ms. At 100 ms
KPipe is 1% faster, with the error bands only just apart. With long waits both libraries reach their limit of 10,000
records in flight, and the limit decides the speed.

KPipe `KEY_ORDERED` and Atleon key-ordered are level with no work and at 100 µs. KPipe is 20% faster at 1 ms and 37 to
39% faster from 10 ms. We attribute that lead to #487, which keeps the keys of all partitions busy when the in-flight
limit is reached.

KPipe `KEY_ORDERED` is 6.5 to 8.4 times as fast as Parallel Consumer `KEY` up to 1 ms, and 1.6 times at 10 ms. At 50 ms
and 100 ms the two are level on average, but they behave differently. Parallel Consumer ran faster than KPipe in most
measured iterations, at up to 17,600 records per second at 50 ms and 9,400 at 100 ms. In the others it fell to as little
as 10,800 and 3,300. KPipe stayed between 15,700 and 16,100, and between 7,900 and 8,100. With 1,000 keys and one record
at a time per key, no library can process more than 20,000 records per second at 50 ms and 10,000 at 100 ms.

The raw loop does not hold the at-least-once guarantee. It has no backpressure and no offset tracking. It holds all
25,000 records at once, so its lead grows with the wait.

## The limit of 1,000 records

Parallel Consumer and Reactor Kafka process at most 1,000 records at a time here, and KPipe and Atleon at most 10,000.
The setup example in Parallel Consumer's README uses 1,000. The library needs one platform thread for each record it
processes, so we did not give it 10,000.

A limit of 1,000 allows at most 100,000 records per second at 10 ms, 20,000 at 50 ms and 10,000 at 100 ms. The setting
therefore decides much of the gap in the unordered arms from 10 ms. Up to 1 ms it allows far more than those arms reach.

The higher limit does not help everywhere. On the same day,
[a run with the limit of 100](https://github.com/eschizoid/kpipe/actions/runs/52789842916) measured Reactor Kafka at
844,500 records per second with no work, against 498,085 here, on a machine where the raw loop was 6% faster. We did not
measure which value is best for each library and each time per record.

## How warm each arm is

An invocation is one run of 25,000 records with a new consumer. For KPipe and the raw loop, about half a second of each
invocation is not measured, but it uses up the iteration. Closing the consumer is the step that the benchmark waits for
in these arms and not in Atleon and Reactor. The table shows the invocations in one iteration of 10 seconds, so even
after 15 warmup iterations KPipe has usually run far fewer times than Atleon.

| Runtime                               | no work | 100 µs | 1 ms | 10 ms | 50 ms | 100 ms |
| ------------------------------------- | ------: | -----: | ---: | ----: | ----: | -----: |
| Raw `KafkaConsumer` + virtual threads |      20 |     19 |   19 |    19 |    19 |     19 |
| KPipe `PARALLEL`                      |      19 |     19 |   19 |    19 |    16 |     14 |
| KPipe `KEY_ORDERED`                   |      19 |     19 |   19 |    15 |     6 |      3 |
| Atleon parallel                       |     299 |    278 |  267 |   181 |    58 |     31 |
| Atleon key-ordered                    |     357 |    267 |  150 |    22 |     5 |      3 |
| Parallel Consumer `UNORDERED`         |      19 |     19 |   19 |    18 |     6 |      4 |
| Reactor Kafka                         |     192 |    184 |  165 |    38 |     8 |      4 |

These counts come from the bytes allocated per second and per record. JMH lets the last invocation of an iteration
finish, so the counts are rounded up to whole invocations. The consumers of Atleon and Reactor close in the background
while the next invocations are measured, which works against those two arms. We did not measure how much.

The next table shows thousands of records per second in the first and the last measured iteration, as the mean of the
five forks.

| Runtime                               |       no work |    100 µs |      1 ms |       10 ms |       50 ms |      100 ms |
| ------------------------------------- | ------------: | --------: | --------: | ----------: | ----------: | ----------: |
| Raw `KafkaConsumer` + virtual threads | 1,258 → 1,179 | 966 → 872 | 888 → 905 |   754 → 720 |   344 → 341 |   196 → 197 |
| KPipe `PARALLEL`                      |   960 → 1,009 | 724 → 737 | 685 → 699 |   476 → 490 |   144 → 148 | 76.5 → 77.3 |
| Atleon parallel                       |     786 → 768 | 712 → 734 | 690 → 693 |   462 → 469 |   144 → 145 | 75.6 → 76.0 |
| KPipe `KEY_ORDERED`                   |   970 → 1,029 | 677 → 746 | 448 → 479 | 75.1 → 75.9 | 15.8 → 15.9 |   8.0 → 8.0 |
| Atleon key-ordered                    |     942 → 952 | 699 → 695 | 387 → 383 | 55.1 → 55.6 | 11.5 → 11.5 |   5.8 → 5.8 |

## How much repeated runs differ

The table compares KPipe with Atleon in three captures. The second one ran on the same day as this one, with the same
KPipe, Atleon and JMH settings, but with Confluent's Parallel Consumer and the limit of 100 in the other arms.

| KPipe ÷ Atleon                            |      no work |       100 µs |         1 ms |        10 ms |        50 ms |       100 ms |
| ----------------------------------------- | -----------: | -----------: | -----------: | -----------: | -----------: | -----------: |
| `PARALLEL`, 2026-12-26                    |         1.28 | 1.02 (level) | 1.02 (level) |         1.04 | 1.01 (level) |         1.02 |
| `PARALLEL`, 2026-12-30, second capture    |         1.18 |         1.10 |         1.05 |         1.03 |         1.02 | 1.01 (level) |
| `PARALLEL`, this capture                  |         1.23 | 0.98 (level) | 0.99 (level) | 1.02 (level) | 1.01 (level) |         1.01 |
| `KEY_ORDERED`, 2026-12-26, before #489    |         0.89 | 1.02 (level) |         1.17 |         1.37 |         1.39 |         1.39 |
| `KEY_ORDERED`, 2026-12-30, second capture | 0.95 (level) | 1.04 (level) |         1.20 |         1.37 |         1.38 |         1.38 |
| `KEY_ORDERED`, this capture               | 1.04 (level) | 1.04 (level) |         1.20 |         1.37 |         1.38 |         1.39 |

The lead of `PARALLEL` with no work and the lead of `KEY_ORDERED` from 1 ms are in every capture. The leads of
`PARALLEL` from 100 µs are not, so we do not claim them. The second capture is the runs
[52789842916](https://github.com/eschizoid/kpipe/actions/runs/52789842916),
[52789848832](https://github.com/eschizoid/kpipe/actions/runs/52789848832),
[52789854315](https://github.com/eschizoid/kpipe/actions/runs/52789854315),
[52789859933](https://github.com/eschizoid/kpipe/actions/runs/52789859933),
[52789866128](https://github.com/eschizoid/kpipe/actions/runs/52789866128) and
[52789872134](https://github.com/eschizoid/kpipe/actions/runs/52789872134).

## Allocation (gc profiler)

`gc.alloc.rate.norm`, bytes per record, lower is better.

| Runtime                               | no work | 100 µs |  1 ms | 10 ms | 50 ms | 100 ms |
| ------------------------------------- | ------: | -----: | ----: | ----: | ----: | -----: |
| Raw `KafkaConsumer` + virtual threads |     994 |  1,408 | 1,397 | 1,432 | 1,426 |  1,409 |
| KPipe `PARALLEL`                      |   1,250 |  2,056 | 2,047 | 2,080 | 2,044 |  2,010 |
| Atleon parallel                       |   1,669 |  2,237 | 2,275 | 2,285 | 2,330 |  2,354 |
| Parallel Consumer `UNORDERED`         |   3,067 |  3,053 | 3,060 | 3,020 | 3,051 |  3,089 |
| Reactor Kafka                         |   1,287 |  1,221 | 1,154 | 1,136 | 1,161 |  1,183 |
| Kafka Share Consumer                  |   1,466 |  1,885 | 1,884 | 1,873 | 1,860 |  1,886 |
| KPipe `KEY_ORDERED`                   |     975 |  1,043 | 1,028 | 1,009 | 1,010 |  1,019 |
| Atleon key-ordered                    |   1,445 |  1,414 | 1,401 | 1,404 | 1,426 |  1,427 |
| Parallel Consumer `KEY`               |   3,357 |  3,567 | 3,701 | 4,538 | 9,214 | 12,281 |

Each KPipe mode allocates less than the Atleon arm with the same ordering at every delay, at 0.67 to 0.92 of it.

Time spent collecting garbage, in milliseconds per million records. It includes collections during the setup and the
teardown of each invocation, which take most of the time of the KPipe arms. The table counts whole invocations and the
graph counts 10 seconds per iteration, so their figures differ by up to a few percent.

| Runtime             | no work | 100 µs | 1 ms | 10 ms | 50 ms | 100 ms |
| ------------------- | ------: | -----: | ---: | ----: | ----: | -----: |
| KPipe `PARALLEL`    |      35 |     75 |   73 |   120 |   130 |    120 |
| Atleon parallel     |      46 |     60 |   63 |    65 |    71 |     79 |
| KPipe `KEY_ORDERED` |      31 |     48 |   73 |    61 |   124 |    244 |
| Atleon key-ordered  |      42 |     48 |   47 |   100 |   263 |    349 |

## Not in this capture

The latency benchmarks and the batch sink benchmark were not run. The latest record latency is in the
[2026-12-24 latency capture](../2026-12-24/2026-12-24-ci-latency.md).
