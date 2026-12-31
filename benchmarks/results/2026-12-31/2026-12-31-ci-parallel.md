# Benchmark snapshot — 2026-12-31 CI parallel-processing capture

`ParallelProcessingBenchmark` for the nine arms in the comparison graph, with five forks, 15 warmup iterations and JMH
1.37. This is the capture behind the comparison graph and the README figures. Each time per record is a run of its own
on its own machine, so every ratio below compares arms from one run. Do not compare the columns with each other.

![Throughput and allocation of each arm](../../graphs/parallel_processing_gc_comparison.svg)

## What changed since the 2026-12-30 capture

- The benchmarks run on Temurin instead of GraalVM.
  [A bug in GraalVM's compiler](https://github.com/oracle/graal/issues/14501) can give an operator or sink another
  record's key and headers, and our README tells users not to run it.
- KPipe has three fixes for pauses and shutdown (#493, #496, #497). The benchmark settings are the same.

## Environment

| Field             | Value                                                           |
| ----------------- | --------------------------------------------------------------- |
| Date (UTC)        | 2026-12-31 13:19 → 16:32                                        |
| Hardware          | GitHub-hosted runners, standard public-repository size (4 vCPU) |
| OS                | Ubuntu 26.04                                                    |
| JDK               | 25.0.5, Temurin                                                 |
| Kafka broker      | 4.3.0 in a Testcontainers container (`apache/kafka:4.3.0`)      |
| kafka-clients     | 4.3.0, forced for every arm in `benchmarks/build.gradle.kts`    |
| KPipe             | the library at `1aa804de`                                       |
| Atleon            | 0.49.0, `AcknowledgementQueueMode.COMPACT_EAGER`                |
| Parallel Consumer | `bz.stub.parallelconsumer` 0.6.0.0, `maxConcurrency=1000`       |
| Reactor Kafka     | 1.3.25, `parallel(1000)`                                        |

JMH ran with 5 forks, 15 warmup iterations, 5 measurement iterations, and the `gc` profiler. The work per record is a
wait, like a call to a database, and does not use the CPU.

| Work per record | Workflow run                                                               | Raw output                                                               |
| --------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| none            | [52971901867](https://github.com/eschizoid/kpipe/actions/runs/52971901867) | [`2026-12-31-ci-parallel-0us.json`](2026-12-31-ci-parallel-0us.json)     |
| 100 µs          | [52971922202](https://github.com/eschizoid/kpipe/actions/runs/52971922202) | [`2026-12-31-ci-parallel-100us.json`](2026-12-31-ci-parallel-100us.json) |
| 1 ms            | [52971944677](https://github.com/eschizoid/kpipe/actions/runs/52971944677) | [`2026-12-31-ci-parallel-1ms.json`](2026-12-31-ci-parallel-1ms.json)     |
| 10 ms           | [52971967035](https://github.com/eschizoid/kpipe/actions/runs/52971967035) | [`2026-12-31-ci-parallel-10ms.json`](2026-12-31-ci-parallel-10ms.json)   |
| 50 ms           | [52971989664](https://github.com/eschizoid/kpipe/actions/runs/52971989664) | [`2026-12-31-ci-parallel-50ms.json`](2026-12-31-ci-parallel-50ms.json)   |
| 100 ms          | [52972011047](https://github.com/eschizoid/kpipe/actions/runs/52972011047) | [`2026-12-31-ci-parallel-100ms.json`](2026-12-31-ci-parallel-100ms.json) |

## Throughput — unordered arms

Records per second, higher is better, with the JMH 99.9% error.

| Runtime                               |            no work |             100 µs |             1 ms |            10 ms |           50 ms |          100 ms |
| ------------------------------------- | -----------------: | -----------------: | ---------------: | ---------------: | --------------: | --------------: |
| Raw `KafkaConsumer` + virtual threads | 1,249,427 ± 50,501 | 1,063,878 ± 41,956 | 846,958 ± 35,186 | 894,011 ± 25,853 | 339,193 ± 7,537 | 203,243 ± 1,623 |
| KPipe `PARALLEL`                      | 1,038,125 ± 46,463 |   812,617 ± 26,736 | 644,774 ± 28,272 | 552,066 ± 13,858 |   147,029 ± 896 |    77,558 ± 297 |
| Atleon parallel                       |   781,470 ± 13,432 |   776,589 ± 18,186 | 630,451 ± 20,195 |  524,882 ± 8,013 |   145,142 ± 841 |    77,051 ± 302 |
| Parallel Consumer `UNORDERED`         |    152,369 ± 2,737 |    128,661 ± 3,461 |   88,099 ± 2,292 |     72,317 ± 743 |     17,973 ± 87 |      9,495 ± 15 |
| Reactor Kafka                         |   505,869 ± 22,786 |   454,487 ± 10,212 | 315,882 ± 33,125 |     94,938 ± 162 |     19,645 ± 28 |       9,901 ± 7 |
| Kafka Share Consumer                  |         4,806 ± 12 |         4,818 ± 13 |       4,777 ± 15 |       4,533 ± 18 |      3,517 ± 42 |      2,752 ± 79 |

## Throughput — per-key ordered arms

| Runtime                 |            no work |           100 µs |             1 ms |          10 ms |          50 ms |        100 ms |
| ----------------------- | -----------------: | ---------------: | ---------------: | -------------: | -------------: | ------------: |
| KPipe `KEY_ORDERED`     |   974,761 ± 34,704 | 804,291 ± 32,019 | 455,485 ± 11,771 |   76,923 ± 313 |    15,905 ± 43 |    7,997 ± 26 |
| Atleon key-ordered      | 1,026,949 ± 26,280 | 746,878 ± 15,099 |  381,221 ± 3,881 |   55,953 ± 143 |    11,485 ± 13 |     5,771 ± 5 |
| Parallel Consumer `KEY` |    123,493 ± 4,674 |  105,356 ± 2,370 |   70,983 ± 1,589 | 58,941 ± 1,330 | 16,507 ± 1,336 | 8,087 ± 1,265 |

## Ratios

"Level" means that the error bands of the two arms overlap. In every other cell they are apart.

| Ratio                                                    |      no work |       100 µs |         1 ms | 10 ms |        50 ms |       100 ms |
| -------------------------------------------------------- | -----------: | -----------: | -----------: | ----: | -----------: | -----------: |
| KPipe `PARALLEL` ÷ Atleon parallel                       |         1.33 | 1.05 (level) | 1.02 (level) |  1.05 |         1.01 | 1.01 (level) |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered                 | 0.95 (level) |         1.08 |         1.19 |  1.37 |         1.38 |         1.39 |
| KPipe `PARALLEL` ÷ Reactor Kafka                         |         2.05 |         1.79 |         2.04 |  5.82 |         7.48 |         7.83 |
| KPipe `PARALLEL` ÷ Parallel Consumer `UNORDERED`         |         6.81 |         6.32 |         7.32 |  7.63 |         8.18 |         8.17 |
| KPipe `KEY_ORDERED` ÷ Parallel Consumer `KEY`            |         7.89 |         7.63 |         6.42 |  1.31 | 0.96 (level) | 0.99 (level) |
| KPipe `PARALLEL` ÷ Raw `KafkaConsumer` + virtual threads |         0.83 |         0.76 |         0.76 |  0.62 |         0.43 |         0.38 |

KPipe `PARALLEL` is 33% faster than Atleon parallel with no work and 5% faster at 10 ms. At 50 ms it is 1% faster, with
the error bands only just apart. The two are level at 100 µs, 1 ms and 100 ms. With long waits both libraries reach
their limit of 10,000 records in flight, and the limit decides the speed.

With no work, Atleon key-ordered is 5% faster than KPipe `KEY_ORDERED` on average. The error bands overlap, so the table
says "level", but each of Atleon's five forks was faster than each of KPipe's. KPipe is 8% faster at 100 µs, 19% faster
at 1 ms and 37 to 39% faster from 10 ms.

KPipe `KEY_ORDERED` is 6.4 to 7.9 times as fast as Parallel Consumer `KEY` up to 1 ms, and 1.3 times at 10 ms. At 50 ms
and 100 ms the two are level on average, but they behave differently. Parallel Consumer ran faster than KPipe in most
measured iterations, at up to 17,700 records per second at 50 ms and 9,400 at 100 ms. In the others it fell to as little
as 10,700 and 4,500. At 50 ms each of its five forks was also faster than each of KPipe's. KPipe stayed between 15,800
and 16,000, and between 7,900 and 8,100. With 1,000 keys and one record at a time per key, no library can process more
than 20,000 records per second at 50 ms and 10,000 at 100 ms.

The raw loop does not hold the at-least-once guarantee. It has no backpressure and no offset tracking. It holds all
25,000 records at once, so its lead grows with the wait.

## The limit of 1,000 records

Parallel Consumer and Reactor Kafka process at most 1,000 records at a time here, and KPipe and Atleon at most 10,000.
The setup example in Parallel Consumer's README uses 1,000. The library needs one platform thread for each record it
processes, so we did not give it 10,000.

A limit of 1,000 allows at most 100,000 records per second at 10 ms, 20,000 at 50 ms and 10,000 at 100 ms. The setting
therefore decides much of the gap in the unordered arms from 10 ms. Up to 1 ms it allows far more than those arms reach.

The higher limit does not help everywhere. On 2026-12-30, on GraalVM,
[a run with the limit of 100](https://github.com/eschizoid/kpipe/actions/runs/52789842916) measured Reactor Kafka at
844,500 records per second with no work, against 498,085 with the limit of 1,000. We did not repeat it on Temurin, and
we did not measure which value is best for each library and each time per record.

## How warm each arm is

An invocation is one run of 25,000 records with a new consumer. For KPipe and the raw loop, about half a second of each
invocation is not measured, but it uses up the iteration. Closing the consumer is the step that the benchmark waits for
in these arms and not in Atleon and Reactor. The table shows the invocations in one iteration of 10 seconds, so even
after 15 warmup iterations KPipe has usually run far fewer times than Atleon.

| Runtime                               | no work | 100 µs | 1 ms | 10 ms | 50 ms | 100 ms |
| ------------------------------------- | ------: | -----: | ---: | ----: | ----: | -----: |
| Raw `KafkaConsumer` + virtual threads |      20 |     19 |   19 |    20 |    19 |     19 |
| KPipe `PARALLEL`                      |      19 |     19 |   19 |    19 |    16 |     14 |
| KPipe `KEY_ORDERED`                   |      19 |     19 |   19 |    15 |     6 |      3 |
| Atleon parallel                       |     298 |    298 |  242 |   205 |    58 |     31 |
| Atleon key-ordered                    |     387 |    288 |  149 |    23 |     5 |      3 |
| Parallel Consumer `UNORDERED`         |      19 |     19 |   19 |    19 |     6 |      4 |
| Reactor Kafka                         |     195 |    177 |  124 |    38 |     8 |      4 |

These counts come from the bytes allocated per second and per record. JMH lets the last invocation of an iteration
finish, so the counts are rounded up to whole invocations. The consumers of Atleon and Reactor close in the background
while the next invocations are measured, which works against those two arms. We did not measure how much.

The next table shows thousands of records per second in the first and the last measured iteration, as the mean of the
five forks.

| Runtime                               |       no work |        100 µs |      1 ms |       10 ms |       50 ms |      100 ms |
| ------------------------------------- | ------------: | ------------: | --------: | ----------: | ----------: | ----------: |
| Raw `KafkaConsumer` + virtual threads | 1,250 → 1,191 | 1,063 → 1,017 | 873 → 836 |   887 → 874 |   341 → 341 |   203 → 203 |
| KPipe `PARALLEL`                      |   999 → 1,082 |     818 → 816 | 630 → 673 |   544 → 563 |   145 → 148 | 77.0 → 77.8 |
| Atleon parallel                       |     795 → 767 |     783 → 766 | 626 → 631 |   522 → 530 |   145 → 145 | 76.9 → 77.1 |
| KPipe `KEY_ORDERED`                   |   993 → 1,010 |     805 → 805 | 443 → 464 | 76.6 → 77.1 | 15.9 → 15.9 |   8.0 → 8.0 |
| Atleon key-ordered                    |   989 → 1,057 |     758 → 727 | 380 → 378 | 55.7 → 56.1 | 11.5 → 11.5 |   5.8 → 5.8 |

## How much repeated runs differ

The table compares KPipe with Atleon in four captures with the same Atleon and JMH settings. The first three ran on
GraalVM. The second capture of 2026-12-30 is described on
[the page of that day](../2026-12-30/2026-12-30-ci-parallel.md#how-much-repeated-runs-differ).

| KPipe ÷ Atleon                            |      no work |       100 µs |         1 ms |        10 ms |        50 ms |       100 ms |
| ----------------------------------------- | -----------: | -----------: | -----------: | -----------: | -----------: | -----------: |
| `PARALLEL`, 2026-12-26                    |         1.28 | 1.02 (level) | 1.02 (level) |         1.04 | 1.01 (level) |         1.02 |
| `PARALLEL`, 2026-12-30, second capture    |         1.18 |         1.10 |         1.05 |         1.03 |         1.02 | 1.01 (level) |
| `PARALLEL`, 2026-12-30                    |         1.23 | 0.98 (level) | 0.99 (level) | 1.02 (level) | 1.01 (level) |         1.01 |
| `PARALLEL`, this capture                  |         1.33 | 1.05 (level) | 1.02 (level) |         1.05 |         1.01 | 1.01 (level) |
| `KEY_ORDERED`, 2026-12-26, before #489    |         0.89 | 1.02 (level) |         1.17 |         1.37 |         1.39 |         1.39 |
| `KEY_ORDERED`, 2026-12-30, second capture | 0.95 (level) | 1.04 (level) |         1.20 |         1.37 |         1.38 |         1.38 |
| `KEY_ORDERED`, 2026-12-30                 | 1.04 (level) | 1.04 (level) |         1.20 |         1.37 |         1.38 |         1.39 |
| `KEY_ORDERED`, this capture               | 0.95 (level) |         1.08 |         1.19 |         1.37 |         1.38 |         1.39 |

The lead of `PARALLEL` with no work and the lead of `KEY_ORDERED` from 1 ms are in every capture, so we claim them. We
do not claim the leads of `PARALLEL` from 100 µs or of `KEY_ORDERED` at 100 µs, which are not in every capture. With no
work, Atleon key-ordered was ahead of `KEY_ORDERED` in three of the four.

## Allocation (gc profiler)

`gc.alloc.rate.norm`, bytes per record, lower is better.

| Runtime                               | no work | 100 µs |  1 ms | 10 ms |  50 ms | 100 ms |
| ------------------------------------- | ------: | -----: | ----: | ----: | -----: | -----: |
| Raw `KafkaConsumer` + virtual threads |     996 |  1,416 | 1,419 | 1,418 |  1,424 |  1,442 |
| KPipe `PARALLEL`                      |   1,269 |  2,149 | 2,092 | 2,089 |  2,069 |  2,077 |
| Atleon parallel                       |   1,755 |  2,239 | 2,244 | 2,255 |  2,266 |  2,225 |
| Parallel Consumer `UNORDERED`         |   3,452 |  3,467 | 3,473 | 3,527 |  4,138 |  5,010 |
| Reactor Kafka                         |   1,326 |  1,279 | 1,178 | 1,168 |  1,173 |  1,172 |
| Kafka Share Consumer                  |   1,429 |  2,024 | 1,905 | 1,940 |  1,857 |  1,877 |
| KPipe `KEY_ORDERED`                   |   1,183 |  1,121 | 1,122 | 1,103 |  1,118 |  1,139 |
| Atleon key-ordered                    |   1,491 |  1,494 | 1,473 | 1,472 |  1,472 |  1,492 |
| Parallel Consumer `KEY`               |   3,944 |  4,258 | 4,537 | 6,687 | 16,384 | 26,171 |

Each KPipe mode allocates less than the Atleon arm with the same ordering at every delay, at 0.72 to 0.96 of it.

Time spent collecting garbage, in milliseconds per million records. It includes collections during the setup and the
teardown of each invocation, which take most of the time of the KPipe arms. The table counts whole invocations and the
graph counts 10 seconds per iteration, so their figures differ by up to a few percent.

| Runtime             | no work | 100 µs | 1 ms | 10 ms | 50 ms | 100 ms |
| ------------------- | ------: | -----: | ---: | ----: | ----: | -----: |
| KPipe `PARALLEL`    |      35 |     65 |   98 |    67 |    77 |    126 |
| Atleon parallel     |      51 |     54 |   62 |    53 |    66 |     68 |
| KPipe `KEY_ORDERED` |      30 |     53 |   74 |    54 |    66 |    172 |
| Atleon key-ordered  |      47 |     42 |   52 |    64 |   323 |    524 |

## Not in this capture

The latency benchmarks and the batch sink benchmark were not run. The latest record latency is in the
[2026-12-24 latency capture](../2026-12-24/2026-12-24-ci-latency.md).
