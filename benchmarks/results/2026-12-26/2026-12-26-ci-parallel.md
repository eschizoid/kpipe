# Benchmark snapshot — 2026-12-26 CI parallel-processing capture

`ParallelProcessingBenchmark` for the nine arms in the comparison graph, with five forks, 15 warmup iterations and JMH
1.37. This is the capture behind the comparison graph and the README figures. Each time per record is a run of its own
on its own machine, so every ratio below compares arms from one run. Do not compare the columns with each other.

![Throughput and allocation of each arm](../../graphs/parallel_processing_gc_comparison.svg)

## What changed since the 2026-12-24 capture

- JMH runs 15 warmup iterations instead of 3. See [How warm each arm is](#how-warm-each-arm-is).
- JMH no longer runs a full garbage collection before each iteration (#485).
- All arms log at `WARN` instead of `INFO` (#488).
- KPipe is at `0a9e1ff8` instead of `dd750ac5`. It marks finished offsets without a lock (#476), resumes fetching at
  9,500 records in flight instead of 7,000 (#478), and shares the in-flight limit between partitions in `KEY_ORDERED`
  mode (#487).
- The Reactor arm no longer waits for its 5 second commit, so all its cells are valid.
- The Atleon and Reactor arms build their Kafka consumer before the clock starts, as the other arms do.
- 10 ms, 50 ms and 100 ms of work per record are part of the capture.

So this capture cannot be compared with earlier ones arm by arm.

## Environment

| Field         | Value                                                                                                                          |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Date (UTC)    | 2026-12-26 14:05 → 21:03                                                                                                       |
| Hardware      | GitHub-hosted runners, standard public-repository size (4 vCPU)                                                                |
| OS            | Ubuntu 26.04                                                                                                                   |
| JDK           | 25.0.4, GraalVM                                                                                                                |
| Kafka broker  | 4.3.0 in a Testcontainers container (`apache/kafka:4.3.0`)                                                                     |
| kafka-clients | 4.3.0, forced for every arm in `benchmarks/build.gradle.kts`                                                                   |
| KPipe         | the library at `0a9e1ff8` and the benchmark settings of #488, at `f51019e0` up to 10 ms and at `56edd89c` for 50 ms and 100 ms |
| Atleon        | 0.49.0, `AcknowledgementQueueMode.COMPACT_EAGER`                                                                               |
| Confluent PC  | 0.5.3.3                                                                                                                        |
| Reactor Kafka | 1.3.25                                                                                                                         |

JMH ran with 5 forks, 15 warmup iterations, 5 measurement iterations, and the `gc` profiler. The work per record is a
wait, like a call to a database, and does not use the CPU.

| Work per record | Workflow run                                                               | Raw output                                                               |
| --------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| none            | [51958559452](https://github.com/eschizoid/kpipe/actions/runs/51958559452) | [`2026-12-26-ci-parallel-0us.json`](2026-12-26-ci-parallel-0us.json)     |
| 100 µs          | [51958562857](https://github.com/eschizoid/kpipe/actions/runs/51958562857) | [`2026-12-26-ci-parallel-100us.json`](2026-12-26-ci-parallel-100us.json) |
| 1 ms            | [51958565903](https://github.com/eschizoid/kpipe/actions/runs/51958565903) | [`2026-12-26-ci-parallel-1ms.json`](2026-12-26-ci-parallel-1ms.json)     |
| 10 ms           | [51958568828](https://github.com/eschizoid/kpipe/actions/runs/51958568828) | [`2026-12-26-ci-parallel-10ms.json`](2026-12-26-ci-parallel-10ms.json)   |
| 50 ms           | [51977410987](https://github.com/eschizoid/kpipe/actions/runs/51977410987) | [`2026-12-26-ci-parallel-50ms.json`](2026-12-26-ci-parallel-50ms.json)   |
| 100 ms          | [51977414902](https://github.com/eschizoid/kpipe/actions/runs/51977414902) | [`2026-12-26-ci-parallel-100ms.json`](2026-12-26-ci-parallel-100ms.json) |

## Throughput — unordered arms

Records per second, higher is better, with the JMH 99.9% error.

| Runtime                                 |            no work |           100 µs |             1 ms |            10 ms |           50 ms |          100 ms |
| --------------------------------------- | -----------------: | ---------------: | ---------------: | ---------------: | --------------: | --------------: |
| Raw `KafkaConsumer` + virtual threads   | 1,170,267 ± 59,302 | 932,416 ± 50,342 | 892,673 ± 35,087 | 822,337 ± 42,786 | 341,693 ± 8,670 | 205,318 ± 2,072 |
| KPipe `PARALLEL`                        |   915,511 ± 26,917 | 737,718 ± 31,491 | 705,115 ± 28,004 | 518,558 ± 11,397 | 146,298 ± 1,362 |    78,109 ± 413 |
| Atleon parallel                         |    712,800 ± 6,797 | 722,825 ± 11,890 | 691,056 ± 11,921 |  498,052 ± 6,578 |   144,262 ± 720 |    76,953 ± 384 |
| Confluent Parallel Consumer `UNORDERED` |    124,104 ± 1,692 |  112,920 ± 2,260 |     70,549 ± 596 |       9,782 ± 22 |       1,987 ± 1 |         997 ± 0 |
| Reactor Kafka                           |    774,549 ± 9,381 |  371,267 ± 4,439 |     87,320 ± 311 |        9,838 ± 7 |       1,991 ± 1 |         998 ± 0 |
| Kafka Share Consumer                    |         4,787 ± 12 |       4,764 ± 17 |       4,735 ± 12 |       4,512 ± 30 |      3,495 ± 63 |      2,900 ± 94 |

## Throughput — per-key ordered arms

| Runtime                           |          no work |           100 µs |             1 ms |        10 ms |       50 ms |     100 ms |
| --------------------------------- | ---------------: | ---------------: | ---------------: | -----------: | ----------: | ---------: |
| KPipe `KEY_ORDERED`               | 807,450 ± 29,339 | 705,312 ± 33,343 | 448,994 ± 10,627 | 76,335 ± 244 | 15,892 ± 47 | 8,002 ± 11 |
| Atleon key-ordered                | 906,172 ± 20,883 | 691,682 ± 17,836 |  384,197 ± 4,412 | 55,865 ± 118 | 11,468 ± 11 |  5,773 ± 5 |
| Confluent Parallel Consumer `KEY` |  106,313 ± 1,066 |  103,016 ± 2,116 |     63,604 ± 845 |   9,754 ± 20 |   1,986 ± 2 |    996 ± 2 |

## Ratios

"Level" means that the error bands of the two arms overlap. In every other cell they are apart.

| Ratio                                                      | no work |       100 µs |         1 ms | 10 ms |        50 ms | 100 ms |
| ---------------------------------------------------------- | ------: | -----------: | -----------: | ----: | -----------: | -----: |
| KPipe `PARALLEL` ÷ Atleon parallel                         |    1.28 | 1.02 (level) | 1.02 (level) |  1.04 | 1.01 (level) |   1.02 |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered                   |    0.89 | 1.02 (level) |         1.17 |  1.37 |         1.39 |   1.39 |
| KPipe `PARALLEL` ÷ Reactor Kafka                           |    1.18 |         1.99 |         8.08 | 52.71 |        73.50 |  78.25 |
| KPipe `PARALLEL` ÷ Confluent Parallel Consumer `UNORDERED` |    7.38 |         6.53 |         9.99 | 53.01 |        73.62 |  78.32 |
| KPipe `KEY_ORDERED` ÷ Confluent Parallel Consumer `KEY`    |    7.60 |         6.85 |         7.06 |  7.83 |         8.00 |   8.03 |
| KPipe `PARALLEL` ÷ Raw `KafkaConsumer` + virtual threads   |    0.78 |         0.79 |         0.79 |  0.63 |         0.43 |   0.38 |

KPipe `PARALLEL` against Atleon parallel: KPipe is 28% faster with no work. The two are level at 100 µs, 1 ms and 50 ms.
KPipe is 4% faster at 10 ms and 1.5% faster at 100 ms, with the error bands only just apart. With long waits both
libraries reach their limit of 10,000 records in flight, and the limit decides the speed.

KPipe `KEY_ORDERED` against Atleon key-ordered: Atleon is 12% faster with no work. The two are level at 100 µs. KPipe is
17% faster at 1 ms, 37% faster at 10 ms, and 39% faster at 50 ms and 100 ms. We attribute that lead to #487, which keeps
the keys of all partitions busy when the in-flight limit is reached. With 1,000 keys and one record at a time per key,
no library can process more than 20,000 records per second at 50 ms and 10,000 at 100 ms. KPipe reaches 79 to 80% of
that, and Atleon 57 to 58%.

The Confluent and Reactor arms process at most 100 records at a time, and the KPipe and Atleon arms at most 10,000. A
limit of 100 allows at most 100,000 records per second at 1 ms, 10,000 at 10 ms, 2,000 at 50 ms and 1,000 at 100 ms. The
setting therefore decides most of the gap at 1 ms and nearly all of it from 10 ms. With no work and at 100 µs the limit
allows far more than those arms reach. A user of those libraries can raise the limit, which costs a thread per record in
the Confluent arms.

The raw loop does not hold the at-least-once guarantee. It has no backpressure and no offset tracking. It holds all
25,000 records at once, so its lead grows with the wait.

## How warm each arm is

An invocation is one run of 25,000 records with a new consumer. For KPipe and the raw loop, about half a second of each
invocation is not measured, but it uses up the iteration. Closing the consumer is the step that the benchmark waits for
in these arms and not in Atleon and Reactor. The table shows the invocations in one iteration of 10 seconds, so even
after 15 warmup iterations KPipe has usually run far fewer times than Atleon.

| Runtime                                 | no work | 100 µs | 1 ms | 10 ms | 50 ms | 100 ms |
| --------------------------------------- | ------: | -----: | ---: | ----: | ----: | -----: |
| Raw `KafkaConsumer` + virtual threads   |      19 |     19 |   19 |    20 |    19 |     20 |
| KPipe `PARALLEL`                        |      19 |     19 |   19 |    19 |    16 |     14 |
| KPipe `KEY_ORDERED`                     |      19 |     19 |   19 |    15 |     6 |      3 |
| Atleon parallel                         |     273 |    277 |  265 |   193 |    57 |     31 |
| Atleon key-ordered                      |     344 |    265 |  150 |    23 |     5 |      3 |
| Confluent Parallel Consumer `UNORDERED` |      19 |     18 |   18 |     4 |     1 |      1 |
| Reactor Kafka                           |     296 |    145 |   35 |     4 |     1 |      1 |

These counts come from the bytes allocated per second and per record. JMH lets the last invocation of an iteration
finish, so the counts are rounded up to whole invocations. The consumers of Atleon and Reactor close in the background
while the next invocations are measured, which works against those two arms. We did not measure how much.

The next table shows thousands of records per second in the first and the last measured iteration, as the mean of the
five forks. Up to 10 ms, KPipe `PARALLEL` still gains 3 to 8% during the measurement, `KEY_ORDERED` up to 9%, and Atleon
parallel 2 to 3%. At 50 ms and 100 ms no arm changes by more than 4%.

| Runtime                               |       no work |    100 µs |      1 ms |       10 ms |       50 ms |      100 ms |
| ------------------------------------- | ------------: | --------: | --------: | ----------: | ----------: | ----------: |
| Raw `KafkaConsumer` + virtual threads | 1,182 → 1,043 | 919 → 865 | 865 → 894 |   833 → 751 |   342 → 330 |   206 → 203 |
| KPipe `PARALLEL`                      |     888 → 960 | 728 → 759 | 694 → 749 |   517 → 534 |   144 → 147 | 77.8 → 78.7 |
| Atleon parallel                       |     706 → 717 | 710 → 731 | 688 → 700 |   486 → 500 |   145 → 144 | 77.0 → 77.0 |
| KPipe `KEY_ORDERED`                   |     801 → 812 | 674 → 736 | 440 → 463 | 76.2 → 76.4 | 15.9 → 15.9 |   8.0 → 8.0 |
| Atleon key-ordered                    |     913 → 921 | 685 → 697 | 386 → 379 | 55.6 → 56.0 | 11.5 → 11.5 |   5.8 → 5.8 |

## How much a repeated run differs

Run [51900493638](https://github.com/eschizoid/kpipe/actions/runs/51900493638) on the same day measured the KPipe,
Atleon and raw arms with 15 warmup iterations, before #487 and with the arms logging at `INFO`. All three delays ran on
one machine.

| Ratio                                                  |      no work |       100 µs |         1 ms |
| ------------------------------------------------------ | -----------: | -----------: | -----------: |
| KPipe `PARALLEL` ÷ Atleon parallel, that run           |         1.23 |         1.13 |         1.11 |
| KPipe `PARALLEL` ÷ Atleon parallel, this capture       |         1.28 | 1.02 (level) | 1.02 (level) |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered, that run     | 0.96 (level) |         1.09 | 0.99 (level) |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered, this capture |         0.89 | 1.02 (level) |         1.17 |

The lead of `PARALLEL` at 100 µs and 1 ms did not repeat, and neither did the lead of `KEY_ORDERED` at 100 µs, so we do
not claim them. The lead of Atleon key-ordered with no work is new in this capture. The data does not separate the log
level from the machine.

## Allocation (gc profiler)

`gc.alloc.rate.norm`, bytes per record, lower is better.

| Runtime                                 | no work | 100 µs |  1 ms | 10 ms | 50 ms | 100 ms |
| --------------------------------------- | ------: | -----: | ----: | ----: | ----: | -----: |
| Raw `KafkaConsumer` + virtual threads   |     994 |  1,400 | 1,436 | 1,415 | 1,415 |  1,425 |
| KPipe `PARALLEL`                        |   1,249 |  2,067 | 2,047 | 2,050 | 2,043 |  2,036 |
| Atleon parallel                         |   1,667 |  2,259 | 2,321 | 2,263 | 2,283 |  2,301 |
| Confluent Parallel Consumer `UNORDERED` |   3,311 |  3,350 | 3,256 | 3,335 | 3,701 |  4,240 |
| Reactor Kafka                           |     960 |  1,010 | 1,008 | 1,022 | 1,061 |  1,096 |
| Kafka Share Consumer                    |   1,438 |  1,903 | 1,896 | 1,904 | 1,864 |  1,879 |
| KPipe `KEY_ORDERED`                     |   1,192 |  1,104 | 1,094 | 1,092 | 1,093 |  1,098 |
| Atleon key-ordered                      |   1,434 |  1,411 | 1,401 | 1,412 | 1,425 |  1,435 |
| Confluent Parallel Consumer `KEY`       |   3,641 |  3,607 | 3,651 | 3,800 | 4,450 |  4,998 |

Each KPipe mode allocates less than the Atleon arm with the same ordering at every delay, at 0.75 to 0.91 of it.

Time spent collecting garbage, in milliseconds per million records. It includes collections during the setup and the
teardown of each invocation, which take most of the time of the KPipe arms. The table counts whole invocations and the
graph counts 10 seconds per iteration, so their figures differ by up to a few percent.

| Runtime             | no work | 100 µs | 1 ms | 10 ms | 50 ms | 100 ms |
| ------------------- | ------: | -----: | ---: | ----: | ----: | -----: |
| KPipe `PARALLEL`    |      36 |     55 |   61 |    92 |    82 |    132 |
| Atleon parallel     |      52 |     61 |   63 |    54 |    57 |     77 |
| KPipe `KEY_ORDERED` |      35 |     62 |   67 |    42 |   104 |    301 |
| Atleon key-ordered  |      48 |     49 |   48 |    53 |   291 |    417 |

## Not in this capture

The latency benchmarks and the batch sink benchmark were not run. The latest record latency is in the
[2026-12-24 latency capture](../2026-12-24/2026-12-24-ci-latency.md).
