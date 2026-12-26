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
- 10 ms of work per record is part of the capture.

So this capture cannot be compared with earlier ones arm by arm.

## Environment

| Field         | Value                                                                       |
| ------------- | --------------------------------------------------------------------------- |
| Date (UTC)    | 2026-12-26 14:05 → 17:01                                                    |
| Hardware      | GitHub-hosted runners, standard public-repository size (4 vCPU)             |
| OS            | Ubuntu 26.04                                                                |
| JDK           | 25.0.4, GraalVM                                                             |
| Kafka broker  | 4.3.0 in a Testcontainers container (`apache/kafka:4.3.0`)                  |
| kafka-clients | 4.3.0, forced for every arm in `benchmarks/build.gradle.kts`                |
| KPipe         | the library at `0a9e1ff8` and the benchmark settings of #488, at `f51019e0` |
| Atleon        | 0.49.0, `AcknowledgementQueueMode.COMPACT_EAGER`                            |
| Confluent PC  | 0.5.3.3                                                                     |
| Reactor Kafka | 1.3.25                                                                      |

JMH ran with 5 forks, 15 warmup iterations, 5 measurement iterations, and the `gc` profiler. The work per record is a
wait, like a call to a database, and does not use the CPU.

| Work per record | Workflow run                                                               | Raw output                                                               |
| --------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| none            | [51958559452](https://github.com/eschizoid/kpipe/actions/runs/51958559452) | [`2026-12-26-ci-parallel-0us.json`](2026-12-26-ci-parallel-0us.json)     |
| 100 µs          | [51958562857](https://github.com/eschizoid/kpipe/actions/runs/51958562857) | [`2026-12-26-ci-parallel-100us.json`](2026-12-26-ci-parallel-100us.json) |
| 1 ms            | [51958565903](https://github.com/eschizoid/kpipe/actions/runs/51958565903) | [`2026-12-26-ci-parallel-1ms.json`](2026-12-26-ci-parallel-1ms.json)     |
| 10 ms           | [51958568828](https://github.com/eschizoid/kpipe/actions/runs/51958568828) | [`2026-12-26-ci-parallel-10ms.json`](2026-12-26-ci-parallel-10ms.json)   |

## Throughput — unordered arms

Records per second, higher is better, with the JMH 99.9% error.

| Runtime                                 |            no work |           100 µs |             1 ms |            10 ms |
| --------------------------------------- | -----------------: | ---------------: | ---------------: | ---------------: |
| Raw `KafkaConsumer` + virtual threads   | 1,170,267 ± 59,302 | 932,416 ± 50,342 | 892,673 ± 35,087 | 822,337 ± 42,786 |
| KPipe `PARALLEL`                        |   915,511 ± 26,917 | 737,718 ± 31,491 | 705,115 ± 28,004 | 518,558 ± 11,397 |
| Atleon parallel                         |    712,800 ± 6,797 | 722,825 ± 11,890 | 691,056 ± 11,921 |  498,052 ± 6,578 |
| Confluent Parallel Consumer `UNORDERED` |    124,104 ± 1,692 |  112,920 ± 2,260 |     70,549 ± 596 |       9,782 ± 22 |
| Reactor Kafka                           |    774,549 ± 9,381 |  371,267 ± 4,439 |     87,320 ± 311 |        9,838 ± 7 |
| Kafka Share Consumer                    |         4,787 ± 12 |       4,764 ± 17 |       4,735 ± 12 |       4,512 ± 30 |

## Throughput — per-key ordered arms

| Runtime                           |          no work |           100 µs |             1 ms |        10 ms |
| --------------------------------- | ---------------: | ---------------: | ---------------: | -----------: |
| KPipe `KEY_ORDERED`               | 807,450 ± 29,339 | 705,312 ± 33,343 | 448,994 ± 10,627 | 76,335 ± 244 |
| Atleon key-ordered                | 906,172 ± 20,883 | 691,682 ± 17,836 |  384,197 ± 4,412 | 55,865 ± 118 |
| Confluent Parallel Consumer `KEY` |  106,313 ± 1,066 |  103,016 ± 2,116 |     63,604 ± 845 |   9,754 ± 20 |

## Ratios

"Level" means that the error bands of the two arms overlap. In every other cell they are apart.

| Ratio                                                      | no work |       100 µs |         1 ms | 10 ms |
| ---------------------------------------------------------- | ------: | -----------: | -----------: | ----: |
| KPipe `PARALLEL` ÷ Atleon parallel                         |    1.28 | 1.02 (level) | 1.02 (level) |  1.04 |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered                   |    0.89 | 1.02 (level) |         1.17 |  1.37 |
| KPipe `PARALLEL` ÷ Reactor Kafka                           |    1.18 |         1.99 |         8.08 | 52.71 |
| KPipe `PARALLEL` ÷ Confluent Parallel Consumer `UNORDERED` |    7.38 |         6.53 |         9.99 | 53.01 |
| KPipe `KEY_ORDERED` ÷ Confluent Parallel Consumer `KEY`    |    7.60 |         6.85 |         7.06 |  7.83 |
| KPipe `PARALLEL` ÷ Raw `KafkaConsumer` + virtual threads   |    0.78 |         0.79 |         0.79 |  0.63 |

KPipe `PARALLEL` against Atleon parallel: KPipe is 28% faster with no work and 4% faster at 10 ms. The two are level at
100 µs and 1 ms.

KPipe `KEY_ORDERED` against Atleon key-ordered: Atleon is 12% faster with no work. The two are level at 100 µs. KPipe is
17% faster at 1 ms and 37% faster at 10 ms, because it now keeps the keys of all partitions busy when the in-flight
limit is reached.

The Confluent and Reactor arms process at most 100 records at a time, and the KPipe and Atleon arms at most 10,000. A
limit of 100 allows at most 100,000 records per second at 1 ms and 10,000 at 10 ms, so the setting decides most of those
two gaps. With no work and at 100 µs the limit allows far more than those arms reach. The Confluent `KEY` arm at 10 ms
has the same limit.

The raw loop does not hold the at-least-once guarantee. It has no backpressure and no offset tracking.

## How warm each arm is

An invocation is one run of 25,000 records with a new consumer. For KPipe and the raw loop, about half a second of each
invocation is not measured, but it uses up the iteration. Closing the consumer is the step that the benchmark waits for
in these arms and not in Atleon and Reactor. The table shows the invocations in one iteration of 10 seconds, so even
after 15 warmup iterations KPipe has usually run far fewer times than Atleon.

| Runtime                                 | no work | 100 µs | 1 ms | 10 ms |
| --------------------------------------- | ------: | -----: | ---: | ----: |
| Raw `KafkaConsumer` + virtual threads   |      19 |     19 |   19 |    19 |
| KPipe `PARALLEL`                        |      19 |     19 |   19 |    18 |
| KPipe `KEY_ORDERED`                     |      19 |     19 |   18 |    14 |
| Atleon parallel                         |     273 |    276 |  264 |   193 |
| Atleon key-ordered                      |     343 |    264 |  149 |    22 |
| Confluent Parallel Consumer `UNORDERED` |      18 |     18 |   17 |     3 |
| Reactor Kafka                           |     296 |    145 |   35 |     4 |

These counts come from the bytes allocated per second and per record. The consumers of Atleon and Reactor close in the
background while the next invocations are measured, which works against those two arms. We did not measure how much.

The next table shows thousands of records per second in the first and the last measured iteration, as the mean of the
five forks. KPipe `PARALLEL` still gains 3 to 8% during the measurement, and Atleon parallel 2 to 3%.

| Runtime                               |       no work |    100 µs |      1 ms |       10 ms |
| ------------------------------------- | ------------: | --------: | --------: | ----------: |
| Raw `KafkaConsumer` + virtual threads | 1,182 → 1,043 | 919 → 865 | 865 → 894 |   833 → 751 |
| KPipe `PARALLEL`                      |     888 → 960 | 728 → 759 | 694 → 749 |   517 → 534 |
| Atleon parallel                       |     706 → 717 | 710 → 731 | 688 → 700 |   486 → 500 |
| KPipe `KEY_ORDERED`                   |     801 → 812 | 674 → 736 | 440 → 463 | 76.2 → 76.4 |
| Atleon key-ordered                    |     913 → 921 | 685 → 697 | 386 → 379 | 55.6 → 56.0 |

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

The lead of `PARALLEL` at 100 µs and 1 ms did not repeat, so we do not claim it. The data does not separate the log
level from the machine.

## Allocation (gc profiler)

`gc.alloc.rate.norm`, bytes per record, lower is better.

| Runtime                                 | no work | 100 µs |  1 ms | 10 ms |
| --------------------------------------- | ------: | -----: | ----: | ----: |
| Raw `KafkaConsumer` + virtual threads   |     994 |  1,400 | 1,436 | 1,415 |
| KPipe `PARALLEL`                        |   1,249 |  2,067 | 2,047 | 2,050 |
| Atleon parallel                         |   1,667 |  2,259 | 2,321 | 2,263 |
| Confluent Parallel Consumer `UNORDERED` |   3,311 |  3,350 | 3,256 | 3,335 |
| Reactor Kafka                           |     960 |  1,010 | 1,008 | 1,022 |
| Kafka Share Consumer                    |   1,438 |  1,903 | 1,896 | 1,904 |
| KPipe `KEY_ORDERED`                     |   1,192 |  1,104 | 1,094 | 1,092 |
| Atleon key-ordered                      |   1,434 |  1,411 | 1,401 | 1,412 |
| Confluent Parallel Consumer `KEY`       |   3,641 |  3,607 | 3,651 | 3,800 |

Each KPipe mode allocates less than the Atleon arm with the same ordering at every delay, at 0.75 to 0.91 of it.

Time spent collecting garbage, in milliseconds per million records. It includes collections during the setup and the
teardown of each invocation, which take most of the time of the KPipe arms.

| Runtime             | no work | 100 µs | 1 ms | 10 ms |
| ------------------- | ------: | -----: | ---: | ----: |
| KPipe `PARALLEL`    |      37 |     56 |   62 |    96 |
| Atleon parallel     |      52 |     61 |   63 |    54 |
| KPipe `KEY_ORDERED` |      35 |     63 |   69 |    44 |
| Atleon key-ordered  |      48 |     49 |   49 |    55 |

## Not in this capture

The latency benchmarks and the batch sink benchmark were not run. The latest record latency is in the
[2026-12-24 latency capture](../2026-12-24/2026-12-24-ci-latency.md).
