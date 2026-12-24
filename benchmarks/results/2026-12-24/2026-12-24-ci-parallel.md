# Benchmark snapshot — 2026-12-24 CI parallel-processing capture

`ParallelProcessingBenchmark` for the nine arms in the comparison graph, with five forks and JMH 1.37. This is the
capture behind the comparison graph and the README figures. Every ratio below compares arms from the same run.

![Throughput and allocation of each arm](../../graphs/parallel_processing_gc_comparison.svg)

## What changed since the 2026-10-22 capture

- KPipe is at `dd750ac5` instead of `fa7a7b9e`.
- Atleon is 0.49.0 instead of 0.47.1.
- The Reactor arm tracks out-of-order commits (#389). That setting makes two of its cells invalid, see
  [Reactor](#reactor).
- The runner image is Ubuntu 26.04 instead of 24.04.

## Environment

| Field         | Value                                                                      |
| ------------- | -------------------------------------------------------------------------- |
| Date (UTC)    | 2026-12-24 14:12 → 17:50                                                   |
| Hardware      | GitHub-hosted runner, standard public-repository size (4 vCPU)             |
| OS            | Ubuntu 26.04                                                               |
| JDK           | 25.0.4, GraalVM                                                            |
| Kafka broker  | 4.3.0 in a Testcontainers container (`apache/kafka:4.3.0`)                 |
| kafka-clients | 4.3.0, forced for every arm in `benchmarks/build.gradle.kts`               |
| KPipe         | `main` at `dd750ac5`                                                       |
| Atleon        | 0.49.0, `AcknowledgementQueueMode.COMPACT_EAGER`                           |
| Confluent PC  | 0.5.3.3                                                                    |
| Reactor Kafka | 1.3.25                                                                     |
| Workflow run  | [51601882302](https://github.com/eschizoid/kpipe/actions/runs/51601882302) |

JMH ran with 5 forks, 3 warmup iterations, 5 measurement iterations, and the `gc` profiler.

## Throughput — unordered arms

Records per second, higher is better, with the JMH 99.9% error.

| Runtime                                 |      workMicros=0 |   workMicros=100 |  workMicros=1000 |
| --------------------------------------- | ----------------: | ---------------: | ---------------: |
| Raw `KafkaConsumer` + virtual threads   | 991,854 ± 119,730 | 688,458 ± 47,168 | 660,614 ± 45,653 |
| KPipe `PARALLEL`                        |  743,301 ± 59,350 | 501,639 ± 35,441 | 482,806 ± 30,144 |
| Atleon parallel                         |  725,779 ± 22,169 | 593,449 ± 22,078 | 570,983 ± 21,209 |
| Confluent Parallel Consumer `UNORDERED` |   123,452 ± 3,066 |  112,629 ± 2,622 |   71,123 ± 1,057 |
| Reactor Kafka                           |           invalid |          invalid |     85,337 ± 760 |
| Kafka Share Consumer                    |        4,744 ± 44 |       4,735 ± 25 |       4,700 ± 32 |

## Throughput — per-key ordered arms

| Runtime                           |     workMicros=0 |   workMicros=100 |  workMicros=1000 |
| --------------------------------- | ---------------: | ---------------: | ---------------: |
| KPipe `KEY_ORDERED`               | 718,811 ± 46,788 | 514,034 ± 41,058 | 303,807 ± 12,015 |
| Atleon key-ordered                | 848,071 ± 31,089 | 573,363 ± 21,206 |  354,407 ± 6,956 |
| Confluent Parallel Consumer `KEY` |  108,523 ± 2,777 |  102,268 ± 2,471 |     65,413 ± 987 |

## Ratios within this run

"Apart" means the two arms' error bands do not overlap.

| Ratio                                    | workMicros=0 | workMicros=100 | workMicros=1000 |
| ---------------------------------------- | -----------: | -------------: | --------------: |
| KPipe `PARALLEL` ÷ Atleon parallel       |         1.02 |           0.85 |            0.85 |
| Error bands                              |      overlap |          apart |           apart |
| KPipe `KEY_ORDERED` ÷ Atleon key-ordered |         0.85 |           0.90 |            0.86 |
| Error bands                              |        apart |        overlap |           apart |
| KPipe `PARALLEL` ÷ raw loop              |         0.75 |           0.73 |            0.73 |
| Error bands                              |        apart |          apart |           apart |
| KPipe `PARALLEL` ÷ Confluent `UNORDERED` |         6.02 |           4.45 |            6.79 |
| KPipe `KEY_ORDERED` ÷ Confluent `KEY`    |         6.62 |           5.03 |            4.64 |

Atleon leads KPipe in four of the six pairs, by 17 to 18%. The error bands overlap in the other two, which are
`PARALLEL` with no work and `KEY_ORDERED` at 100 µs.

In the 2026-10-22 capture, Atleon led only in `KEY_ORDERED` with no work. The two captures cannot say how much of the
change comes from KPipe, from the newer Atleon or from the runner. Confluent Parallel Consumer, whose version did not
change, ran 2 to 23% faster in five of its six cells here, and the error bands overlap in the sixth.

The benchmark also counts the time Atleon takes to create its `KafkaConsumer`, while KPipe and the raw loop create
theirs before the clock starts. That works against Atleon.

## Allocation (gc profiler)

`gc.alloc.rate.norm`, bytes per record, lower is better.

| Runtime                                 | workMicros=0 | workMicros=100 | workMicros=1000 |
| --------------------------------------- | -----------: | -------------: | --------------: |
| Raw `KafkaConsumer` + virtual threads   |        1,001 |          1,422 |           1,435 |
| KPipe `PARALLEL`                        |        1,291 |          2,096 |           2,072 |
| Atleon parallel                         |        1,686 |          2,265 |           2,305 |
| Confluent Parallel Consumer `UNORDERED` |        3,457 |          3,322 |           3,325 |
| Reactor Kafka                           |      invalid |        invalid |           1,021 |
| Kafka Share Consumer                    |        1,722 |          1,911 |           1,964 |
| KPipe `KEY_ORDERED`                     |        1,185 |          1,129 |           1,118 |
| Atleon key-ordered                      |        1,379 |          1,423 |           1,417 |
| Confluent Parallel Consumer `KEY`       |        3,751 |          3,648 |           3,561 |

Each KPipe mode allocates less than the Atleon arm with the same ordering at every delay, at 0.77 to 0.93 of it. KPipe
allocates 11 to 17% more per record than in the 2026-10-22 capture, while the raw loop and both Atleon arms moved by 2%
or less.

## Reactor

The Reactor cells at 0 and 100 µs do not measure Reactor. The arm sets `maxDeferredCommits` to 10,000, and Reactor Kafka
counts every record acknowledged since the last commit toward that limit. It stops polling at the limit until its next
commit, which comes every 5 seconds. Each invocation has 25,000 records, so the arm mostly waits, and it reports 2,710
records per second with no work. The same limit applies at 1 ms, but there the arm matches its 2026-10-22 figure, which
ran without the limit, so that cell stands. We did not check why the limit does not slow it. The JSON keeps all three
cells.

## Raw output

[`2026-12-24-ci-parallel.json`](2026-12-24-ci-parallel.json) is the full JMH output, including the `gc` profiler
metrics.
