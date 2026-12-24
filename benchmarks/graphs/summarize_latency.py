#!/usr/bin/env python3
"""Put the results of several PerRecordLatencyHarness runs together into Markdown tables.

    python3 benchmarks/graphs/summarize_latency.py runs/*.json

Each run counts as one observation, however many records it measured, because the records of one
run share a JVM and a machine. The tables show the median of the runs and an interval that contains
the true median with at least 99% confidence. The interval assumes that the runs are independent and
nothing about how they are distributed, so a few machines that stall do not move it. Standard library only.
"""
import json
import math
import statistics
import sys

RAW = "rawVirtualThreads"
FIGURES = ["p50", "p95", "p99", "p999"]


def rank(runs):
    """The largest k for which the k-th lowest to the k-th highest of the runs is a 99% interval."""
    below = 0
    for k in range(1, runs):
        below += math.comb(runs, k - 1) / 2 ** runs
        if 1 - 2 * below < 0.99:
            return k - 1


def estimate(nanos):
    """The median of the runs and the interval around it, in milliseconds."""
    millis = sorted(value / 1e6 for value in nanos)
    k = rank(len(millis))
    return statistics.median(millis), millis[k - 1], millis[-k]


def load(paths):
    """The runs, and the results of all of them by load (rate, work, keys) and arm."""
    if not rank(len(paths)):
        sys.exit(f"needs at least 8 runs, not {len(paths)}")
    runs = [json.load(open(path)) for path in paths]
    if len({run["seed"] for run in runs}) != len(runs):
        sys.exit("two runs have the same seed")
    if len({(run["warmupSeconds"], run["measuredSeconds"]) for run in runs}) != 1:
        sys.exit("the runs did not all warm up and measure for the same time")
    if len({(run["commit"], run["jdk"], run["cpus"]) for run in runs}) != 1:
        sys.exit("the runs differ in commit, JDK or number of CPUs")
    cells = {}
    for run in runs:
        for result in run["results"]:
            key = (result["ratePerSecond"], result["workMicros"], result["keys"])
            cells.setdefault(key, {}).setdefault(result["arm"], []).append(result)
    for key, arms in cells.items():
        for arm, results in arms.items():
            if len(results) != len(runs):
                sys.exit(f"{arm} has {len(results)} results from {len(runs)} runs under {key}")
    return runs, dict(sorted(cells.items(), key=lambda cell: (cell[0][0], cell[0][1], -cell[0][2])))


def behind(results):
    """In how many runs the arm could not keep up with the load."""
    return sum(not result["keptUp"] for result in results)


def lateness(results):
    """What to say about an arm that could not keep up."""
    rates = [result["processedPerSecond"] for result in results if not result["keptUp"]]
    return f"did not keep up in {len(rates)} of {len(results)} runs, processed {statistics.median(rates):.0f} records/s"


def describe(key):
    rate, work, keys = key
    return f"{rate:,} records/s, {f'{work / 1000:g} ms of' if work else 'no'} work, {keys:,} keys"


def main(paths):
    runs, cells = load(paths)
    print(f"{len(runs)} runs, JDK {runs[0]['jdk']}, "
          f"{runs[0]['warmupSeconds']} s warm-up and {runs[0]['measuredSeconds']} s measured each. "
          "Milliseconds: the median of the runs and its 99% interval. The last column takes the "
          "raw consumer's p50 off the arm's p50 in each run first.")
    for key, arms in cells.items():
        print(f"\n### {describe(key)}\n")
        print("| Arm | p50 | p95 | p99 | p99.9 | p50 added to raw |")
        print("| --- | ---: | ---: | ---: | ---: | ---: |")
        for arm, results in sorted(arms.items()):
            if behind(results):
                print(f"| `{arm}` | {lateness(results)} | | | | |")
                continue
            figures = " | ".join("{:.2f} ({:.2f} to {:.2f})".format(*estimate([r[figure] for r in results]))
                                 for figure in FIGURES)
            added = [r["p50"] - raw["p50"] for r, raw in zip(results, arms[RAW])]
            print(f"| `{arm}` | {figures} | " + ("" if arm == RAW else "{:+.2f} ({:+.2f} to {:+.2f})".format(*estimate(added))) + " |")
    drift = [r["p50SecondHalf"] / r["p50FirstHalf"] - 1
             for arms in cells.values() for results in arms.values() for r in results if r["keptUp"]]
    print(f"\nThe median changed by {statistics.mean(drift):+.1%} on average from the first to the second half of a "
          f"measurement, and by {max(map(abs, drift)):.1%} at most.")


if __name__ == "__main__":
    main(sys.argv[1:])
