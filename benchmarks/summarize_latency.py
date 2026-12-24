#!/usr/bin/env python3
"""Put the results of several PerRecordLatencyHarness runs together into Markdown tables.

    python3 benchmarks/summarize_latency.py runs/*.json

Each run counts as one observation, however many records it measured, because the records of one
run share a JVM and a machine. The error is the half-width of the 99.9% confidence interval of
the mean over the runs, the same as JMH reports. Standard library only.
"""
import json
import math
import statistics
import sys

# Two-sided 99.9% quantiles of Student's t distribution, by degrees of freedom.
T_999 = {2: 31.599, 3: 12.924, 4: 8.610, 5: 6.869, 6: 5.959, 7: 5.408, 8: 5.041, 9: 4.781, 10: 4.587,
         11: 4.437, 12: 4.318, 13: 4.221, 14: 4.140, 15: 4.073, 16: 4.015, 17: 3.965, 18: 3.922, 19: 3.883}
FIGURES = ["p50", "p95", "p99", "p999"]


def cell(values):
    millis = [value / 1e6 for value in values]
    error = T_999[len(millis) - 1] * statistics.stdev(millis) / math.sqrt(len(millis))
    return f"{statistics.mean(millis):.2f} ± {error:.2f}"


def main(paths):
    if len(paths) - 1 not in T_999:
        sys.exit(f"needs 3 to 20 runs, not {len(paths)}")
    runs = [json.load(open(path)) for path in paths]
    if len({run["seed"] for run in runs}) != len(runs):
        sys.exit("two runs have the same seed")
    if len({(run["warmupSeconds"], run["measuredSeconds"]) for run in runs}) != 1:
        sys.exit("the runs did not all warm up and measure for the same time")
    cells = {}
    for run in runs:
        for result in run["results"]:
            load = (result["workMicros"], -result["keys"], result["ratePerSecond"])
            cells.setdefault(load, {}).setdefault(result["arm"], []).append(result)

    print(f"{len(runs)} runs, JDK {', '.join(sorted({run['jdk'] for run in runs}))}, "
          f"{runs[0]['warmupSeconds']} s warm-up and {runs[0]['measuredSeconds']} s measured each. "
          "Milliseconds, mean ± 99.9% error over the runs.")
    for (work, keys, rate), arms in sorted(cells.items()):
        print(f"\n### {rate} records/s, {work / 1000:g} ms of work, {-keys} keys\n")
        print("| Arm | p50 | p95 | p99 | p99.9 | Drift of p50 |")
        print("| --- | ---: | ---: | ---: | ---: | ---: |")
        for arm, results in sorted(arms.items()):
            if len(results) != len(runs):
                sys.exit(f"{arm} has {len(results)} results from {len(runs)} runs")
            behind = sum(not result["keptUp"] for result in results)
            if behind:
                print(f"| `{arm}` | did not keep up in {behind} of {len(runs)} runs | | | | |")
                continue
            drift = statistics.mean(r["p50SecondHalf"] / r["p50FirstHalf"] - 1 for r in results)
            figures = " | ".join(cell([result[figure] for result in results]) for figure in FIGURES)
            print(f"| `{arm}` | {figures} | {drift:+.1%} |")


if __name__ == "__main__":
    main(sys.argv[1:])
