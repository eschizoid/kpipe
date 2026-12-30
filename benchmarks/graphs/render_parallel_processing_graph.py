#!/usr/bin/env python3
"""Render the competitive ParallelProcessingBenchmark graph from gc-profiled JMH results JSON.

    python3 benchmarks/graphs/render_parallel_processing_graph.py \
      benchmarks/results/2026-10-12/2026-10-12-full-suite.json \
      --host "Apple M3 Max" --capture "2026-10-12 (Atleon rerun 2026-10-13)"

Pass one file per workMicros value when each value is a run of its own. The runs must use the same JMH settings and JDK.
The arms of one value must come from one file, because they are compared with each other.

Standard library only. JDK, forks and iterations come from the JSON; the host and capture label
do not, because JMH does not record them.
"""
import argparse
import json
import math
import os
from xml.sax.saxutils import escape


def cell(text):
    arm, separator, work = text.partition(":")
    if not (arm and separator and work.isdigit()):
        raise argparse.ArgumentTypeError(f"expected ARM:WORK_MICROS, got {text!r}")
    return arm, int(work)


ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
ap.add_argument("results", nargs="+", help="JMH results JSON of each run, all of which included -prof gc")
ap.add_argument("--summary", help="the page with the full table; default with one results file: its name with the ending .md")
ap.add_argument("-o", "--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                    "parallel_processing_gc_comparison.svg"))
ap.add_argument("--host", required=True, help='e.g. "Apple M3 Max"')
ap.add_argument("--capture", required=True, help='capture date label, e.g. "2026-10-12"')
ap.add_argument("--kafka", default="4.3.0", help="broker version used by Testcontainers")
ap.add_argument("--exclude", type=cell, action="append", default=[], metavar="ARM:WORK_MICROS",
                help='a cell whose figure is not valid, shown as n/a, e.g. "reactor:0"; repeatable')
args = ap.parse_args()
EXCLUDED = set(args.exclude)
OUT = args.out
if len(args.results) > 1 and not args.summary:
    ap.error("--summary is needed with more than one results file")
SUMMARY = args.summary or os.path.splitext(args.results[0])[0] + ".md"
# The summary markdown sits next to the results JSON; the note names it relative to the repository root.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
data = []
file_of = {}  # workMicros -> the results file with its cells
for path in args.results:
    for e in json.load(open(path)):
        if "ParallelProcessingBenchmark." not in e["benchmark"] or e["mode"] != "thrpt":
            continue
        w = int(e["params"]["workMicros"])
        if file_of.setdefault(w, path) != path:
            ap.error(f"workMicros={w} is in both {file_of[w]} and {path}")
        data.append(e)
settings = {(e["jdkVersion"], e["forks"], e["warmupIterations"], e["measurementIterations"], e["measurementTime"])
            for e in data}
if len(settings) != 1:
    ap.error(f"the results need one JDK and one set of JMH settings, found (jdk, forks, warmup, iterations, time): {settings}")

# Captures up to 2026-12-26 measured Confluent's Parallel Consumer and name its arms after it. Later ones measure the
# maintained fork.
CONFLUENT = {"confluent": "parallelConsumer", "confluentKey": "parallelConsumerKey"}


def arm_of(e):
    return e["benchmark"].rsplit(".", 1)[1]


if {arm_of(e) for e in data} & CONFLUENT.keys() and {arm_of(e) for e in data} & set(CONFLUENT.values()):
    ap.error("the results mix Confluent's Parallel Consumer with the maintained fork, so they cannot share one graph")
PC = "Confluent PC" if any(arm_of(e) in CONFLUENT for e in data) else "Parallel Consumer"
LIMIT = "100" if PC == "Confluent PC" else "1,000"
PC_LONG = "Confluent Parallel Consumer" if PC == "Confluent PC" else PC

ARMS = {  # arm -> (label, css class, color)
    "raw": ("Raw KafkaConsumer + VT", "raw", "#14b8a6"),
    "kpipe": ("KPipe PARALLEL", "kpipe", "#22c55e"),
    "atleonParallel": ("Atleon parallel", "atleon", "#f59e0b"),
    "parallelConsumer": (f"{PC} (UNORDERED)", "pc", "#3b82f6"),
    "reactor": ("Reactor Kafka", "reactor", "#8b5cf6"),
    "share": ("Kafka Share Consumer", "share", "#64748b"),
    "kpipeKeyOrdered": ("KPipe KEY_ORDERED", "kpipe", "#22c55e"),
    "atleonKey": ("Atleon key-ordered", "atleon", "#f59e0b"),
    "parallelConsumerKey": (f"{PC} (KEY)", "pc", "#3b82f6"),
}
UNORDERED = ["raw", "kpipe", "atleonParallel", "parallelConsumer", "reactor", "share"]
PER_KEY = ["kpipeKeyOrdered", "atleonKey", "parallelConsumerKey"]
WORK = sorted(file_of)
WORK_NOTE = {0: "library overhead only", 100: "local enrichment", 1000: "a fast cache or database", 10_000: "a database query",
             50_000: "an HTTP call", 100_000: "a slow HTTP call"}
# Panels by the time per record. A panel has one scale, and the per-key figures at 100 ms are a hundredth of those at 0.
RANGES = [("records that wait for I/O", [w for w in WORK if w >= 10_000]),
          ("short work", [w for w in WORK if w < 10_000])]


def work_label(w):
    if w == 0:
        return "no work"
    return f"{w // 1000} ms" if w >= 1000 else f"{w} µs"


def million_records(e, metrics):
    """Millions of records an arm processed in the measured iterations, over all forks.

    Setup and teardown run inside an iteration without being measured, and their share differs between arms, so the
    score times the iteration time overstates it. Bytes allocated per second and per record give it directly.
    JMH lets the last run of an iteration finish, so the result is a few percent low for arms with long runs.
    """
    value, unit = e["measurementTime"].split()
    assert unit == "s", f"expected a measurement time in seconds, got {e['measurementTime']!r}"
    seconds = float(value) * e["measurementIterations"] * e["forks"]
    return metrics["gc.alloc.rate"]["score"] * 1024 * 1024 * seconds / metrics["gc.alloc.rate.norm"]["score"] / 1e6


res = {}
for e in data:
    arm = CONFLUENT.get(arm_of(e), arm_of(e))
    w = int(e["params"]["workMicros"])
    pm = e["primaryMetric"]
    # JMH 1.37 dropped the leading "·" from profiler metric names; read captures from either version.
    sm = {k.lstrip("·"): v for k, v in e["secondaryMetrics"].items()}
    res[(arm, w)] = {
        "score": pm["score"],
        "err": pm["scoreError"] if isinstance(pm["scoreError"], (int, float)) else 0.0,
        "alloc": sm.get("gc.alloc.rate.norm", {}).get("score"),
        "count": sm.get("gc.count", {}).get("score", 0) / million_records(e, sm),
        "time": sm.get("gc.time", {}).get("score", 0) / million_records(e, sm),
    }
if 0 not in WORK:
    ap.error("the cost panels need the results at workMicros=0")
missing = [(a, w) for a in UNORDERED + PER_KEY for w in WORK if (a, w) not in res]
assert not missing, f"missing results: {missing}"
unknown = sorted(EXCLUDED - {(a, w) for a in UNORDERED + PER_KEY for w in WORK})
if unknown:
    ap.error(f"no such cells to exclude: {unknown}")


def fmt(v):
    if v >= 1_000_000:
        return f"{v / 1_000_000:.2f}M"
    if v >= 100_000:
        return f"{v / 1000:.0f}k"
    if v >= 1000:
        return f"{v / 1000:.1f}".removesuffix(".0") + "k"
    return f"{v:.0f}"


W = 1180
out = []
S = out.append


def text(x, y, s, cls, anchor="start", extra=""):
    S(f'<text x="{x:.1f}" y="{y:.1f}" class="{cls}" text-anchor="{anchor}"{extra}>{escape(s)}</text>')


def grouped_panel(y0, h, title, arms, works):
    S(f'<rect x="30" y="{y0}" width="{W - 60}" height="{h}" rx="10" class="panel"/>')
    text(50, y0 + 28, title, "h2")
    text(50, y0 + 46, "records / second · higher is better · whiskers are JMH 99.9% error", "small")
    raw_top = max(res[(a, w)]["score"] + res[(a, w)]["err"] for a in arms for w in works if (a, w) not in EXCLUDED)
    step = 10 ** math.floor(math.log10(raw_top / 4))
    step = next(m * step for m in (1, 2, 2.5, 5, 10) if m * step * 4 >= raw_top)
    top = step * 4
    px0, px1 = 90, W - 50
    py0, py1 = y0 + 70, y0 + h - 52
    ph = py1 - py0
    for i in range(5):
        v = top * i / 4
        y = py1 - ph * i / 4
        S(f'<line x1="{px0}" y1="{y:.1f}" x2="{px1}" y2="{y:.1f}" class="grid"/>')
        text(px0 - 8, y + 4, fmt(v), "small", "end")
    S(f'<line x1="{px0}" y1="{py1}" x2="{px1}" y2="{py1}" class="axis"/>')
    gw = (px1 - px0) / len(works)
    bw = min(46, (gw - 50) / len(arms))
    for gi, w in enumerate(works):
        gx = px0 + gi * gw + (gw - bw * len(arms)) / 2
        for ai, a in enumerate(arms):
            r = res[(a, w)]
            x = gx + ai * bw
            if (a, w) in EXCLUDED:
                text(x + bw / 2, py1 - 6, "n/a", "value", "middle")
                continue
            bh = ph * r["score"] / top
            S(f'<rect x="{x + 3:.1f}" y="{py1 - bh:.1f}" width="{bw - 6:.1f}" height="{bh:.1f}" fill="{ARMS[a][2]}" rx="3"/>')
            if r["err"]:
                cx = x + bw / 2
                lo = py1 - ph * max(r["score"] - r["err"], 0) / top
                hi = py1 - ph * (r["score"] + r["err"]) / top
                S(f'<line x1="{cx:.1f}" y1="{lo:.1f}" x2="{cx:.1f}" y2="{hi:.1f}" class="whisker"/>')
                S(f'<line x1="{cx - 5:.1f}" y1="{hi:.1f}" x2="{cx + 5:.1f}" y2="{hi:.1f}" class="whisker"/>')
            text(x + bw / 2, min(py1 - bh, hi if r["err"] else py1 - bh) - 6, fmt(r["score"]), "value", "middle")
        text(px0 + gi * gw + gw / 2, py1 + 20, f"{work_label(w)} per record" if w else work_label(w), "label", "middle")
        text(px0 + gi * gw + gw / 2, py1 + 36, WORK_NOTE.get(w, ""), "small", "middle")


def legend(y, arms):
    x = 50
    for a in arms:
        lab = ARMS[a][0]
        S(f'<rect x="{x}" y="{y - 10}" width="14" height="14" rx="3" fill="{ARMS[a][2]}"/>')
        text(x + 20, y + 2, lab, "label")
        x += 32 + 7.2 * len(lab)


def hbar_panel(x0, y0, w, h, title, sub, key, arms):
    S(f'<rect x="{x0}" y="{y0}" width="{w}" height="{h}" rx="10" class="panel"/>')
    text(x0 + 16, y0 + 24, title, "h3")
    text(x0 + 16, y0 + 40, sub, "small")
    arms = [a for a in arms if (a, 0) not in EXCLUDED]
    rows = sorted(arms, key=lambda a: res[(a, 0)][key] or 0)
    top = max(res[(a, 0)][key] or 0 for a in rows) or 1
    bx, bmax = x0 + 136, w - 136 - 60
    rh = (h - 60) / len(rows)
    for i, a in enumerate(rows):
        v = res[(a, 0)][key] or 0
        y = y0 + 54 + i * rh
        text(bx - 8, y + rh / 2 + 4, ARMS[a][0].replace("Raw KafkaConsumer + VT", "Raw + VT")
             .replace("Confluent PC ", "Confl. ").replace("Parallel Consumer ", "PC ").replace("Kafka Share Consumer", "Share"), "small", "end")
        bl = bmax * v / top
        S(f'<rect x="{bx}" y="{y + 3:.1f}" width="{max(bl, 1):.1f}" height="{rh - 6:.1f}" rx="2" fill="{ARMS[a][2]}"/>')
        text(bx + bl + 6, y + rh / 2 + 4, f"{v:,.0f}", "value")


ranges = [(name, works) for name, works in RANGES if works]
PANELS_END = 82 + sum(50 + (h + 16) * len(ranges) for h in (330, 300))
H = PANELS_END + 456
S(f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" '
  f'aria-label="KPipe vs Atleon vs {PC_LONG} vs Reactor Kafka vs Kafka Share Consumer vs raw '
  'KafkaConsumer plus virtual threads: parallel-consumer throughput by ordering guarantee, allocation, and GC">')
S("""<defs><style>
.bg { fill: #ffffff; } .panel { fill: #f8fafc; stroke: #cbd5e1; stroke-width: 1; }
.title { fill: #111827; font: 700 24px -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif; }
.subtitle { fill: #4b5563; font: 500 13px -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif; }
.h2 { fill: #111827; font: 700 16px -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif; }
.h3 { fill: #1f2937; font: 700 14px -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif; }
.axis { stroke: #9ca3af; stroke-width: 1; } .grid { stroke: #e5e7eb; stroke-width: 1; stroke-dasharray: 4 4; }
.whisker { stroke: #111827; stroke-width: 1.4; }
.label { fill: #374151; font: 600 12px -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif; }
.small { fill: #4b5563; font: 11px -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif; }
.value { fill: #111827; font: 700 11px -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif; }
.note { fill: #374151; font: 12.5px -apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif; }
</style></defs>""")
S(f'<rect width="{W}" height="{H}" class="bg"/>')
text(30, 40, "ParallelProcessingBenchmark: competitive throughput and GC", "title")
first = data[0]
text(30, 64, f"JMH throughput + gc profiler · 25,000 records · 8 partitions · 1,000 keys · forks={first['forks']} · "
             f"warmup={first['warmupIterations']} · iter={first['measurementIterations']} · Testcontainers Kafka {args.kafka} · {args.host} · "
             f"JDK {first['jdkVersion']} · capture {args.capture}", "subtitle")

y = 82
for title, arms, h in (("Unordered", UNORDERED, 330), ("In order per key", PER_KEY, 300)):
    legend(y + 18, arms)
    y += 34
    for name, works in ranges:
        grouped_panel(y, h, f"{title}: {name}", arms, works)
        y += h + 16
    y += 16
assert y == PANELS_END, (y, PANELS_END)

text(30, y + 22, "Cost profile with no work per record", "h2")
gc_arms = UNORDERED + PER_KEY
pw = (W - 60 - 2 * 20) / 3
hbar_panel(30, y + 36, pw, 230, "gc.alloc.rate.norm (B/op)", "bytes allocated per record · lower is better",
           "alloc", gc_arms)
hbar_panel(30 + pw + 20, y + 36, pw, 230, "Collections", "GC events per million records · lower is better", "count", gc_arms)
hbar_panel(30 + 2 * (pw + 20), y + 36, pw, 230, "Collection time (ms)", "GC time per million records · lower is better", "time",
           gc_arms)

r = lambda a, w: res[(a, w)]["score"]


def per_work(a, b):
    """The ratio a/b at each workMicros, in WORK order, e.g. '1.20x / 0.95x / 1.10x'."""
    return " / ".join(f"{r(a, w) / r(b, w):.2f}x" for w in WORK)


notes = [
    f"• Ratios at {' / '.join(work_label(w) for w in WORK)}:",
    f"  KPipe PARALLEL ÷ Atleon parallel {per_work('kpipe', 'atleonParallel')}",
    f"  KPipe KEY_ORDERED ÷ Atleon key-ordered {per_work('kpipeKeyOrdered', 'atleonKey')}",
    f"  KPipe PARALLEL ÷ raw {per_work('kpipe', 'raw')}",
    f"• {PC} and Reactor Kafka are set to process up to {LIMIT} records at once, KPipe and Atleon up to 10,000. With "
    "longer work, that setting decides most of the gap.",
    "• Each time per record is a run on its own machine when the captures are separate, so compare bars within a group.",
    "• Collections include those during the setup and teardown of each run, which take most of the time of some arms.",
    "• Per-partition arms and the single-threaded baseline are omitted: different guarantee. "
    f"Full table: {os.path.relpath(os.path.abspath(SUMMARY), REPO_ROOT)}",
]
if EXCLUDED:
    cells = ", ".join(f"{ARMS[a][0]} at {work_label(w)}" for a, w in sorted(EXCLUDED))
    notes.append(f"• Left out because the benchmark's own settings limited them: {cells}. The full table says why.")
for i, n in enumerate(notes):
    text(30, y + 298 + i * 18, n, "note")
S("</svg>")
open(OUT, "w").write("\n".join(out) + "\n")
print(f"wrote {OUT}: {sum(len(l) for l in out):,} bytes")
