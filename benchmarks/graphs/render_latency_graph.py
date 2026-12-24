#!/usr/bin/env python3
"""Render the latency graph from the JSON of several PerRecordLatencyHarness runs.

    python3 benchmarks/graphs/render_latency_graph.py benchmarks/results/<date>/latency/*.json \
      --host "GitHub-hosted runners, 4 vCPU" --capture "<date>"

Standard library only. One panel per load, with a scale of its own.
"""
import argparse
import math
import os
from xml.sax.saxutils import escape

from summarize_latency import behind, describe, estimate, load

ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
ap.add_argument("results", nargs="+", help="one results JSON per run")
ap.add_argument("-o", "--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "latency.svg"))
ap.add_argument("--host", required=True, help='e.g. "GitHub-hosted runners, 4 vCPU"')
ap.add_argument("--capture", required=True, help='capture date, e.g. "2026-10-12"')
args = ap.parse_args()

ARMS = {  # arm -> (label, color); the baseline is grey
    "rawVirtualThreads": ("Raw KafkaConsumer + VT", "#94a3b8"),
    "kpipeSequential": ("KPipe SEQUENTIAL", "#eda100"),
    "kpipeParallel": ("KPipe PARALLEL", "#008300"),
    "kpipeKeyOrdered": ("KPipe KEY_ORDERED", "#2a78d6"),
}
FIGURES = {"p50": "p50", "p95": "p95", "p99": "p99", "p999": "p99.9"}
W, GAP, PANEL_H, TOP = 1180, 20, 330, 118
PANEL_W = (W - 60 - GAP) / 2

runs, cells = load(args.results)
missing = [(arm, describe(key)) for key, arms in cells.items() for arm in ARMS if arm not in arms]
assert not missing, f"missing results: {missing}"

out = []
S = out.append


def text(x, y, s, cls, anchor="start"):
    S(f'<text x="{x:.1f}" y="{y:.1f}" class="{cls}" text-anchor="{anchor}">{escape(s)}</text>')


def fmt(millis):
    return f"{millis:.0f}" if millis >= 100 else f"{millis:.1f}"


def panel(x0, y0, key, arms):
    S(f'<rect x="{x0:.1f}" y="{y0}" width="{PANEL_W:.1f}" height="{PANEL_H}" rx="10" class="panel"/>')
    text(x0 + 16, y0 + 26, describe(key), "h2")
    late = [arm for arm in ARMS if behind(arms[arm])]
    shown = [arm for arm in ARMS if arm not in late]
    for i, arm in enumerate(late):
        text(x0 + 16, y0 + 44 + 14 * i, f"{ARMS[arm][0]} did not keep up in {behind(arms[arm])} of {len(runs)} runs", "warn")
    data = {(arm, figure): estimate([r[figure] for r in arms[arm]]) for arm in shown for figure in FIGURES}
    highest = max(mean + error for mean, error in data.values())
    step = 10 ** math.floor(math.log10(highest / 4))
    step = next(m * step for m in (1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10) if m * step * 4 >= highest)
    px0, px1, py0, py1 = x0 + 48, x0 + PANEL_W - 14, y0 + 76, y0 + PANEL_H - 34

    def y(millis):
        return py1 - (py1 - py0) * millis / (step * 4)

    for i in range(5):
        S(f'<line x1="{px0:.1f}" y1="{y(i * step):.1f}" x2="{px1:.1f}" y2="{y(i * step):.1f}" class="{"grid" if i else "axis"}"/>')
        text(px0 - 6, y(i * step) + 4, f"{i * step:g}", "small", "end")
    group = (px1 - px0) / len(FIGURES)
    slot = (group - 14) / len(ARMS)
    for f, (figure, name) in enumerate(FIGURES.items()):
        gx = px0 + f * group + (group - slot * len(shown)) / 2
        for a, arm in enumerate(shown):
            mean, error = data[(arm, figure)]
            x, cx = gx + a * slot, gx + a * slot + slot / 2
            S(f'<rect x="{x + 1.5:.1f}" y="{y(mean):.1f}" width="{slot - 3:.1f}" height="{py1 - y(mean):.1f}" '
              f'fill="{ARMS[arm][1]}" rx="3"><title>{ARMS[arm][0]} {name}: {mean:.2f} ± {error:.2f} ms</title></rect>')
            high, low = y(mean + error), y(max(mean - error, 0))
            S(f'<line x1="{cx:.1f}" y1="{low:.1f}" x2="{cx:.1f}" y2="{high:.1f}" class="whisker"/>')
            S(f'<line x1="{cx - 4:.1f}" y1="{high:.1f}" x2="{cx + 4:.1f}" y2="{high:.1f}" class="whisker"/>')
            text(cx, high - 5, fmt(mean), "value", "middle")
        text(px0 + (f + 0.5) * group, py1 + 20, name, "label", "middle")


rows = math.ceil(len(cells) / 2)
H = TOP + rows * (PANEL_H + GAP) + 58
FONT = "-apple-system, BlinkMacSystemFont, Segoe UI, Roboto, sans-serif"
S(f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" '
  'aria-label="Latency of single records in the KPipe processing modes and a raw KafkaConsumer with virtual threads">')
S(f"""<defs><style>
.bg {{ fill: #ffffff; }} .panel {{ fill: #f8fafc; stroke: #cbd5e1; stroke-width: 1; }}
.title {{ fill: #111827; font: 700 24px {FONT}; }} .subtitle {{ fill: #4b5563; font: 500 13px {FONT}; }}
.h2 {{ fill: #111827; font: 700 15px {FONT}; }} .warn {{ fill: #374151; font: 600 12px {FONT}; }}
.axis {{ stroke: #9ca3af; stroke-width: 1; }} .grid {{ stroke: #e5e7eb; stroke-width: 1; }}
.whisker {{ stroke: #111827; stroke-width: 1.2; }} .label {{ fill: #374151; font: 600 12px {FONT}; }}
.small {{ fill: #4b5563; font: 11px {FONT}; }} .value {{ fill: #111827; font: 700 10.5px {FONT}; }}
.note {{ fill: #374151; font: 12.5px {FONT}; }}
</style></defs>""")
S(f'<rect width="{W}" height="{H}" class="bg"/>')
text(30, 40, "How long a single record takes", "title")
text(30, 64, f"Milliseconds from when it should have been sent until its work is done · lower is better · {len(runs)} runs · "
             f"{args.host} · JDK {runs[0]['jdk'].split('+')[0]} · {args.capture}", "subtitle")
x = 30
for label, color in ARMS.values():
    S(f'<rect x="{x}" y="86" width="14" height="14" rx="3" fill="{color}"/>')
    text(x + 20, 98, label, "label")
    x += 38 + 7.4 * len(label)
for i, (key, arms) in enumerate(cells.items()):
    panel(30 + (i % 2) * (PANEL_W + GAP), TOP + (i // 2) * (PANEL_H + GAP), key, arms)
text(30, H - 38, "Whiskers are the 99.9% confidence interval of the mean over the runs. Each panel has its own scale.", "note")
text(30, H - 18, "The figures include the producer and the Kafka broker, which the raw consumer pays for as well. "
                 "The work is a wait, like a call to a database.", "note")
S("</svg>")
with open(args.out, "w") as file:
    file.write("\n".join(out) + "\n")
print(f"wrote {args.out}")
