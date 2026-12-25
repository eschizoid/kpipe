#!/usr/bin/env bash
# Documentation consistency checks, run in CI (see .github/workflows/ci.yaml).
#
#  1. Every relative markdown link in README.md, docs/*.md, and benchmarks/README.md resolves to
#     a file or directory that exists.
#  2. Every io.github.eschizoid:kpipe-* coordinate in README.md and docs/MODULES.md carries the
#     same version string (no half-bumped install snippets after a release).
#  3. The README's thirty-second example has not drifted from the compiled class it claims to be
#     (every code line of the README block must appear in ReadmeQuickstart.java).
#  4. No `///` doc comment has a line split onto a plain `//` line.
#  5. docs/RUNBOOK.md names only things that exist: metrics with the type and labels they are
#     exported with, log text, classes, headers, settings, health fields and headings. Its memory
#     figures and record counts equal the ones the code and RetainedHeapTest have.
#  6. AGENTS.md stays small. The paths and modules it names exist, and every class or member it puts
#     in backticks is a name the code uses.
set -uo pipefail
cd "$(dirname "$0")/.."
fail=0

# --- 1. relative links resolve -------------------------------------------------------------
for f in README.md docs/*.md benchmarks/README.md; do
  dir=$(dirname "$f")
  # capture [text](target) links, drop external/anchor-only targets, strip #fragments
  while read -r target; do
    [ -z "$target" ] && continue
    case "$target" in
      http*|mailto:*) continue ;;
    esac
    path="${target%%#*}"
    [ -z "$path" ] && continue
    if [ ! -e "$dir/$path" ]; then
      echo "BROKEN LINK in $f: $target"
      fail=1
    fi
  done < <(grep -oE '\]\(([^)#][^)]*)\)' "$f" | sed -E 's/^\]\(//; s/\)$//' || true)
done

# --- 2. one version string everywhere ------------------------------------------------------
versions=$( (grep -rhoE 'io\.github\.eschizoid:kpipe[a-z-]*:[0-9]+\.[0-9]+\.[0-9]+' README.md docs/MODULES.md \
  | sed -E 's/.*:([0-9]+\.[0-9]+\.[0-9]+)$/\1/'; \
  grep -rhoE '<version>[0-9]+\.[0-9]+\.[0-9]+</version>' README.md docs/MODULES.md \
  | sed -E 's/<\/?version>//g') | sort -u)
count=$(echo "$versions" | grep -c . || true)
if [ "$count" -gt 1 ]; then
  echo "VERSION DRIFT: multiple kpipe versions referenced in docs: $(echo "$versions" | tr '\n' ' ')"
  fail=1
fi

# --- 3. quickstart snippet matches the compiled class --------------------------------------
quickstart=examples/json/src/main/java/io/github/eschizoid/kpipe/ReadmeQuickstart.java
snippet=$(awk '/^```java$/{grab=1; next} /^```$/{if (grab) exit} grab' README.md)
if [ -z "$snippet" ]; then
  echo "QUICKSTART CHECK: no java block found in README.md"
  fail=1
else
  # README -> class: every README code line must exist in the compiled class
  while IFS= read -r line; do
    trimmed=$(echo "$line" | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//')
    [ -z "$trimmed" ] && continue
    if ! grep -qF "$trimmed" "$quickstart"; then
      echo "QUICKSTART DRIFT: README line not in $quickstart: $trimmed"
      fail=1
    fi
  done <<< "$snippet"
  # class -> README: every code line of the class (minus /// docs and the private ctor)
  # must appear in the README block, so the class cannot silently gain behavior the
  # README does not show
  while IFS= read -r line; do
    trimmed=$(echo "$line" | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//')
    [ -z "$trimmed" ] && continue
    case "$trimmed" in
      ///*|"private ReadmeQuickstart"*) continue ;;
    esac
    if ! printf '%s\n' "$snippet" | grep -qF "$trimmed"; then
      echo "QUICKSTART DRIFT: $quickstart line not in README: $trimmed"
      fail=1
    fi
  done < "$quickstart"
fi

# --- 4. no doc-comment line split onto a plain // line -------------------------------------
# google-java-format wraps a `///` line longer than 100 columns by moving the overflow onto a new
# `//` line, which cuts the doc comment mid-sentence. A lone `//` line directly after a `///` line
# is that split; a `//` comment of two or more lines after a doc comment is left alone.
splits=$(git ls-files '*.java' | xargs awk '
  FNR == 1 { if (held != "") print held; held = ""; prev = "" }
  {
    line = $0
    sub(/^[ \t]+/, "", line)
    plain = (line ~ /^\/\// && line !~ /^\/\/\//)
    if (held != "" && !plain) print held
    held = ""
    if (plain && prev ~ /^\/\/\//) held = FILENAME ":" FNR ": " line
    prev = line
  }
  END { if (held != "") print held }')
if [ -n "$splits" ]; then
  echo "SPLIT DOC COMMENT (keep /// lines within 100 columns and rejoin the fragment):"
  echo "$splits"
  fail=1
fi

# The install snippets name one BOM version; the release workflow rewrites all three together, so
# they must agree.
versions=$(grep -ohE 'kpipe-bom:[0-9]+\.[0-9]+\.[0-9]+' README.md docs/MODULES.md | sed 's|kpipe-bom:||'
  sed -nE '/<artifactId>kpipe-bom<\/artifactId>/{n;s|.*<version>([^<]+)</version>.*|\1|p;}' docs/MODULES.md)
if [ "$(echo "$versions" | sort -u | wc -l | tr -d ' ')" -ne 1 ] || [ "$(echo "$versions" | wc -l | tr -d ' ')" -ne 3 ]; then
  echo "BOM VERSION MISMATCH (README.md and docs/MODULES.md must name one version, three times):"
  echo "$versions"
  fail=1
fi

# --- 5. the runbook names only things that exist ---------------------------------------------
if ! python3 - <<'PY'
import pathlib, re, sys

read = lambda path: pathlib.Path(path).read_text()
runbook = read("docs/RUNBOOK.md")
consumer = "lib/kpipe-consumer/src/{}/java/io/github/eschizoid/kpipe/consumer/"
main = "\n".join(p.read_text() for p in pathlib.Path("lib").glob("*/src/main/java/**/*.java"))
code = re.sub(r"(?m)^\s*//.*$", "", main)
literals = "\n".join(re.findall(r'"((?:[^"\\\n]|\\.)*)"', re.sub(r'"\s*\+\s*"', "", code)))
everything = main + "\n".join(p.read_text() for p in pathlib.Path("lib").glob("*/src/test/java/**/*.java"))
problems = []


def check(what, names, exists):
    problems.extend(f"no such {what}: {name}" for name in sorted(set(names)) if not exists(name))


# Metrics: the OBSERVABILITY table gives each instrument's type and unit, which decide its
# Prometheus name.
instruments, prometheus = set(), set()
for name, kind, unit in re.findall(
    r"^\| `(kpipe\.[a-z_.]+)`\s*\| (\w+)[^|]*\| `([^`]+)`", read("docs/OBSERVABILITY.md"), re.M
):
    instruments.add(name)
    base = name.replace(".", "_") + ("_seconds" if unit == "s" else "")
    ends = {"Counter": ["_total"], "UpDownCounter": [""], "Histogram": ["_bucket", "_count", "_sum"]}[kind]
    prometheus.update(base + end for end in ends)
check("instrument", re.findall(r"`(kpipe\.consumer\.[a-z_.]+)`", runbook), instruments.__contains__)
check("Prometheus metric", re.findall(r"\bkpipe_consumer_\w+", runbook), prometheus.__contains__)
labels = {key.replace(".", "_") for key in re.findall(r'stringKey\("([^"]+)"\)', code)}
check("metric label", re.findall(r"[{,](\w+)=\"", runbook), labels.__contains__)

# Text in backticks with a space and no code in it is a log line. Quote only its fixed part.
check("log text", re.findall(r"`([A-Z][^`<>()=]* [^`<>()=]*)`", runbook), literals.__contains__)
check("class", re.findall(r"`([A-Z]\w*[a-z]\w*[A-Z]\w*)`", runbook), lambda n: re.search(rf"\b{n}\b", everything))
check("header", re.findall(r"`(x-dlq-[a-z-]+)`", runbook), lambda n: f'"{n}"' in code)
check("setting", re.findall(r"`(with[A-Z]\w+)", runbook), lambda n: f" {n}(" in code)

health = read(consumer.format("main") + "HealthSnapshot.java")
fields = re.findall(r"health\(\)\.(\w+)\(", runbook) + re.findall(r"`(\w+)` (?:is (?:true|false|`)|has )", runbook)
check("health field", fields, lambda n: re.search(rf"\b{n}\b(?=[,(\n]| \w)", re.sub(r"(?m)^\s*//.*$", "", health)))
sources = re.findall(r"^\s+([A-Z_]+)[,;]", read(consumer.format("main") + "PauseSource.java"), re.M)
check("pause source", re.findall(r"`pauseSources` has `(\w+)`", runbook), lambda n: n.upper() in sources)

slug = lambda heading: re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")
headings = {slug(h) for h in re.findall(r"^#+ (.*)$", runbook, re.M)}
check("heading", re.findall(r"\]\(#([^)]+)\)", runbook), headings.__contains__)

# Numbers the page repeats, computed from the defaults they come from.
number = lambda path, name: int(re.search(rf"\b{name} = ([\d_]+)", read(path))[1].replace("_", ""))
watermark = number(consumer.format("main") + "BackpressureController.java", "DEFAULT_HIGH_WATERMARK")
held = watermark + 500  # Kafka's default max.poll.records
in_process = number(consumer.format("test") + "RetainedHeapTest.java", "BYTES_PER_PARALLEL_RECORD")
expected = {
    "high watermark": f"{watermark:,} by default",
    "records held": f"up to {held:,} records",
    "memory without values": f"up to {round(held * in_process / 1e6)} MB",
    "memory with 20 KB values": f"about {round(held * (in_process + 2 * 20_000) / 1e7) * 10} MB",
}
flat = " ".join(runbook.split())
problems.extend(f"{what}: expected the text '{text}'" for what, text in expected.items() if text not in flat)
counts = re.findall(r"([\d,]+) (?:with the defaults|records, which is the high watermark)", flat)
problems.extend(f"says {count} records where the defaults give {held:,}" for count in counts if count != f"{held:,}")
if len(counts) < 3:
    problems.append(f"found {len(counts)} of the 3 places that give the number of records held")

limits = dict(re.findall(r"(BYTES_PER_\w+) = ([\d_]+)", read(consumer.format("test") + "RetainedHeapTest.java")))
rows = {
    "A record in process": ["BYTES_PER_PARALLEL_RECORD", "BYTES_PER_KEY_ORDERED_RECORD"],
    "A record that waits in a batch": ["BYTES_PER_BUFFERED_RECORD"],
    "A key without unfinished records": ["BYTES_PER_IDLE_KEY"],
}
for row, names in rows.items():
    figure = re.search(rf"^\| {row}[^|]*\| (\d+) (KB|bytes)", runbook, re.M)
    published = int(figure[1]) * (1024 if figure[2] == "KB" else 1) if figure else None
    for name in names:
        if published != int(limits[name].replace("_", "")):
            problems.append(f"'{row}' says {published} bytes, but {name} is {limits[name]}")

print("\n".join(f"RUNBOOK: {p}" for p in problems), end="\n" if problems else "")
sys.exit(1 if problems else 0)
PY
then
  fail=1
fi

# --- 6. the agent instructions stay small and name only things that exist ------------------------
if ! python3 - <<'PY'
import pathlib, re, subprocess, sys

LIMIT = 16_000  # bytes; the file is loaded into every agent session
page = pathlib.Path("AGENTS.md").read_text()
problems = []
size = len(page.encode())
if size > LIMIT:
    problems.append(f"is {size:,} bytes, over the limit of {LIMIT:,}; move detail to Javadoc or docs/")

tracked = subprocess.run(["git", "ls-files"], capture_output=True, text=True, check=True).stdout.split("\n")
source = "\n".join(pathlib.Path(f).read_text() for f in tracked if f.endswith((".java", ".kts")) and pathlib.Path(f).is_file())
# Comments keep names of things that are gone, so they do not count.
names = set(re.findall(r"\w+", re.sub(r"(?m)^\s*//.*$", "", source)))
commands = "\n".join(re.findall(r"^```bash\n(.*?)^```", page, re.S | re.M))
spans = re.findall(r"`([^`\n]+)`", re.sub(r"^```.*?^```", "", page, flags=re.S | re.M))
# Names that need not be in the sources: what a rule forbids, what it recommends from the JDK, and
# names from JUnit, Spotless and GitHub.
outside = {
    "ThreadLocal", "StructuredTaskScope", "ConcurrentHashMap", "computeIfPresent", "compareAndSet", "isEmpty", "remove",
    "InterruptedException", "InterruptException", "AtomicLong", "Function", "getProperty", "strict", "lenient",
    "isEnabled", "initializationError", "spotlessApply", "spotlessCheck", "Benchmarks",
}

for path in set(re.findall(r"(?<![\w./-])\.?/?(?:docs|scripts|benchmarks|lib|examples|\.claude|\.github)/[\w./-]*", "\n".join([*spans, commands]))):
    if not pathlib.Path(path).exists():
        problems.append(f"no such path: {path}")
for module, task in re.findall(r"(:[\w:-]+):(\w+)", commands):
    if not pathlib.Path(module.strip(":").replace(":", "/")).is_dir():
        problems.append(f"no such module: {module}")
for name in re.findall(r"--tests '\*(\w+)'", commands):
    if name not in names:
        problems.append(f"no such test: {name}")
for span in spans:
    if re.search(r"[/=\\ ]|^[^\w@]+|-", span):
        continue  # a path, a command, a pattern or a module
    for word in re.findall(r"[A-Za-z]\w+", re.sub(r"\(.*\)", "", span)):
        if word not in names and word not in outside:
            problems.append(f"no such name in the code: {word} in `{span}`")

print("\n".join(f"AGENTS.md: {p}" for p in sorted(set(problems))), end="\n" if problems else "")
sys.exit(1 if problems else 0)
PY
then
  fail=1
fi

if [ "$fail" -ne 0 ]; then
  echo "check-docs: FAILED"
  exit 1
fi
echo "check-docs: OK"
