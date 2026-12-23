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
#  5. docs/RUNBOOK.md names only things that exist: each metric is an instrument listed in
#     docs/OBSERVABILITY.md, each log line and class is in the sources, and each anchor is a heading.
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

runbook = pathlib.Path("docs/RUNBOOK.md").read_text()
sources = "\n".join(p.read_text() for p in pathlib.Path("lib").glob("*/src/main/java/**/*.java"))
joined = re.sub(r'"\s*\+\s*"', "", sources)
instruments = set(re.findall(r"^\| `(kpipe\.[a-z_.]+)`", pathlib.Path("docs/OBSERVABILITY.md").read_text(), re.M))
prometheus = {name.replace(".", "_") for name in instruments}
problems = []

for name in sorted(set(re.findall(r"`(kpipe\.[a-z_]+\.[a-z_.]+)`", runbook))):
    if name not in instruments:
        problems.append(f"no such instrument: {name}")
for name in sorted(set(re.findall(r"\bkpipe_consumer_[a-z_]+", runbook))):
    if re.sub(r"(_seconds)?(_total|_bucket)?$", "", name) not in prometheus:
        problems.append(f"no such Prometheus metric: {name}")

# Text in backticks that contains a space and no code is a log line.
for text in sorted(set(re.findall(r"`([A-Z][^`<>()=]* [^`<>()=]*)`", runbook))):
    if text not in joined:
        problems.append(f"no such log line: {text}")
for name in sorted(set(re.findall(r"`with[A-Z]\w+", runbook))):
    if name[1:] + "(" not in sources:
        problems.append(f"no such setting: {name[1:]}")

slug = lambda heading: re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")
anchors = {slug(h) for h in re.findall(r"^#+ (.*)$", runbook, re.M)}
for anchor in sorted(set(re.findall(r"\]\(#([^)]+)\)", runbook)) - anchors):
    problems.append(f"no such heading: #{anchor}")

print("\n".join(f"RUNBOOK: {p}" for p in problems), end="\n" if problems else "")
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
