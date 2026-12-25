#!/usr/bin/env bash
# Fails when a written rule of this repository is broken, run in CI (see .github/workflows/ci.yaml).
#
#  1. Java source: no ThreadLocal, SLF4J or Log4j in library code, no reflection in tests, and
#     nowhere printStackTrace, @Deprecated, /** */ comments or fully qualified class names.
#  2. Every page and doc comment that states a default setting gives the value the code has.
set -euo pipefail
cd "$(dirname "$0")/.."

if ! python3 - <<'PY'
import collections, pathlib, re, subprocess, sys

tracked = subprocess.run(["git", "ls-files", "*.java"], capture_output=True, text=True, check=True).stdout.split("\n")
sources = [pathlib.Path(f) for f in tracked if f and pathlib.Path(f).is_file()]
problems = []

# --- 1. rules about Java source --------------------------------------------------------------
library = lambda p: p.parts[0] == "lib" and "main" in p.parts
test = lambda p: "test" in p.parts or "frayTest" in p.parts
everywhere = lambda p: True
rules = [
    (library, r"\b(Inheritable)?ThreadLocal\b", "per-record state is a ScopedValue, not a ThreadLocal"),
    (library, r"\borg\.(slf4j|apache\.log4j|apache\.logging)\b", "log with System.Logger"),
    (test, r"\bjava\.lang\.reflect\b|\.setAccessible\(|\.getDeclared(Field|Method|Constructor)s?\("
           r"|\.getMethods?\(|\.getConstructors?\(|\bClass\.forName\(|\bMethodHandles\b",
     "no reflection in tests; add a package-private test seam"),
    (everywhere, r"\bprintStackTrace\b", "log the exception instead of printing its stack trace"),
    (everywhere, r"@Deprecated\b", "delete an old API and move its callers; nothing is deprecated before 2.0"),
]
# Comments and literals, longest forms first, so a quote in a comment or a // in a string is not
# mistaken for the start of the other.
token = re.compile(r'"""(?:\\.|[^\\])*?"""|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\'|//[^\n]*|/\*.*?\*/', re.S)
qualified = re.compile(r"(?<![\w.])(?:java|javax|org|io|com)(?:\.[a-z_]\w*)+\.([A-Z]\w*)")

package = lambda p: "/".join(p.parts[p.parts.index("java") + 1 : -1]) if "java" in p.parts else str(p.parent)
siblings = collections.defaultdict(set)
for path in sources:
    siblings[package(path)].add(path.stem)

for path in sources:
    text = path.read_text()
    for comment in token.finditer(text):
        if comment[0].startswith("/**") and comment[0] != "/**/":
            problems.append(f"{path}:{text.count(chr(10), 0, comment.start()) + 1}: write doc comments with ///")
    code = token.sub(lambda m: re.sub(r"[^\n]", " ", m[0]), text)
    # A qualified name is right only where another class already has the simple name: one the file
    # imports or declares, or one of its own package, which an import would hide.
    taken = set(re.findall(r"^import (?:static )?[\w.]+\.(\w+)\s*;", code, re.M))
    taken |= set(re.findall(r"\b(?:class|interface|record|enum) (\w+)", code))
    taken |= siblings[package(path)]
    if re.search(r"^import org\.apache\.kafka\.clients\.consumer\.\*;", code, re.M):
        taken.add("Consumer")
    for number, line in enumerate(code.split("\n"), 1):
        for applies, pattern, message in rules:
            if applies(path) and re.search(pattern, line):
                problems.append(f"{path}:{number}: {message}")
        if path.name == "module-info.java" or re.match(r"\s*(import|package)\b", line):
            continue
        for name in qualified.finditer(line):
            if name[1] not in taken:
                problems.append(f"{path}:{number}: import {name[1]} instead of writing its full name")

# --- 2. defaults repeated outside the code -----------------------------------------------------
consumer = "lib/kpipe-consumer/src/main/java/io/github/eschizoid/kpipe/consumer/"
api = "lib/kpipe-api/src/main/java/io/github/eschizoid/kpipe/"


def value(file, pattern):
    found = re.search(pattern, pathlib.Path(consumer + file).read_text())
    if not found:
        sys.exit(f"check-rules: cannot read a default from {file}; update its pattern in this script")
    return int(found[1].replace("_", ""))


high = value("BackpressureController.java", r"DEFAULT_HIGH_WATERMARK = ([\d_]+)")
low = value("BackpressureController.java", r"DEFAULT_LOW_WATERMARK = ([\d_]+)")
keys = value("ProcessingMode.java", r"DEFAULT_KEY_ORDERED_MAX_KEYS = ([\d_]+)")
poll = value("ConsumerDefaults.java", r"POLL_TIMEOUT = Duration\.ofMillis\((\d+)\)")
commit = value("KafkaOffsetManager.java", r"commitInterval = Duration\.ofSeconds\((\d+)\)")
thousands = lambda n: f"{n / 1000:g}k"

stated = {
    "README.md": [f"pauses at {high:,} records in flight and resumes at {low:,}", f"every {commit} seconds by default"],
    "docs/API.md": [
        f"pause at {high:,} in-flight, resume at {low:,}",
        f"distinct keys tracked in `KEY_ORDERED` (default {keys:,})",
        f"poll timeout, default {poll}ms",
        f"frontier is committed, default {commit} seconds",
    ],
    "docs/ESCAPE-HATCHES.md": [
        f"pause {thousands(high)}, resume {thousands(low)}",
        f"Default {keys:,} distinct keys",
        f"Default {poll}ms",
        f"Default {commit} seconds",
    ],
    "docs/GUARANTEES.md": [
        f"high watermark (default {high:,})",
        f"low watermark (default {low:,})",
        f"commit every {commit} seconds by default",
        f"{commit}s by default",
        f"default {poll} ms poll timeout",
        f"distinct keys (default {keys:,})",
    ],
    "docs/SINKS.md": [f"high watermark ({high:,} by default)"],
    "docs/RUNBOOK.md": [f"with the default of {commit} seconds"],
    "benchmarks/METHODOLOGY.md": [
        f"{high:,}-record active in-flight limit",
        f"{high:,}-record in-flight limit (matches KPipe)",
        f"below the limit ({high:,}/{low:,})",
        f"every {commit} seconds, on rebalance",
    ],
    "benchmarks/README.md": [f"{high:,}-record active in-flight limit"],
    consumer + "KPipeConsumerBuilder.java": [
        f"high = {high:,} (pause) and low = {low:,} (resume)",
        f"distinct-key cap (default {keys:,}",
        f"Default {keys:,}.",
        f"The default is {commit} seconds",
    ],
    consumer + "ConsumerSettings.java": [f"The default is {commit} seconds"],
    consumer + "KafkaOffsetManager.java": [f"The default is {commit} seconds"],
    consumer + "KeyOrderedDispatcher.java": [f"cap (default {keys:,})"],
    consumer + "ProcessingMode.java": [f"cap (default {keys:,}"],
    api + "Stream.java": [f"(default {keys:,} keys", f"Default {keys:,}.", f"The default is {poll}ms", f"The default is {commit} seconds"],
    api + "MultiBuilder.java": [f"({keys:,})", f"default {poll}ms", f"default {commit} seconds"],
}
for file, phrases in stated.items():
    text = " ".join(re.sub(r"(?m)^\s*///", " ", pathlib.Path(file).read_text()).split())
    problems.extend(
        f"{file}: expected the text '{phrase}'; give the default the code has, or update this script if you reworded it"
        for phrase in phrases
        if phrase not in text
    )

print("\n".join(problems), end="\n" if problems else "")
sys.exit(1 if problems else 0)
PY
then
  echo "check-rules: FAILED"
  exit 1
fi
echo "check-rules: OK"
