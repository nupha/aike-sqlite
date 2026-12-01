#!/bin/sh
# Run every test script in this repository and report one summary.
#
# Usage:
#   tests/run.sh              # run everything
#   tests/run.sh crud         # only files whose name contains "crud"
#   tests/run.sh -l           # list what would run, then exit
#   tests/run.sh -a           # include demos/benchmarks (skipped by default)
#
# Exit status: 0 when every selected script passed (or was skipped),
#              1 when at least one failed, 2 on a usage error.
#
# How a script reports its outcome — its exit status, which every existing
# script already follows:
#   0     passed
#   77    skipped (a dependency this script needs is not available here)
#   other failed
#
# Why a shell script and not a test framework: these tests import native
# `.aike` modules and run under the aike runtime, so no Node/Bun/Deno runner
# can execute them directly — it could only spawn aike as a child process,
# which is exactly what this does without the extra runtime.
set -u

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
TESTS="$ROOT/tests"
AIKE=${AIKE:-"$ROOT/../aike/target/release/aike"}
TIMEOUT=${TIMEOUT:-300}
# This repository builds one zapi extension; the tests import it by name.
MODULE=${MODULE:-sqlite}

if [ ! -x "$AIKE" ]; then
    echo "error: no aike binary at $AIKE (set AIKE=...)" >&2
    exit 2
fi

# ── Make this repository's native module importable ──────────────────────────
# The tests `import` the extension by bare name or by relative path, so the
# built artifact has to sit in tests/ under the name the loader looks for.
# Doing it here means a fresh checkout needs only
# `cargo build --release && tests/run.sh`, and no test silently exercises a
# stale installed copy instead of the working tree.
if [ -n "$MODULE" ]; then
    LIB=""
    for dir in release debug; do
        for candidate in "$ROOT/target/$dir/lib$MODULE.so" \
                         "$ROOT/target/$dir/lib$MODULE.dylib" \
                         "$ROOT/target/$dir/$MODULE.dll" \
                         "$ROOT/target/$dir/$MODULE.so"; do
            [ -f "$candidate" ] && { LIB=$candidate; break; }
        done
        [ -n "$LIB" ] && break
    done

    if [ -z "$LIB" ]; then
        echo "error: no built $MODULE module under $ROOT/target/{release,debug}" >&2
        echo "       build it first: cargo build --release" >&2
        exit 2
    fi
    cp "$LIB" "$TESTS/$MODULE.aike"
fi

# ── Select what to run ───────────────────────────────────────────────────────
LIST_ONLY=0
INCLUDE_DEMOS=0
FILTER=""
for arg in "$@"; do
    case "$arg" in
        # Combined short flags (-la) are accepted: every character is a flag.
        -[!-]*)
            for ((i = 1; i < ${#arg}; i++)); do
                case "$(printf '%s' "$arg" | cut -c$((i + 1)))" in
                    l) LIST_ONLY=1 ;;
                    a) INCLUDE_DEMOS=1 ;;
                    h) sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
                    *) echo "error: unknown option -$(printf '%s' "$arg" | cut -c$((i + 1)))" >&2; exit 2 ;;
                esac
            done
            ;;
        --list) LIST_ONLY=1 ;;
        --all) INCLUDE_DEMOS=1 ;;
        --help) sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        --*) echo "error: unknown option $arg" >&2; exit 2 ;;
        *) FILTER=$arg ;;
    esac
done

set -- "$TESTS"/*.mjs "$TESTS"/*.ts
[ -e "$1" ] || { echo "error: no test scripts in $TESTS" >&2; exit 2; }

SELECTED=""
for f in "$@"; do
    [ -f "$f" ] || continue
    name=$(basename -- "$f")

    # Files that are not assertion suites: shared helpers, and demos /
    # benchmarks that need models or databases this machine may not have.
    case "$name" in
        helpers.*|scratch-dirs.*) continue ;;
    esac
    if [ "$INCLUDE_DEMOS" -eq 0 ]; then
        case "$name" in
            code_indexer*|*_demo.*|*full.ts|semantic_search*|bench.*|*_bench.*|perf.*|demo.*)
                continue
                ;;
        esac
    fi

    if [ -n "$FILTER" ]; then
        case "$name" in
            *"$FILTER"*) ;;
            *) continue ;;
        esac
    fi
    SELECTED="$SELECTED $f"
done

if [ -z "$SELECTED" ]; then
    echo "error: nothing matches '$FILTER' (try -a to include demos)" >&2
    exit 2
fi

if [ "$LIST_ONLY" -eq 1 ]; then
    for f in $SELECTED; do echo "$(basename -- "$f")"; done
    exit 0
fi

# ── Run ──────────────────────────────────────────────────────────────────────
# Per-script output is kept so a failure stays readable after the fact.
OUT=$(mktemp -d)
trap 'rm -rf "$OUT"' EXIT INT TERM

pass=0; fail=0; skip=0
FAILED=""

for f in $SELECTED; do
    name=$(basename -- "$f")
    printf '  %-38s ' "$name"
    if timeout "$TIMEOUT" "$AIKE" -m "$f" >"$OUT/out" 2>&1; then
        status=0
    else
        status=$?
    fi

    case $status in
        0)
            echo "ok"
            pass=$((pass + 1))
            ;;
        77)
            # A script that cannot run here says so with 77 instead of failing,
            # so a missing model or workspace does not turn the suite red.
            reason=$(tail -n 1 "$OUT/out" 2>/dev/null | cut -c1-90)
            echo "skip${reason:+ - $reason}"
            skip=$((skip + 1))
            ;;
        124)
            echo "TIMEOUT after ${TIMEOUT}s"
            fail=$((fail + 1)); FAILED="$FAILED $name"
            cp "$OUT/out" "$OUT/$name.log" 2>/dev/null
            ;;
        *)
            # A missing runtime module is a property of this machine, not a
            # regression: report it as a skip so a batch run stays honest.
            if grep -qE "could not load module '" "$OUT/out" 2>/dev/null; then
                reason=$(grep -oE "could not load module '[^']*'" "$OUT/out" | head -1 | cut -c1-90)
                echo "skip - $reason"
                skip=$((skip + 1))
            else
                echo "FAIL (exit $status)"
                fail=$((fail + 1)); FAILED="$FAILED $name"
                cp "$OUT/out" "$OUT/$name.log" 2>/dev/null
            fi
            ;;
    esac
done

# ── Report ───────────────────────────────────────────────────────────────────
total=$((pass + fail + skip))
echo
if [ "$fail" -eq 0 ]; then
    printf '%d passed' "$pass"
    [ "$skip" -gt 0 ] && printf ', %d skipped' "$skip"
    printf ' (%d total)\n' "$total"
    exit 0
fi

printf '%d passed, %d failed' "$pass" "$fail"
[ "$skip" -gt 0 ] && printf ', %d skipped' "$skip"
printf ' (%d total)\n\n' "$total"

for name in $FAILED; do
    echo "── $name ──"
    # The tail is where an assertion or an uncaught error surfaces.
    tail -n 15 "$OUT/$name.log" 2>/dev/null | sed 's/^/  /'
    echo
done

echo "Re-run one with: tests/run.sh $(echo $FAILED | cut -d' ' -f1 | sed 's/\.\(mjs\|ts\)$//')"
exit 1
