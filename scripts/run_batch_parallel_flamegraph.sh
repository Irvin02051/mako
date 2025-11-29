#!/usr/bin/env bash

# Capture CPU flame graphs for baseline vs. batch+parallel validation runs.
# Requires:
#   * perf
#   * https://github.com/brendangregg/FlameGraph tools (stackcollapse-perf.pl & flamegraph.pl)

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build}"
STRESS_BIN="${STRESS_BIN:-$BUILD_DIR/test_batch_validation_stress}"
FLAMEGRAPH_DIR="${FLAMEGRAPH_DIR:-$ROOT_DIR/third-party/FlameGraph}"

NUM_CLIENT_THREADS="${NUM_CLIENT_THREADS:-8}"
TXNS_PER_THREAD="${TXNS_PER_THREAD:-5000}"
BATCH_SIZE="${MAKO_BATCH_VALIDATION_SIZE:-32}"
MAX_WAIT_US="${MAKO_BATCH_VALIDATION_MAX_WAIT_US:-1000}"

BASELINE_OMP_THREADS="${BASELINE_OMP_THREADS:-1}"
BATCH_OMP_THREADS="${BATCH_OMP_THREADS:-4}"

PROFILE_BASELINE="${PROFILE_BASELINE:-1}"
PROFILE_BATCH="${PROFILE_BATCH:-1}"

RESULT_DIR="${RESULT_DIR:-$ROOT_DIR/results/batch_parallel_perf/flamegraphs}"
SAMPLE_FREQ="${SAMPLE_FREQ:-199}"
PERF_CALLGRAPH_MODE="${PERF_CALLGRAPH_MODE:-dwarf}"
PERF_RECORD_ARGS="${PERF_RECORD_ARGS:-}"

mkdir -p "$RESULT_DIR"

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "ERROR: Required command '$1' not found in PATH." >&2
        exit 1
    fi
}

ensure_build_artifacts() {
    if [ ! -d "$BUILD_DIR" ]; then
        cat <<EOF
ERROR: Build directory '$BUILD_DIR' not found.
Please configure and build with OpenMP + batch validation enabled, e.g.:
  cmake -S $ROOT_DIR -B $BUILD_DIR -DENABLE_BATCH_VALIDATION=ON -DENABLE_OPENMP=ON
  cmake --build $BUILD_DIR --target test_batch_validation_stress
EOF
        exit 1
    fi

    if [ ! -x "$STRESS_BIN" ]; then
        echo ">>> Building test_batch_validation_stress..."
        cmake --build "$BUILD_DIR" --target test_batch_validation_stress
    fi
}

ensure_flamegraph_tools() {
    local stackcollapse="$FLAMEGRAPH_DIR/stackcollapse-perf.pl"
    local flamegraph="$FLAMEGRAPH_DIR/flamegraph.pl"

    if [ ! -x "$stackcollapse" ] || [ ! -x "$flamegraph" ]; then
        cat <<EOF
ERROR: FlameGraph utilities not found under '$FLAMEGRAPH_DIR'.
Clone them with:
  git clone https://github.com/brendangregg/FlameGraph.git $FLAMEGRAPH_DIR
Then re-run this script (or set FLAMEGRAPH_DIR to an existing checkout).
EOF
        exit 1
    fi
}

record_flamegraph() {
    local label="$1"
    local enable_batch="$2"
    local omp_threads="$3"
    local title="$4"

    local perf_data="$RESULT_DIR/${label}.perf.data"
    local collapsed="$RESULT_DIR/${label}.collapsed"
    local svg="$RESULT_DIR/${label}.svg"

    echo "=========================================="
    echo "Profiling scenario: $label"
    echo "  Title: $title"
    echo "  Batch validation: $([ "$enable_batch" -eq 1 ] && echo "enabled" || echo "disabled")"
    echo "  Validation threads (OMP_NUM_THREADS): $omp_threads"
    echo "  Client threads: $NUM_CLIENT_THREADS"
    echo "  Transactions per client thread: $TXNS_PER_THREAD"
    if [ "$enable_batch" -eq 1 ]; then
        echo "  Batch size: $BATCH_SIZE"
        echo "  Max wait (us): $MAX_WAIT_US"
    fi
    echo "  Perf output: $perf_data"
    echo "  FlameGraph:  $svg"
    echo "=========================================="

    if [ "$enable_batch" -eq 1 ]; then
        export MAKO_ENABLE_BATCH_VALIDATION=1
        export MAKO_BATCH_VALIDATION_SIZE=$BATCH_SIZE
        export MAKO_BATCH_VALIDATION_MAX_WAIT_US=$MAX_WAIT_US
    else
        unset MAKO_ENABLE_BATCH_VALIDATION
        unset MAKO_BATCH_VALIDATION_SIZE
        unset MAKO_BATCH_VALIDATION_MAX_WAIT_US
    fi
    export OMP_NUM_THREADS=$omp_threads

    if [ ! -w "$RESULT_DIR" ]; then
        echo "ERROR: Cannot write to $RESULT_DIR" >&2
        exit 1
    fi

    echo ">>> Recording perf data (this may require sudo depending on kernel perf_event settings)..."
    perf record \
        -F "$SAMPLE_FREQ" \
        --call-graph "$PERF_CALLGRAPH_MODE" \
        -g \
        -o "$perf_data" \
        $PERF_RECORD_ARGS \
        -- \
        "$STRESS_BIN" "$NUM_CLIENT_THREADS" "$TXNS_PER_THREAD"

    echo ">>> Collapsing stacks..."
    perf script -i "$perf_data" | "$FLAMEGRAPH_DIR/stackcollapse-perf.pl" > "$collapsed"

    echo ">>> Generating flamegraph SVG..."
    "$FLAMEGRAPH_DIR/flamegraph.pl" \
        --title "$title" \
        --countname Samples \
        --width "${FLAMEGRAPH_WIDTH:-1600}" \
        "$collapsed" > "$svg"

    echo "Generated flamegraph: $svg"
    echo ""
}

require_command perf
ensure_build_artifacts
ensure_flamegraph_tools

if [ "$PROFILE_BASELINE" -eq 1 ]; then
    record_flamegraph "baseline" 0 "$BASELINE_OMP_THREADS" "Baseline (sequential validation)"
else
    echo "Skipping baseline profile (PROFILE_BASELINE=$PROFILE_BASELINE)."
fi

if [ "$PROFILE_BATCH" -eq 1 ]; then
    record_flamegraph "batch_parallel" 1 "$BATCH_OMP_THREADS" "Batch Validation (parallel)"
else
    echo "Skipping batch profile (PROFILE_BATCH=$PROFILE_BATCH)."
fi

echo "Done. SVG flamegraphs are in: $RESULT_DIR"

