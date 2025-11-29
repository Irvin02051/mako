#!/usr/bin/env bash

# Batch + parallel validation performance sweep.
# Runs the stress binary with batching disabled/enabled across different
# OpenMP thread counts to illustrate batching vs parallel speedups.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build}"
STRESS_BIN="${STRESS_BIN:-$BUILD_DIR/test_batch_validation_stress}"

NUM_CLIENT_THREADS="${NUM_CLIENT_THREADS:-8}"
TXNS_PER_THREAD="${TXNS_PER_THREAD:-5000}"
BATCH_SIZE="${MAKO_BATCH_VALIDATION_SIZE:-32}"
MAX_WAIT_US="${MAKO_BATCH_VALIDATION_MAX_WAIT_US:-1000}"
VALIDATION_THREAD_SET="${VALIDATION_THREAD_SET:-1 2 4 8}"
RUNS="${RUNS:-1}"
LOG_DIR="${LOG_DIR:-$ROOT_DIR/results/batch_parallel_perf}"

mkdir -p "$LOG_DIR"

if [ ! -d "$BUILD_DIR" ]; then
    echo "ERROR: Build directory '$BUILD_DIR' not found."
    echo "Please configure the project first, e.g.:"
    echo "  cmake -S $ROOT_DIR -B $BUILD_DIR -DENABLE_BATCH_VALIDATION=ON -DENABLE_OPENMP=ON"
    exit 1
fi

if [ ! -x "$STRESS_BIN" ]; then
    echo ">>> Building test_batch_validation_stress (target not found)..."
    cmake --build "$BUILD_DIR" --target test_batch_validation_stress
fi

declare -A SCENARIO_BATCH
declare -A SCENARIO_OMP
declare -A SCENARIO_TPS
declare -A SCENARIO_COMMITTED
declare -A SCENARIO_LOG
SCENARIO_ORDER=()

extract_metric() {
    local pattern="$1"
    local log_file="$2"
    local default_value="$3"
    local line
    if line=$(grep -m1 "$pattern" "$log_file" 2>/dev/null); then
        case "$pattern" in
            "Throughput:")
                sed -n 's/.*Throughput:[[:space:]]*\([0-9.]\+\).*/\1/p' <<<"$line"
                ;;
            "Committed:")
                sed -n 's/.*Committed:[[:space:]]*\([0-9]\+\).*/\1/p' <<<"$line"
                ;;
            *)
                echo "$default_value"
                ;;
        esac
    else
        echo "$default_value"
    fi
}

average_values() {
    if [ "$#" -eq 0 ]; then
        echo "0"
        return
    fi
    printf "%s\n" "$@" | awk '{sum+=$1} END {if (NR==0) print 0; else printf "%.2f", sum/NR}'
}

run_scenario() {
    local label="$1"
    local enable_batch="$2"
    local omp_threads="$3"

    echo "=========================================="
    echo "Scenario: $label"
    echo "  Batching: $([ "$enable_batch" -eq 1 ] && echo "enabled" || echo "disabled")"
    echo "  Validation threads (OMP_NUM_THREADS): $omp_threads"
    echo "  Client threads: $NUM_CLIENT_THREADS"
    echo "  Transactions per client thread: $TXNS_PER_THREAD"
    if [ "$enable_batch" -eq 1 ]; then
        echo "  Batch size: $BATCH_SIZE"
        echo "  Max wait (us): $MAX_WAIT_US"
    fi
    echo ""

    local scenario_logs=()
    local tps_values=()
    local committed_values=()

    for run in $(seq 1 "$RUNS"); do
        local run_log="$LOG_DIR/${label}_run${run}.log"
        scenario_logs+=("$run_log")
        echo "  -> Run $run (log: $run_log)"
        (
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
            "$STRESS_BIN" "$NUM_CLIENT_THREADS" "$TXNS_PER_THREAD"
        ) >"$run_log" 2>&1

        local run_tps run_committed
        run_tps=$(extract_metric "Throughput:" "$run_log" "0")
        run_committed=$(extract_metric "Committed:" "$run_log" "0")
        echo "     Throughput: $run_tps txns/sec | Committed: $run_committed"
        tps_values+=("$run_tps")
        committed_values+=("$run_committed")
    done

    local avg_tps avg_committed summary_log
    avg_tps=$(average_values "${tps_values[@]}")
    avg_committed=$(average_values "${committed_values[@]}")
    summary_log="$LOG_DIR/${label}.log"
    cat "${scenario_logs[@]}" >"$summary_log"

    echo "  Avg throughput: $avg_tps txns/sec"
    echo "  Avg committed:  $avg_committed"
    echo "  Combined log:   $summary_log"
    echo ""

    SCENARIO_ORDER+=("$label")
    SCENARIO_BATCH["$label"]=$enable_batch
    SCENARIO_OMP["$label"]=$omp_threads
    SCENARIO_TPS["$label"]=$avg_tps
    SCENARIO_COMMITTED["$label"]=$avg_committed
    SCENARIO_LOG["$label"]=$summary_log
}

run_scenario "baseline" 0 1

for omp_threads in $VALIDATION_THREAD_SET; do
    run_scenario "batch_${omp_threads}thr" 1 "$omp_threads"
done

BASELINE_TPS="${SCENARIO_TPS[baseline]}"

echo "=========================================="
echo "Performance Summary"
echo "=========================================="
printf "%-16s %-10s %-14s %-16s %-10s\n" "Scenario" "Batch" "OMP Threads" "Throughput (tx/s)" "Speedup"

for label in "${SCENARIO_ORDER[@]}"; do
    batch_flag="${SCENARIO_BATCH[$label]}"
    omp_threads="${SCENARIO_OMP[$label]}"
    tps="${SCENARIO_TPS[$label]}"
    speedup="N/A"
    if [ "$label" = "baseline" ]; then
        speedup="1.00"
    elif [[ "$BASELINE_TPS" =~ ^[0-9]+([.][0-9]+)?$ ]] && awk -v b="$BASELINE_TPS" 'BEGIN { exit !(b > 0) }'; then
        speedup=$(awk -v t="$tps" -v b="$BASELINE_TPS" 'BEGIN { if (b > 0) printf "%.2f", t / b; else print "N/A" }')
    fi
    printf "%-16s %-10s %-14s %-16s %-10s\n" \
        "$label" \
        "$([ "$batch_flag" -eq 1 ] && echo "on" || echo "off")" \
        "$omp_threads" \
        "$tps" \
        "$speedup"
done

echo ""
echo "Logs saved under: $LOG_DIR"
echo "Tune the sweep via env vars:"
echo "  NUM_CLIENT_THREADS, TXNS_PER_THREAD, VALIDATION_THREAD_SET,"
echo "  MAKO_BATCH_VALIDATION_SIZE, MAKO_BATCH_VALIDATION_MAX_WAIT_US, RUNS."
echo ""

