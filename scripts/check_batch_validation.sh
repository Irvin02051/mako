#!/usr/bin/env bash
set -euo pipefail
IFS=$'\n\t'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-${ROOT_DIR}/build}"
TEST_BIN_DEFAULT="${BUILD_DIR}/test_batch_validation_stress"
TEST_BIN="${TEST_BIN:-$TEST_BIN_DEFAULT}"
CMAKE_CACHE="${BUILD_DIR}/CMakeCache.txt"
LOG_DIR="${LOG_DIR:-${ROOT_DIR}/results/batch_validation_checks}"
THREADS=4
TXNS_PER_THREAD=1000
BATCH_SIZE="${MAKO_BATCH_VALIDATION_SIZE:-32}"
MAX_WAIT_US="${MAKO_BATCH_VALIDATION_MAX_WAIT_US:-1000}"
TIMEOUT=45
RUN_DISABLED=1

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

Checks that batch validation is compiled in, enabled at runtime, and exercised
by the stress binary.

Options:
  --build-dir DIR          Build directory (default: ${BUILD_DIR})
  --test-bin PATH          Override stress binary (default: ${TEST_BIN_DEFAULT})
  --threads N              Worker threads for the stress test (default: ${THREADS})
  --txns-per-thread N      Transactions per worker (default: ${TXNS_PER_THREAD})
  --batch-size N           Batch size to export when enabled (default: ${BATCH_SIZE})
  --max-wait-us N          Max wait (usec) when enabled (default: ${MAX_WAIT_US})
  --log-dir DIR            Where to store run logs (default: ${LOG_DIR})
  --timeout SEC            Per-run timeout (default: ${TIMEOUT})
  --skip-disabled          Skip the control run with batching disabled
  -h, --help               Show this help

Environment overrides:
  BUILD_DIR, TEST_BIN, LOG_DIR, MAKO_BATCH_VALIDATION_SIZE,
  MAKO_BATCH_VALIDATION_MAX_WAIT_US
EOF
}

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

info() {
  echo "[INFO] $*"
}

warn() {
  echo "[WARN] $*" >&2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --build-dir)
      BUILD_DIR="$2"
      shift 2
      ;;
    --test-bin)
      TEST_BIN="$2"
      shift 2
      ;;
    --threads)
      THREADS="$2"
      shift 2
      ;;
    --txns-per-thread)
      TXNS_PER_THREAD="$2"
      shift 2
      ;;
    --batch-size)
      BATCH_SIZE="$2"
      shift 2
      ;;
    --max-wait-us)
      MAX_WAIT_US="$2"
      shift 2
      ;;
    --log-dir)
      LOG_DIR="$2"
      shift 2
      ;;
    --timeout)
      TIMEOUT="$2"
      shift 2
      ;;
    --skip-disabled)
      RUN_DISABLED=0
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      fail "Unknown option: $1"
      ;;
  esac
done

TEST_BIN="${TEST_BIN:-$TEST_BIN_DEFAULT}"
mkdir -p "$LOG_DIR"

[[ -f "$TEST_BIN" ]] || fail "Stress binary not found at $TEST_BIN. Build the target (cmake --build $BUILD_DIR --target test_batch_validation_stress)."
[[ -f "$CMAKE_CACHE" ]] || fail "CMake cache not found at $CMAKE_CACHE. Configure the build first."

check_flag() {
  local flag="$1"
  if ! grep -q "${flag}:BOOL=ON" "$CMAKE_CACHE"; then
    fail "Build not configured with ${flag}=ON (check $CMAKE_CACHE)."
  fi
}

check_flag "ENABLE_BATCH_VALIDATION"
check_flag "ENABLE_OPENMP"

if [[ -f "${BUILD_DIR}/dbtest" ]]; then
  if strings "${BUILD_DIR}/dbtest" | grep -q "batch_validations"; then
    info "batch_validations symbol present in dbtest (compiled support detected)."
  else
    warn "batch_validations symbol not found in dbtest; continuing but runtime check may fail."
  fi
else
  warn "dbtest binary not found in ${BUILD_DIR}; skipping symbol inspection."
fi

extract_metric() {
  local label="$1" file="$2"
  grep -E "${label}" "$file" | tail -1 | awk -F': ' '{print $2}' || true
}

run_case() {
  local mode="$1"
  local enable="$2"
  local logfile="${LOG_DIR}/batch_validation_${mode}.log"
  info "Running ${mode} case (log: ${logfile})..."

  local env_cmd=(env)
  if [[ "$enable" -eq 1 ]]; then
    env_cmd+=(MAKO_ENABLE_BATCH_VALIDATION=1 MAKO_BATCH_VALIDATION_SIZE="${BATCH_SIZE}" MAKO_BATCH_VALIDATION_MAX_WAIT_US="${MAX_WAIT_US}")
  else
    env_cmd+=(MAKO_ENABLE_BATCH_VALIDATION=0)
  fi

  if ! "${env_cmd[@]}" timeout "${TIMEOUT}" "$TEST_BIN" "$THREADS" "$TXNS_PER_THREAD" > "$logfile" 2>&1; then
    warn "Run for ${mode} mode exited with non-zero status. Inspect ${logfile}."
    return 1
  fi

  if [[ "$enable" -eq 1 ]]; then
    if ! grep -q "✓ Batch validation: ENABLED" "$logfile"; then
      fail "Batch validation did not report as ENABLED in ${logfile}"
    fi
    if ! grep -q "Batch size:" "$logfile"; then
      warn "Batch size line missing in enabled log; AddToBatch may not have initialized."
    fi
  else
    if ! grep -q "✗ Batch validation: DISABLED" "$logfile"; then
      warn "Disabled run did not explicitly report disabled."
    fi
  fi

  local throughput
  throughput="$(extract_metric "^Throughput" "$logfile")"
  local commits
  commits="$(extract_metric "^Committed" "$logfile")"
  local aborts
  aborts="$(extract_metric "^Aborted" "$logfile")"

  info "${mode^} summary -> Throughput: ${throughput:-N/A}, Commits: ${commits:-N/A}, Aborts: ${aborts:-N/A}"
}

run_case "enabled" 1

if [[ "$RUN_DISABLED" -eq 1 ]]; then
  run_case "disabled" 0 || true
else
  info "Skipping disabled control run (--skip-disabled)."
fi

info "Done. Logs recorded under ${LOG_DIR}."
info "Enabled log snippet:"
tail -n 12 "${LOG_DIR}/batch_validation_enabled.log" || true

