#!/usr/bin/env python3
"""Run validation mode benchmarks (sequential vs. parallel) across thread counts."""

import argparse
import csv
import os
import re
import subprocess
from pathlib import Path
from typing import Dict, List

THREADS = [1, 2, 4]
VALIDATION_MODES = ("sequential", "parallel")
THROUGHPUT_RE = re.compile(r"agg_throughput:\s*([0-9.]+)")
LATENCY_RE = re.compile(r"avg_latency:\s*([0-9.]+)")


def run_command(cmd: List[str], cwd: Path, extra_env: Dict[str, str]) -> str:
    env = os.environ.copy()
    env.update(extra_env)
    result = subprocess.run(
        cmd,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Command {' '.join(cmd)} failed with code {result.returncode}\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}\n"
        )
    return (result.stdout or "") + (result.stderr or "")


def extract_metrics(output: str) -> Dict[str, float]:
    throughput_match = THROUGHPUT_RE.search(output)
    latency_match = LATENCY_RE.search(output)
    if not throughput_match or not latency_match:
        raise ValueError(
            "Failed to parse metrics from output. Ensure dbtest printed 'agg_throughput' and 'avg_latency'."
        )
    return {
        "agg_throughput_tps": float(throughput_match.group(1)),
        "avg_latency_ms": float(latency_match.group(1)),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dbtest",
        default="./build/dbtest",
        help="Path to dbtest executable (default: ./build/dbtest)",
    )
    parser.add_argument(
        "--config",
        default="config/mako_single_node.yml",
        help="Path to TPCC config file (default: config/mako_single_node.yml)",
    )
    parser.add_argument(
        "--site",
        default="local_s0",
        help="Site name passed to dbtest (default: local_s0)",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    cmd_base = [args.dbtest, "-q", args.config, "-N", args.site]

    env_overrides = {
        "MAKO_ENABLE_BATCH_VALIDATION": "0",
        "DBTEST_EXIT_AFTER_SECS": os.environ.get("DBTEST_EXIT_AFTER_SECS", "5"),
    }

    results: Dict[str, List[Dict[str, float]]] = {mode: [] for mode in VALIDATION_MODES}

    for mode in VALIDATION_MODES:
        print(f"Running validation mode '{mode}'...")
        for thread_count in THREADS:
            cmd = cmd_base + ["-t", str(thread_count), f"--validation={mode}"]
            print(f"  Threads={thread_count}: {' '.join(cmd)}")
            output = run_command(cmd, repo_root, env_overrides)
            metrics = extract_metrics(output)
            metrics["threads"] = thread_count
            results[mode].append(metrics)
            print(
                f"    Throughput={metrics['agg_throughput_tps']:.2f} txns/sec, "
                f"Latency={metrics['avg_latency_ms']:.4f} ms"
            )

    sequential_path = repo_root / "results_sequential.csv"
    parallel_path = repo_root / "results_parallel.csv"

    def write_csv(path: Path, rows: List[Dict[str, float]]) -> None:
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(
                handle, fieldnames=["threads", "agg_throughput_tps", "avg_latency_ms"]
            )
            writer.writeheader()
            for row in rows:
                writer.writerow(row)

    write_csv(sequential_path, results["sequential"])
    write_csv(parallel_path, results["parallel"])

    print("\nBenchmark comparison complete:")
    print(f"  Sequential results: {sequential_path}")
    print(f"  Parallel results  : {parallel_path}")


if __name__ == "__main__":
    main()
