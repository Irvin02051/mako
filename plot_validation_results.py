#!/usr/bin/env python3
"""Plot sequential vs parallel validation results for threads 1, 2, and 4."""

import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path

SEQ_CSV = Path("results_sequential.csv")
PAR_CSV = Path("results_parallel.csv")
THREADS = [1, 2, 4]


def load_data(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(
            f"Missing {path}. Run scripts/run_validation_comparison.py first."
        )
    df = pd.read_csv(path)
    return df[df["threads"].isin(THREADS)].sort_values("threads")


def plot_metric(df_seq: pd.DataFrame, df_par: pd.DataFrame, metric: str,
                ylabel: str, output: str, title: str) -> None:
    plt.figure(figsize=(6, 4))
    plt.plot(df_seq["threads"], df_seq[metric], marker="o", label="Sequential")
    plt.plot(df_par["threads"], df_par[metric], marker="s", label="Parallel")
    plt.title(title)
    plt.xlabel("Threads")
    plt.ylabel(ylabel)
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.legend()
    plt.xticks(THREADS)
    plt.tight_layout()
    plt.savefig(output, dpi=200)
    plt.close()


def print_table(df_seq: pd.DataFrame, df_par: pd.DataFrame) -> None:
    print("\nThreads | Seq Throughput | Par Throughput | Seq Latency | Par Latency")
    print("------- | -------------- | -------------- | ----------- | -----------")
    for t in THREADS:
        row_seq = df_seq[df_seq["threads"] == t].iloc[0]
        row_par = df_par[df_par["threads"] == t].iloc[0]
        print(
            f"{t:^7} | {row_seq['agg_throughput_tps']:>14.2f} | "
            f"{row_par['agg_throughput_tps']:>14.2f} | "
            f"{row_seq['avg_latency_ms']:>11.4f} | {row_par['avg_latency_ms']:>11.4f}"
        )


def main() -> None:
    df_seq = load_data(SEQ_CSV)
    df_par = load_data(PAR_CSV)

    plot_metric(
        df_seq,
        df_par,
        metric="agg_throughput_tps",
        ylabel="Throughput (txns/sec)",
        output="throughput_1_2_4.png",
        title="Throughput vs Threads (1,2,4)",
    )

    plot_metric(
        df_seq,
        df_par,
        metric="avg_latency_ms",
        ylabel="Latency (ms)",
        output="latency_1_2_4.png",
        title="Latency vs Threads (1,2,4)",
    )

    print_table(df_seq, df_par)


if __name__ == "__main__":
    main()
