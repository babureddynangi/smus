"""
Module 6: Delta Reporter.

Loads baseline and optimised benchmark CSVs, computes per-query latency and
bytes_read deltas, writes a Markdown summary table, and generates three charts.

Usage:
    python delta_report.py
"""
from __future__ import annotations

import os
import warnings
from pathlib import Path

import matplotlib
matplotlib.use("Agg")  # non-interactive backend — no GUI required
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
REPO_ROOT    = Path(__file__).resolve().parent.parent
METRICS_DIR  = REPO_ROOT / "metrics" / "exports"
FIGURES_DIR  = REPO_ROOT / "reports" / "figures"
TABLES_DIR   = REPO_ROOT / "reports" / "summary_tables"

DELTA_TABLE_PATH   = TABLES_DIR / "delta_table.md"
LATENCY_CHART_PATH = FIGURES_DIR / "latency_chart.png"
BYTES_CHART_PATH   = FIGURES_DIR / "bytes_chart.png"
STORAGE_CHART_PATH = FIGURES_DIR / "storage_chart.png"

BYTES_DELTA_WARNING_THRESHOLD = 7   # warn if fewer than 7 Phase A queries show positive delta


# ---------------------------------------------------------------------------
# Delta computation (Sub-task 11.1)
# ---------------------------------------------------------------------------

def _agg_group(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate a results DataFrame to per-query p50, p95, mean_bytes.

    Args:
        df: Benchmark results DataFrame with columns execution_ms and bytes_read.

    Returns:
        DataFrame indexed by query_id with columns p50_ms, p95_ms, mean_bytes.
    """
    records = []
    for qid, grp in df.groupby("query_id"):
        records.append({
            "query_id":   qid,
            "p50_ms":     float(np.percentile(grp["execution_ms"], 50)),
            "p95_ms":     float(np.percentile(grp["execution_ms"], 95)),
            "mean_bytes": float(grp["bytes_read"].mean()),
        })
    return pd.DataFrame(records)


def compute_deltas(baseline_df: pd.DataFrame, optimised_df: pd.DataFrame) -> pd.DataFrame:
    """Compute per-query p50, p95, mean_bytes and delta percentages.

    Args:
        baseline_df:  DataFrame of baseline benchmark results.
        optimised_df: DataFrame of optimised benchmark results.

    Returns:
        DataFrame with columns: query_id, baseline_p50_ms, opt_p50_ms,
        latency_delta_pct, baseline_bytes_mb, opt_bytes_mb, bytes_delta_pct.
    """
    base_agg = _agg_group(baseline_df)
    opt_agg  = _agg_group(optimised_df)

    merged = base_agg.merge(opt_agg, on="query_id", suffixes=("_base", "_opt"))

    merged["baseline_p50_ms"]   = merged["p50_ms_base"]
    merged["opt_p50_ms"]        = merged["p50_ms_opt"]
    merged["baseline_bytes_mb"] = merged["mean_bytes_base"] / (1024 * 1024)
    merged["opt_bytes_mb"]      = merged["mean_bytes_opt"]  / (1024 * 1024)

    merged["latency_delta_pct"] = (
        (merged["baseline_p50_ms"] - merged["opt_p50_ms"]) / merged["baseline_p50_ms"] * 100
    )
    merged["bytes_delta_pct"] = (
        (merged["baseline_bytes_mb"] - merged["opt_bytes_mb"]) / merged["baseline_bytes_mb"] * 100
    )

    cols = [
        "query_id",
        "baseline_p50_ms", "opt_p50_ms", "latency_delta_pct",
        "baseline_bytes_mb", "opt_bytes_mb", "bytes_delta_pct",
    ]
    return merged[cols].sort_values("query_id").reset_index(drop=True)


def write_markdown_table(delta_df: pd.DataFrame, output_path: Path) -> None:
    """Write delta_df as a Markdown table to output_path.

    Args:
        delta_df:    DataFrame from compute_deltas.
        output_path: File path to write the Markdown table.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    lines = ["# Query Performance Delta: Baseline vs Optimised\n"]

    headers = [
        "query_id", "baseline_p50_ms", "opt_p50_ms", "latency_delta_pct",
        "baseline_bytes_mb", "opt_bytes_mb", "bytes_delta_pct",
    ]
    lines.append("| " + " | ".join(headers) + " |")
    lines.append("| " + " | ".join(["---"] * len(headers)) + " |")

    for _, row in delta_df.iterrows():
        cells = [
            str(row["query_id"]),
            f"{row['baseline_p50_ms']:.1f}",
            f"{row['opt_p50_ms']:.1f}",
            f"{row['latency_delta_pct']:.1f}%",
            f"{row['baseline_bytes_mb']:.2f}",
            f"{row['opt_bytes_mb']:.2f}",
            f"{row['bytes_delta_pct']:.1f}%",
        ]
        lines.append("| " + " | ".join(cells) + " |")

    output_path.write_text("\n".join(lines) + "\n")


# ---------------------------------------------------------------------------
# Chart generation (Sub-task 11.2)
# ---------------------------------------------------------------------------

def _grouped_bar(
    query_ids: list[str],
    baseline_vals: list[float],
    opt_vals: list[float],
    ylabel: str,
    title: str,
    output_path: Path,
) -> None:
    """Render a grouped bar chart (baseline vs optimised) and save as PNG.

    Args:
        query_ids:     X-axis labels.
        baseline_vals: Baseline series values.
        opt_vals:      Optimised series values.
        ylabel:        Y-axis label.
        title:         Chart title.
        output_path:   Path to save the PNG.
    """
    x = np.arange(len(query_ids))
    width = 0.35

    fig, ax = plt.subplots(figsize=(max(8, len(query_ids) * 0.9), 5))
    ax.bar(x - width / 2, baseline_vals, width, label="baseline", color="#4C72B0")
    ax.bar(x + width / 2, opt_vals,      width, label="optimised", color="#DD8452")

    ax.set_xticks(x)
    ax.set_xticklabels(query_ids, rotation=45, ha="right")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.legend()
    fig.tight_layout()

    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=300)
    plt.close(fig)


def generate_charts(
    delta_df: pd.DataFrame,
    baseline_storage_mb: float,
    optimised_storage_mb: float,
    figures_dir: Path = FIGURES_DIR,
) -> None:
    """Generate latency, bytes_read, and storage charts.

    Args:
        delta_df:              DataFrame from compute_deltas.
        baseline_storage_mb:   Total S3 storage for baseline prefix in MB.
        optimised_storage_mb:  Total S3 storage for optimised prefix in MB.
        figures_dir:           Directory to write PNG files.
    """
    qids = delta_df["query_id"].tolist()

    _grouped_bar(
        qids,
        delta_df["baseline_p50_ms"].tolist(),
        delta_df["opt_p50_ms"].tolist(),
        ylabel="p50 latency (ms)",
        title="Query Latency: Baseline vs Optimised",
        output_path=figures_dir / "latency_chart.png",
    )

    _grouped_bar(
        qids,
        delta_df["baseline_bytes_mb"].tolist(),
        delta_df["opt_bytes_mb"].tolist(),
        ylabel="mean bytes_read (MB)",
        title="Bytes Read: Baseline vs Optimised",
        output_path=figures_dir / "bytes_chart.png",
    )

    # Storage chart — two bars only
    fig, ax = plt.subplots(figsize=(5, 4))
    ax.bar(["baseline", "optimised"], [baseline_storage_mb, optimised_storage_mb],
           color=["#4C72B0", "#DD8452"])
    ax.set_ylabel("Total S3 storage (MB)")
    ax.set_title("Total S3 Storage")
    fig.tight_layout()
    figures_dir.mkdir(parents=True, exist_ok=True)
    fig.savefig(figures_dir / "storage_chart.png", dpi=300)
    plt.close(fig)


# ---------------------------------------------------------------------------
# S3 storage measurement
# ---------------------------------------------------------------------------

def get_storage_mb(s3_bucket: str, prefix: str, s3_client=None) -> float:
    """Sum S3 object sizes under a prefix and return total in MB.

    Args:
        s3_bucket:  S3 bucket name.
        prefix:     S3 key prefix to enumerate (e.g. 'baseline/transactions/').
        s3_client:  Optional boto3 S3 client (injected for testing).

    Returns:
        Total size in megabytes.
    """
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3", region_name="us-east-1")

    paginator = s3_client.get_paginator("list_objects_v2")
    total_bytes = 0
    for page in paginator.paginate(Bucket=s3_bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            total_bytes += obj["Size"]
    return total_bytes / (1024 * 1024)


# ---------------------------------------------------------------------------
# Main entry point (Sub-task 11.1 + 11.2)
# ---------------------------------------------------------------------------

def delta_report(
    phase: str = "A",
    metrics_dir: Path = METRICS_DIR,
    figures_dir: Path = FIGURES_DIR,
    delta_table_path: Path = DELTA_TABLE_PATH,
    s3_client=None,
) -> pd.DataFrame:
    """Load CSVs, compute deltas, write table and charts.

    Args:
        phase:            Query phase to report on ('A' or 'B').
        metrics_dir:      Directory containing *_results.csv files.
        figures_dir:      Directory to write chart PNGs.
        delta_table_path: Path to write delta_table.md.
        s3_client:        Optional boto3 S3 client for storage measurement.

    Returns:
        The delta DataFrame.
    """
    s3_bucket = os.environ.get("S3_BUCKET", "")

    # Load CSVs — expect {run_id}_results.csv files
    all_csvs = list(metrics_dir.glob("*_results.csv"))
    if not all_csvs:
        raise FileNotFoundError(f"No *_results.csv files found in {metrics_dir}")

    df = pd.concat([pd.read_csv(p) for p in all_csvs], ignore_index=True)
    df = df[df["query_id"].str.startswith("q")]  # filter to query rows only

    baseline_df  = df[df["layout"] == "baseline"]
    optimised_df = df[df["layout"] == "optimised"]

    if baseline_df.empty or optimised_df.empty:
        raise ValueError("Need both baseline and optimised results to compute deltas.")

    delta_df = compute_deltas(baseline_df, optimised_df)
    write_markdown_table(delta_df, delta_table_path)
    print(f"Delta table written: {delta_table_path}")

    # Aggregate summary
    overall_latency_delta = delta_df["latency_delta_pct"].mean()
    overall_bytes_delta   = delta_df["bytes_delta_pct"].mean()
    print(f"\nOverall p50 latency delta: {overall_latency_delta:+.1f}%")
    print(f"Overall bytes_read delta:  {overall_bytes_delta:+.1f}%")

    # Warning if fewer than threshold Phase A queries show positive bytes delta
    positive_bytes = (delta_df["bytes_delta_pct"] > 0).sum()
    if positive_bytes < BYTES_DELTA_WARNING_THRESHOLD:
        print(
            f"WARNING: Only {positive_bytes} queries show positive bytes_delta_pct "
            f"(expected >= {BYTES_DELTA_WARNING_THRESHOLD}). "
            "Partition pruning may not be effective for this workload."
        )

    # Storage sizes — fall back to 0 if S3 not configured
    baseline_storage_mb  = 0.0
    optimised_storage_mb = 0.0
    if s3_bucket:
        try:
            baseline_storage_mb  = get_storage_mb(s3_bucket, "baseline/",  s3_client)
            optimised_storage_mb = get_storage_mb(s3_bucket, "optimised/", s3_client)
        except Exception as exc:
            print(f"WARNING: Could not fetch S3 storage sizes: {exc}")

    generate_charts(delta_df, baseline_storage_mb, optimised_storage_mb, figures_dir)
    print(f"Charts written to {figures_dir}")

    return delta_df


def main() -> None:
    """CLI entry point."""
    import argparse
    parser = argparse.ArgumentParser(description="Generate delta report from benchmark results")
    parser.add_argument("--phase", default="A", choices=["A", "B"], help="Query phase")
    args = parser.parse_args()
    delta_report(phase=args.phase)


if __name__ == "__main__":
    main()
