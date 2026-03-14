"""
Module 2: Benchmark Runner.

Executes SQL queries against a specified S3 layout via DuckDB and records
timing and bytes_read metrics to CSV.

Usage:
    python run_benchmark.py --phase A --run-id baseline_A --layout baseline
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import boto3
import duckdb
import numpy as np
import yaml

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[2]
QUERIES_DIR = REPO_ROOT / "benchmark" / "queries"
CONFIG_PATH = REPO_ROOT / "benchmark" / "configs" / "benchmark_config.yaml"
METRICS_DIR = REPO_ROOT / "metrics" / "exports"

# ---------------------------------------------------------------------------
# Partition columns we parse predicates for
# ---------------------------------------------------------------------------
PARTITION_COLS = {"year", "month", "category", "country"}


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class BenchmarkResult:
    """One row in the output CSV."""
    query_id: str
    run_id: str
    repetition: int
    layout: str
    execution_ms: float
    bytes_read: int
    rows_returned: int
    timestamp: str  # ISO-8601


# ---------------------------------------------------------------------------
# Config loading
# ---------------------------------------------------------------------------

def load_config(config_path: Path = CONFIG_PATH) -> dict:
    """Load benchmark_config.yaml; resolve S3_BUCKET from env.

    Args:
        config_path: Path to the YAML config file.

    Returns:
        Parsed config dict with s3_bucket resolved from environment.
    """
    with open(config_path) as fh:
        cfg = yaml.safe_load(fh)
    s3_bucket = os.environ.get("S3_BUCKET")
    if not s3_bucket:
        raise EnvironmentError("S3_BUCKET environment variable is not set.")
    cfg["s3_bucket"] = s3_bucket
    return cfg


# ---------------------------------------------------------------------------
# Predicate parsing (Sub-task 5.3)
# ---------------------------------------------------------------------------

def parse_partition_predicates(sql: str) -> dict[str, list[str]]:
    """Extract equality and IN-list predicates for partition columns from SQL.

    Supports:
        col = 'val'
        col IN ('a', 'b', ...)
        col = integer

    Args:
        sql: Full SQL query text.

    Returns:
        Dict mapping partition column name -> list of matching values (strings).
    """
    predicates: dict[str, list[str]] = {}

    # IN-list: col IN ('a', 'b') or col IN (1, 2)
    in_pattern = re.compile(
        r"\b(" + "|".join(PARTITION_COLS) + r")\s+IN\s*\(([^)]+)\)",
        re.IGNORECASE,
    )
    for m in in_pattern.finditer(sql):
        col = m.group(1).lower()
        raw = m.group(2)
        vals = [v.strip().strip("'\"") for v in raw.split(",")]
        predicates[col] = vals

    # Equality: col = 'val' or col = 123
    eq_pattern = re.compile(
        r"\b(" + "|".join(PARTITION_COLS) + r")\s*=\s*'?([A-Za-z0-9_-]+)'?",
        re.IGNORECASE,
    )
    for m in eq_pattern.finditer(sql):
        col = m.group(1).lower()
        if col not in predicates:  # IN-list takes precedence
            predicates[col] = [m.group(2).strip("'\"")]

    return predicates


# ---------------------------------------------------------------------------
# bytes_read via boto3 partition enumeration (Sub-task 5.3)
# ---------------------------------------------------------------------------

def _key_matches_predicates(key: str, predicates: dict[str, list[str]]) -> bool:
    """Return True if an S3 object key satisfies all partition predicates.

    Args:
        key:        S3 object key, e.g. 'baseline/transactions/year=2023/part-0.parquet'
        predicates: Dict of col -> [allowed values] from parse_partition_predicates.
    """
    for col, allowed in predicates.items():
        pattern = re.compile(rf"{col}=([^/]+)", re.IGNORECASE)
        m = pattern.search(key)
        if not m:
            # Partition column not present in path — include (can't prune)
            continue
        val = m.group(1)
        if val not in allowed:
            return False
    return True


def compute_bytes_read(
    s3_bucket: str,
    layout: str,
    predicates: dict[str, list[str]],
    s3_client=None,
) -> int:
    """Sum S3 object sizes for Parquet files matching partition predicates.

    Args:
        s3_bucket:  S3 bucket name.
        layout:     'baseline' or 'optimised'.
        predicates: Partition predicates from parse_partition_predicates.
        s3_client:  Optional boto3 S3 client (injected for testing).

    Returns:
        Total bytes of matching Parquet objects.
    """
    if s3_client is None:
        s3_client = boto3.client("s3", region_name="us-east-1")

    prefix = f"{layout}/transactions/"
    paginator = s3_client.get_paginator("list_objects_v2")
    total = 0
    for page in paginator.paginate(Bucket=s3_bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".parquet"):
                continue
            if _key_matches_predicates(key, predicates):
                total += obj["Size"]
    return total


# ---------------------------------------------------------------------------
# DuckDB query execution (Sub-task 5.1 + 5.2)
# ---------------------------------------------------------------------------

def _make_duckdb_connection(cfg: dict) -> duckdb.DuckDBPyConnection:
    """Create a fresh DuckDB connection with httpfs and S3 credentials.

    Args:
        cfg: Loaded benchmark config dict.

    Returns:
        Configured DuckDB connection.
    """
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET enable_object_cache=false;")
    con.execute(f"SET threads={cfg.get('duckdb_threads', 4)};")
    con.execute(f"SET memory_limit='{cfg.get('duckdb_memory_limit', '2GB')}';")

    aws_key    = os.environ.get("AWS_ACCESS_KEY_ID", "")
    aws_secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    aws_token  = os.environ.get("AWS_SESSION_TOKEN", "")
    region     = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")

    con.execute(f"SET s3_region='{region}';")
    if aws_key:
        con.execute(f"SET s3_access_key_id='{aws_key}';")
    if aws_secret:
        con.execute(f"SET s3_secret_access_key='{aws_secret}';")
    if aws_token:
        con.execute(f"SET s3_session_token='{aws_token}';")
    return con


def _register_view(con: duckdb.DuckDBPyConnection, s3_bucket: str, layout: str) -> None:
    """Register the transactions view pointing at the S3 layout.

    Args:
        con:       DuckDB connection.
        s3_bucket: S3 bucket name.
        layout:    'baseline' or 'optimised'.
    """
    # Template string — no f-string with SQL per coding standards
    path_template = "s3://{bucket}/{layout}/transactions/**/*.parquet"
    parquet_path = path_template.format(bucket=s3_bucket, layout=layout)
    view_sql = (
        "CREATE OR REPLACE VIEW transactions AS "
        "SELECT * FROM read_parquet('{path}', hive_partitioning=true);"
    )
    con.execute(view_sql.format(path=parquet_path))


def run_query(
    sql: str,
    cfg: dict,
    layout: str,
) -> tuple[float, int]:
    """Execute a single SQL query and return (execution_ms, rows_returned).

    Creates a fresh DuckDB connection per call to avoid cross-query caching.

    Args:
        sql:    Full SQL query text.
        cfg:    Benchmark config dict.
        layout: 'baseline' or 'optimised'.

    Returns:
        Tuple of (execution_ms, rows_returned).
    """
    con = _make_duckdb_connection(cfg)
    _register_view(con, cfg["s3_bucket"], layout)

    t0 = time.monotonic()
    result = con.execute(sql).fetchall()
    execution_ms = (time.monotonic() - t0) * 1000.0

    con.close()
    return execution_ms, len(result)


# ---------------------------------------------------------------------------
# Main benchmark loop (Sub-task 5.2)
# ---------------------------------------------------------------------------

def run_benchmark(
    phase: str,
    run_id: str,
    layout: str,
    cfg: Optional[dict] = None,
    s3_client=None,
) -> list[BenchmarkResult]:
    """Run all queries for a phase and write results to CSV + manifest.

    Args:
        phase:     'A' or 'B'.
        run_id:    Identifier for this run (e.g. 'baseline_A').
        layout:    'baseline' or 'optimised'.
        cfg:       Pre-loaded config dict (loaded from file if None).
        s3_client: Optional boto3 S3 client for bytes_read (injected for testing).

    Returns:
        List of BenchmarkResult rows written.
    """
    if cfg is None:
        cfg = load_config()

    phase_cfg = cfg["phases"][phase]
    query_ids: list[str] = phase_cfg["queries"]
    repetitions: int = phase_cfg["repetitions"]

    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = METRICS_DIR / f"{run_id}_results.csv"
    results: list[BenchmarkResult] = []

    fieldnames = [
        "query_id", "run_id", "repetition", "layout",
        "execution_ms", "bytes_read", "rows_returned", "timestamp",
    ]

    with open(csv_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()

        for qid in query_ids:
            sql_path = QUERIES_DIR / f"{qid}.sql"
            if not sql_path.exists():
                log.error("SQL file not found: %s — skipping", sql_path)
                continue

            sql = sql_path.read_text()
            predicates = parse_partition_predicates(sql)

            try:
                bytes_read = compute_bytes_read(
                    cfg["s3_bucket"], layout, predicates, s3_client=s3_client
                )
            except Exception as exc:
                log.warning("bytes_read failed for %s: %s — defaulting to 0", qid, exc)
                bytes_read = 0

            for rep in range(1, repetitions + 1):
                try:
                    execution_ms, rows_returned = run_query(sql, cfg, layout)
                except Exception as exc:
                    log.error("Query %s rep %d failed: %s", qid, rep, exc)
                    continue  # do not write partial row

                row = BenchmarkResult(
                    query_id=qid,
                    run_id=run_id,
                    repetition=rep,
                    layout=layout,
                    execution_ms=round(execution_ms, 3),
                    bytes_read=bytes_read,
                    rows_returned=rows_returned,
                    timestamp=datetime.now(timezone.utc).isoformat(),
                )
                writer.writerow(asdict(row))
                fh.flush()
                results.append(row)

    _write_manifest(run_id, layout, phase, cfg)
    _print_summary(results, query_ids)
    return results


def _write_manifest(run_id: str, layout: str, phase: str, cfg: dict) -> None:
    """Write run_manifest.json to metrics/exports/.

    Args:
        run_id:  Run identifier.
        layout:  'baseline' or 'optimised'.
        phase:   'A' or 'B'.
        cfg:     Config dict used for this run.
    """
    config_hash = "sha256:" + hashlib.sha256(
        json.dumps(cfg, sort_keys=True, default=str).encode()
    ).hexdigest()[:16]

    manifest = {
        "run_id":      run_id,
        "timestamp":   datetime.now(timezone.utc).isoformat(),
        "layout":      layout,
        "phase":       phase,
        "config_hash": config_hash,
    }
    manifest_path = METRICS_DIR / f"{run_id}_manifest.json"
    with open(manifest_path, "w") as fh:
        json.dump(manifest, fh, indent=2)
    log.info("Manifest written: %s", manifest_path)


def _print_summary(results: list[BenchmarkResult], query_ids: list[str]) -> None:
    """Print p50/p95 latency summary per query.

    Args:
        results:   All BenchmarkResult rows collected.
        query_ids: Ordered list of query IDs for display.
    """
    print(f"\n{'query_id':<12} {'p50_ms':>10} {'p95_ms':>10} {'rows':>8}")
    print("-" * 44)
    for qid in query_ids:
        ms_vals = [r.execution_ms for r in results if r.query_id == qid]
        if not ms_vals:
            print(f"{qid:<12} {'ERROR':>10}")
            continue
        p50 = float(np.percentile(ms_vals, 50))
        p95 = float(np.percentile(ms_vals, 95))
        rows = results[[r.query_id for r in results].index(qid)].rows_returned
        print(f"{qid:<12} {p50:>10.1f} {p95:>10.1f} {rows:>8}")


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def main() -> None:
    """CLI entry point for the benchmark runner."""
    parser = argparse.ArgumentParser(description="Run DuckDB benchmark against S3 layout")
    parser.add_argument("--phase",  required=True, choices=["A", "B"], help="Query phase")
    parser.add_argument("--run-id", required=True, help="Run identifier, e.g. baseline_A")
    parser.add_argument("--layout", required=True, choices=["baseline", "optimised"],
                        help="S3 layout to query against")
    args = parser.parse_args()

    cfg = load_config()
    run_benchmark(args.phase, args.run_id, args.layout, cfg=cfg)


if __name__ == "__main__":
    main()
