"""
Integration test: full pipeline on a 5 MB local Parquet file (no S3).

Runs: generate → benchmark (local paths) → analyse → recommend → repartition → delta report
"""
from __future__ import annotations

import csv
import json
import os
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pyarrow.dataset as ds
import pytest

from data.generator.generate import generate
from optimizer.analyze_logs import analyze
from optimizer.recommend import recommend
from optimizer.repartition import repartition
from reports.delta_report import delta_report


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _mock_s3_client() -> MagicMock:
    """S3 client that returns zero objects — safe for local-only runs."""
    client = MagicMock()
    paginator = MagicMock()
    client.get_paginator.return_value = paginator
    paginator.paginate.return_value = [{"Contents": []}]
    return client


def _fake_run_query(sql: str, cfg: dict, layout: str):
    """Stub DuckDB execution — returns deterministic (ms, rows) without S3."""
    return 50.0, 5


# ---------------------------------------------------------------------------
# Integration test
# ---------------------------------------------------------------------------

def test_full_pipeline() -> None:
    """End-to-end pipeline: generate → benchmark → analyse → recommend → repartition → delta."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        # ── Step 1: Generate 5 MB of local Parquet ──────────────────────────
        generate(5, str(tmp_path))
        parquet_files = list((tmp_path / "baseline" / "transactions").rglob("*.parquet"))
        assert len(parquet_files) > 0, "Generator produced no Parquet files"

        # ── Step 2: Benchmark (mocked DuckDB + S3) ──────────────────────────
        from benchmark.runner.run_benchmark import run_benchmark

        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()
        queries_dir = Path(__file__).resolve().parents[2] / "benchmark" / "queries"

        cfg = {
            "s3_bucket": "test-bucket",
            "duckdb_threads": 1,
            "duckdb_memory_limit": "512MB",
            "phases": {
                "A": {"queries": ["q01", "q02", "q03"], "repetitions": 2},
                "B": {"queries": [], "repetitions": 1},
            },
        }
        s3_mock = _mock_s3_client()

        with (
            patch("benchmark.runner.run_benchmark.METRICS_DIR", metrics_dir),
            patch("benchmark.runner.run_benchmark.run_query", side_effect=_fake_run_query),
        ):
            results = run_benchmark(
                phase="A", run_id="baseline_A", layout="baseline",
                cfg=cfg, s3_client=s3_mock,
            )

        # 3 queries × 2 reps = 6 rows
        assert len(results) == 6, f"Expected 6 CSV rows, got {len(results)}"
        csv_path = metrics_dir / "baseline_A_results.csv"
        rows = list(csv.DictReader(open(csv_path)))
        assert len(rows) == 6
        for row in rows:
            assert row["execution_ms"] != "", "execution_ms is null"
            assert row["rows_returned"] != "", "rows_returned is null"

        # Also write a fake optimised CSV so delta_report has both layouts
        import pandas as pd
        opt_df = pd.read_csv(csv_path)
        opt_df["layout"] = "optimised"
        opt_df["run_id"] = "optimised_A"
        opt_df["execution_ms"] = opt_df["execution_ms"].astype(float) * 0.7
        opt_df["bytes_read"] = (opt_df["bytes_read"].astype(int) * 0.5).astype(int)
        opt_csv = metrics_dir / "optimised_A_results.csv"
        opt_df.to_csv(opt_csv, index=False)

        # ── Step 3: Analyse ──────────────────────────────────────────────────
        scores_path = tmp_path / "column_scores.json"
        analyze(
            metrics_dir=metrics_dir,
            queries_dir=queries_dir,
            output_path=scores_path,
        )
        assert scores_path.exists(), "column_scores.json not written"
        scores = json.loads(scores_path.read_text())
        assert "year" in scores, "year missing from column scores"

        # ── Step 4: Recommend ────────────────────────────────────────────────
        rec_path = tmp_path / "recommendation.json"
        recommend(scores_path=scores_path, output_path=rec_path)
        assert rec_path.exists(), "recommendation.json not written"
        rec = json.loads(rec_path.read_text())
        assert "partition_cols" in rec
        assert len(rec["partition_cols"]) > 0

        # ── Step 5: Repartition ──────────────────────────────────────────────
        dest = tmp_path / "optimised"
        repartition(str(tmp_path), str(dest))

        src_rows = ds.dataset(
            str(tmp_path / "baseline" / "transactions"),
            format="parquet", partitioning="hive",
        ).count_rows()
        dst_rows = ds.dataset(
            str(dest / "transactions"),
            format="parquet", partitioning="hive",
        ).count_rows()
        assert dst_rows == src_rows, f"Row count mismatch: {src_rows} vs {dst_rows}"

        # ── Step 6: Delta report ─────────────────────────────────────────────
        figures_dir    = tmp_path / "figures"
        delta_tbl_path = tmp_path / "delta_table.md"
        os.environ["S3_BUCKET"] = "test-bucket"

        delta_df = delta_report(
            phase="A",
            metrics_dir=metrics_dir,
            figures_dir=figures_dir,
            delta_table_path=delta_tbl_path,
            s3_client=_mock_s3_client(),
        )

        assert delta_tbl_path.exists(), "delta_table.md not written"
        assert (figures_dir / "latency_chart.png").exists()
        assert (figures_dir / "bytes_chart.png").exists()
        assert (figures_dir / "storage_chart.png").exists()
        assert len(delta_df) == 3, f"Expected 3 query rows in delta, got {len(delta_df)}"
