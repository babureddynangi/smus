"""Unit and property-based tests for reports/delta_report.py."""
from __future__ import annotations

import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
from hypothesis import given, settings, HealthCheck
from hypothesis import strategies as st

from reports.delta_report import (
    compute_deltas,
    delta_report,
    generate_charts,
    write_markdown_table,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_results_df(
    layout: str,
    query_ids: list[str],
    execution_ms: float,
    bytes_read: int,
    repetitions: int = 3,
) -> pd.DataFrame:
    rows = []
    for qid in query_ids:
        for rep in range(1, repetitions + 1):
            rows.append({
                "query_id": qid, "run_id": f"{layout}_A", "repetition": rep,
                "layout": layout, "execution_ms": execution_ms,
                "bytes_read": bytes_read, "rows_returned": 1,
                "timestamp": "2024-01-01T00:00:00Z",
            })
    return pd.DataFrame(rows)


def _write_csv(directory: Path, layout: str, query_ids: list[str],
               execution_ms: float, bytes_read: int) -> Path:
    df = _make_results_df(layout, query_ids, execution_ms, bytes_read)
    path = directory / f"{layout}_A_results.csv"
    df.to_csv(path, index=False)
    return path


# ---------------------------------------------------------------------------
# Property 9: Delta reporter bytes_delta_pct direction
# Feature: sodl-free-tier-prototype, Property 9: Delta reporter bytes_delta_pct direction
# ---------------------------------------------------------------------------

@given(
    baseline_p50=st.floats(min_value=10.0, max_value=5000.0, allow_nan=False),
    opt_p50=st.floats(min_value=1.0,  max_value=4999.0, allow_nan=False),
    baseline_bytes=st.floats(min_value=1e6, max_value=1e9, allow_nan=False),
    opt_bytes=st.floats(min_value=1.0, max_value=1e9,   allow_nan=False),
)
@settings(max_examples=20, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_delta_pct_formula_and_direction(
    baseline_p50: float, opt_p50: float,
    baseline_bytes: float, opt_bytes: float,
) -> None:
    """delta_pct formula is correct and direction is positive when baseline > optimised."""
    # Build minimal DataFrames with 3 identical repetitions so percentile is exact
    qids = ["q01"]
    base_df = _make_results_df("baseline",  qids, baseline_p50,  int(baseline_bytes))
    opt_df  = _make_results_df("optimised", qids, opt_p50,       int(opt_bytes))

    delta_df = compute_deltas(base_df, opt_df)
    row = delta_df.iloc[0]

    expected_lat   = (baseline_p50  - opt_p50)   / baseline_p50  * 100
    expected_bytes = (baseline_bytes - opt_bytes) / baseline_bytes * 100

    assert abs(row["latency_delta_pct"] - expected_lat)   < 0.01
    assert abs(row["bytes_delta_pct"]   - expected_bytes) < 0.01

    # Direction: positive delta means baseline > optimised (improvement)
    if baseline_p50 > opt_p50:
        assert row["latency_delta_pct"] > 0
    if baseline_bytes > opt_bytes:
        assert row["bytes_delta_pct"] > 0


# ---------------------------------------------------------------------------
# Unit tests
# ---------------------------------------------------------------------------

def test_delta_table_md_created_with_correct_columns() -> None:
    """delta_table.md must be created with all required column headers."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        qids = ["q01", "q02"]
        base_df = _make_results_df("baseline",  qids, 200.0, 1_000_000)
        opt_df  = _make_results_df("optimised", qids, 150.0,   500_000)
        delta_df = compute_deltas(base_df, opt_df)

        out = tmp_path / "delta_table.md"
        write_markdown_table(delta_df, out)

        assert out.exists()
        content = out.read_text()
        for col in ("query_id", "baseline_p50_ms", "opt_p50_ms",
                    "latency_delta_pct", "baseline_bytes_mb", "opt_bytes_mb", "bytes_delta_pct"):
            assert col in content, f"Missing column header: {col}"


def test_negative_delta_when_optimised_worse() -> None:
    """When optimised is slower/larger than baseline, delta_pct must be negative."""
    qids = ["q01"]
    base_df = _make_results_df("baseline",  qids, 100.0, 500_000)
    opt_df  = _make_results_df("optimised", qids, 200.0, 800_000)  # worse
    delta_df = compute_deltas(base_df, opt_df)

    assert delta_df.iloc[0]["latency_delta_pct"] < 0
    assert delta_df.iloc[0]["bytes_delta_pct"]   < 0


def test_chart_files_created() -> None:
    """All three chart PNGs must be written to figures_dir."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        qids = ["q01", "q02"]
        base_df = _make_results_df("baseline",  qids, 200.0, 1_000_000)
        opt_df  = _make_results_df("optimised", qids, 150.0,   500_000)
        delta_df = compute_deltas(base_df, opt_df)

        generate_charts(delta_df, 100.0, 60.0, figures_dir=tmp_path)

        assert (tmp_path / "latency_chart.png").exists()
        assert (tmp_path / "bytes_chart.png").exists()
        assert (tmp_path / "storage_chart.png").exists()


def test_delta_report_end_to_end() -> None:
    """delta_report() must produce delta_table.md and three chart PNGs."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        metrics_dir = tmp_path / "metrics"
        figures_dir = tmp_path / "figures"
        tables_dir  = tmp_path / "tables"
        metrics_dir.mkdir()

        qids = [f"q{i:02d}" for i in range(1, 6)]
        _write_csv(metrics_dir, "baseline",  qids, 300.0, 2_000_000)
        _write_csv(metrics_dir, "optimised", qids, 200.0,   800_000)

        # Mock S3 client so storage lookup doesn't hit real AWS
        s3_mock = MagicMock()
        paginator = MagicMock()
        s3_mock.get_paginator.return_value = paginator
        paginator.paginate.return_value = [{"Contents": [{"Size": 1024 * 1024}]}]

        import os
        os.environ["S3_BUCKET"] = "test-bucket"

        delta_df = delta_report(
            phase="A",
            metrics_dir=metrics_dir,
            figures_dir=figures_dir,
            delta_table_path=tables_dir / "delta_table.md",
            s3_client=s3_mock,
        )

        assert (tables_dir / "delta_table.md").exists()
        assert (figures_dir / "latency_chart.png").exists()
        assert (figures_dir / "bytes_chart.png").exists()
        assert (figures_dir / "storage_chart.png").exists()
        assert len(delta_df) == len(qids)
