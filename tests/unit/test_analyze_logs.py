"""Unit and property-based tests for optimizer/analyze_logs.py."""
from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pandas as pd
import pytest
from hypothesis import given, settings, HealthCheck
from hypothesis import strategies as st

from optimizer.analyze_logs import (
    KNOWN_COLUMNS,
    _extract_columns_from_where,
    compute_scores,
    analyze,
)


# ---------------------------------------------------------------------------
# Property 8: Analyser score non-negativity and completeness
# Feature: sodl-free-tier-prototype, Property 8: Analyser score non-negativity and completeness
# ---------------------------------------------------------------------------

# Strategy: generate a WHERE clause fragment referencing a random subset of known columns
_col_list = sorted(KNOWN_COLUMNS)


@given(
    cols=st.lists(st.sampled_from(_col_list), min_size=1, max_size=5, unique=True),
    extra_noise=st.text(alphabet="abcdefghijklmnopqrstuvwxyz_ ", max_size=20),
)
@settings(max_examples=15, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_scores_non_negative_and_complete(cols: list[str], extra_noise: str) -> None:
    """Every extracted column must appear in scores with score >= 1; no negatives."""
    where_body = " AND ".join(f"{col} = 'x'" for col in cols)
    sql = f"SELECT 1 FROM t WHERE {where_body} AND {extra_noise or 'amount > 0'};"

    found = _extract_columns_from_where(sql)
    # All found columns must be known
    for col in found:
        assert col in KNOWN_COLUMNS, f"Unknown column extracted: {col}"

    # Build a minimal CSV + SQL setup and run compute_scores
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()

        (queries_dir / "q01.sql").write_text(sql)

        csv_path = metrics_dir / "run_results.csv"
        pd.DataFrame([{
            "query_id": "q01", "run_id": "r1", "repetition": 1,
            "layout": "baseline", "execution_ms": 10.0,
            "bytes_read": 100, "rows_returned": 1, "timestamp": "2024-01-01T00:00:00Z",
        }]).to_csv(csv_path, index=False)

        scores = compute_scores([csv_path], queries_dir=queries_dir)

    for col, score in scores.items():
        assert score >= 0, f"Negative score for {col}: {score}"

    # Every column we put in the WHERE clause should be scored
    for col in cols:
        if col in KNOWN_COLUMNS:
            assert col in scores, f"Column {col} missing from scores"
            assert scores[col] >= 1


# ---------------------------------------------------------------------------
# Unit tests
# ---------------------------------------------------------------------------

def test_extract_columns_equality() -> None:
    sql = "SELECT * FROM t WHERE year = 2023 AND category = 'retail' AND amount > 50;"
    cols = _extract_columns_from_where(sql)
    assert "year" in cols
    assert "category" in cols
    assert "amount" in cols


def test_extract_columns_in_list() -> None:
    sql = "SELECT * FROM t WHERE category IN ('retail', 'food') AND country IN ('US', 'GB');"
    cols = _extract_columns_from_where(sql)
    assert "category" in cols
    assert "country" in cols


def test_extract_columns_no_where() -> None:
    sql = "SELECT COUNT(*) FROM t;"
    assert _extract_columns_from_where(sql) == []


def test_compute_scores_correct_counts() -> None:
    """Scores reflect how many queries reference each column."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()

        # q01 references year + category; q02 references year only
        (queries_dir / "q01.sql").write_text(
            "SELECT 1 FROM t WHERE year = 2023 AND category = 'retail';"
        )
        (queries_dir / "q02.sql").write_text(
            "SELECT 1 FROM t WHERE year = 2023 AND amount > 100;"
        )

        rows = [
            {"query_id": "q01", "layout": "baseline", "run_id": "r", "repetition": 1,
             "execution_ms": 1, "bytes_read": 1, "rows_returned": 1, "timestamp": "t"},
            {"query_id": "q02", "layout": "baseline", "run_id": "r", "repetition": 1,
             "execution_ms": 1, "bytes_read": 1, "rows_returned": 1, "timestamp": "t"},
        ]
        csv_path = metrics_dir / "run_results.csv"
        pd.DataFrame(rows).to_csv(csv_path, index=False)

        scores = compute_scores([csv_path], queries_dir=queries_dir)

    assert scores["year"] == 2
    assert scores["category"] == 1
    assert scores["amount"] == 1


def test_empty_csv_raises_value_error() -> None:
    """compute_scores must raise ValueError when no baseline rows exist."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()

        csv_path = metrics_dir / "run_results.csv"
        pd.DataFrame([{
            "query_id": "q01", "layout": "optimised", "run_id": "r", "repetition": 1,
            "execution_ms": 1, "bytes_read": 1, "rows_returned": 1, "timestamp": "t",
        }]).to_csv(csv_path, index=False)

        with pytest.raises(ValueError, match="No baseline results"):
            compute_scores([csv_path], queries_dir=queries_dir)


def test_analyze_writes_json() -> None:
    """analyze() must write column_scores.json to the output path."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()
        output_path = tmp_path / "column_scores.json"

        (queries_dir / "q01.sql").write_text(
            "SELECT 1 FROM t WHERE year = 2023 AND category = 'retail';"
        )
        pd.DataFrame([{
            "query_id": "q01", "layout": "baseline", "run_id": "r", "repetition": 1,
            "execution_ms": 1, "bytes_read": 1, "rows_returned": 1, "timestamp": "t",
        }]).to_csv(metrics_dir / "run_results.csv", index=False)

        analyze(metrics_dir=metrics_dir, queries_dir=queries_dir, output_path=output_path)

        assert output_path.exists()
        data = json.loads(output_path.read_text())
        assert "year" in data
        assert "category" in data
