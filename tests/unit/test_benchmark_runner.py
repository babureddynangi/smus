"""Unit and property-based tests for benchmark/runner/run_benchmark.py."""
from __future__ import annotations

import csv
import json
import os
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from hypothesis import given, settings, HealthCheck
from hypothesis import strategies as st

from benchmark.runner.run_benchmark import (
    BenchmarkResult,
    _key_matches_predicates,
    compute_bytes_read,
    parse_partition_predicates,
    run_benchmark,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_cfg(tmp_path: Path, queries: list[str], repetitions: int = 1) -> dict:
    """Build a minimal config dict pointing at tmp_path for SQL files."""
    return {
        "s3_bucket": "test-bucket",
        "duckdb_threads": 1,
        "duckdb_memory_limit": "512MB",
        "phases": {
            "A": {"queries": queries, "repetitions": repetitions},
            "B": {"queries": [], "repetitions": 1},
        },
    }


def _write_sql(directory: Path, qid: str, sql: str) -> None:
    (directory / f"{qid}.sql").write_text(sql)


def _mock_s3_client(objects: list[dict]) -> MagicMock:
    """Return a mock boto3 S3 client whose paginator yields the given objects."""
    client = MagicMock()
    paginator = MagicMock()
    client.get_paginator.return_value = paginator
    paginator.paginate.return_value = [{"Contents": objects}]
    return client


# ---------------------------------------------------------------------------
# Property 5: Benchmark CSV completeness
# Feature: sodl-free-tier-prototype, Property 5: Benchmark CSV completeness
# ---------------------------------------------------------------------------

@given(
    n_queries=st.integers(min_value=1, max_value=5),
    repetitions=st.integers(min_value=1, max_value=4),
)
@settings(max_examples=6, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_csv_completeness(n_queries: int, repetitions: int) -> None:
    """CSV must have exactly N*R rows with no null fields for any (N, R) pair."""
    query_ids = [f"q{i:02d}" for i in range(1, n_queries + 1)]
    simple_sql = (
        "SELECT 1 AS n FROM (VALUES (1)) t "
        "WHERE year = 2023 AND category = 'retail';"
    )

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()

        for qid in query_ids:
            _write_sql(queries_dir, qid, simple_sql)

        cfg = _make_cfg(tmp_path, query_ids, repetitions)
        s3_mock = _mock_s3_client([])

        def _fake_run_query(sql, cfg_, layout):
            return 42.0, 1

        with (
            patch("benchmark.runner.run_benchmark.QUERIES_DIR", queries_dir),
            patch("benchmark.runner.run_benchmark.METRICS_DIR", metrics_dir),
            patch("benchmark.runner.run_benchmark.run_query", side_effect=_fake_run_query),
        ):
            results = run_benchmark(
                phase="A",
                run_id="test_run",
                layout="baseline",
                cfg=cfg,
                s3_client=s3_mock,
            )

    assert len(results) == n_queries * repetitions, (
        f"Expected {n_queries * repetitions} rows, got {len(results)}"
    )
    for row in results:
        assert row.execution_ms is not None
        assert row.bytes_read is not None
        assert row.rows_returned is not None
        assert row.query_id != ""


# ---------------------------------------------------------------------------
# Property: bytes_read computation correctness
# Feature: sodl-free-tier-prototype, Property 5b: bytes_read computation correctness
# ---------------------------------------------------------------------------

@given(
    year=st.sampled_from(["2022", "2023", "2024"]),
    category=st.sampled_from(["retail", "food", "travel", "entertainment", "other"]),
    extra_categories=st.lists(
        st.sampled_from(["retail", "food", "travel", "entertainment", "other"]),
        min_size=0, max_size=3,
    ),
)
@settings(max_examples=10, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_bytes_read_only_matching_partitions(
    year: str, category: str, extra_categories: list[str]
) -> None:
    """bytes_read must equal sum of sizes of matching partition files only."""
    matching_size = 1000
    non_matching_size = 9999

    # Build a set of S3 objects: some match, some don't
    objects = [
        {
            "Key": f"baseline/transactions/year={year}/category={category}/part-0.parquet",
            "Size": matching_size,
        },
    ]
    # Add non-matching objects for other categories
    for cat in set(extra_categories) - {category}:
        objects.append({
            "Key": f"baseline/transactions/year={year}/category={cat}/part-0.parquet",
            "Size": non_matching_size,
        })
    # Add a non-matching year
    objects.append({
        "Key": "baseline/transactions/year=2099/category=retail/part-0.parquet",
        "Size": non_matching_size,
    })

    predicates = {"year": [year], "category": [category]}
    s3_mock = _mock_s3_client(objects)

    result = compute_bytes_read("test-bucket", "baseline", predicates, s3_client=s3_mock)
    assert result == matching_size, (
        f"Expected {matching_size}, got {result} for year={year}, category={category}"
    )


# ---------------------------------------------------------------------------
# Unit tests
# ---------------------------------------------------------------------------

def test_parse_predicates_equality() -> None:
    """Equality predicates are parsed correctly."""
    sql = "SELECT * FROM t WHERE year = 2023 AND category = 'retail' AND amount > 50;"
    preds = parse_partition_predicates(sql)
    assert preds["year"] == ["2023"]
    assert preds["category"] == ["retail"]
    assert "amount" not in preds


def test_parse_predicates_in_list() -> None:
    """IN-list predicates are parsed correctly."""
    sql = "SELECT * FROM t WHERE year = 2023 AND category IN ('retail', 'food');"
    preds = parse_partition_predicates(sql)
    assert set(preds["category"]) == {"retail", "food"}


def test_key_matches_predicates_true() -> None:
    key = "baseline/transactions/year=2023/category=retail/part-0.parquet"
    assert _key_matches_predicates(key, {"year": ["2023"], "category": ["retail"]})


def test_key_matches_predicates_false() -> None:
    key = "baseline/transactions/year=2023/category=food/part-0.parquet"
    assert not _key_matches_predicates(key, {"year": ["2023"], "category": ["retail"]})


def test_csv_row_count_single_query_single_rep() -> None:
    """Single query, single repetition → exactly 1 CSV row."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()

        _write_sql(queries_dir, "q01", "SELECT 1 WHERE year = 2023 AND category = 'retail';")
        cfg = _make_cfg(tmp_path, ["q01"], repetitions=1)
        s3_mock = _mock_s3_client([])

        with (
            patch("benchmark.runner.run_benchmark.QUERIES_DIR", queries_dir),
            patch("benchmark.runner.run_benchmark.METRICS_DIR", metrics_dir),
            patch("benchmark.runner.run_benchmark.run_query", return_value=(55.0, 3)),
        ):
            results = run_benchmark("A", "run1", "baseline", cfg=cfg, s3_client=s3_mock)

        csv_path = metrics_dir / "run1_results.csv"
        rows = list(csv.DictReader(open(csv_path)))

    assert len(rows) == 1
    assert rows[0]["query_id"] == "q01"
    assert rows[0]["execution_ms"] == "55.0"


def test_manifest_fields_written() -> None:
    """run_manifest.json must contain run_id, timestamp, layout, phase, config_hash."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()

        _write_sql(queries_dir, "q01", "SELECT 1 WHERE year = 2023 AND category = 'retail';")
        cfg = _make_cfg(tmp_path, ["q01"], repetitions=1)
        s3_mock = _mock_s3_client([])

        with (
            patch("benchmark.runner.run_benchmark.QUERIES_DIR", queries_dir),
            patch("benchmark.runner.run_benchmark.METRICS_DIR", metrics_dir),
            patch("benchmark.runner.run_benchmark.run_query", return_value=(10.0, 1)),
        ):
            run_benchmark("A", "run_manifest_test", "baseline", cfg=cfg, s3_client=s3_mock)

        manifest_path = metrics_dir / "run_manifest_test_manifest.json"
        assert manifest_path.exists(), "Manifest file not written"
        manifest = json.loads(manifest_path.read_text())

    for field in ("run_id", "timestamp", "layout", "phase", "config_hash"):
        assert field in manifest, f"Missing field: {field}"
    assert manifest["run_id"] == "run_manifest_test"
    assert manifest["layout"] == "baseline"
    assert manifest["phase"] == "A"


def test_missing_sql_file_skipped() -> None:
    """Missing SQL file is logged and skipped; other queries still run."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        metrics_dir = tmp_path / "metrics"
        metrics_dir.mkdir()

        # Only write q02, not q01
        _write_sql(queries_dir, "q02", "SELECT 1 WHERE year = 2023 AND category = 'retail';")
        cfg = _make_cfg(tmp_path, ["q01", "q02"], repetitions=1)
        s3_mock = _mock_s3_client([])

        with (
            patch("benchmark.runner.run_benchmark.QUERIES_DIR", queries_dir),
            patch("benchmark.runner.run_benchmark.METRICS_DIR", metrics_dir),
            patch("benchmark.runner.run_benchmark.run_query", return_value=(10.0, 1)),
        ):
            results = run_benchmark("A", "run_skip", "baseline", cfg=cfg, s3_client=s3_mock)

    # Only q02 should have a result
    assert len(results) == 1
    assert results[0].query_id == "q02"
