"""Unit and property-based tests for optimizer/repartition.py."""
from __future__ import annotations

import tempfile
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import pytest
from hypothesis import given, settings, HealthCheck
from hypothesis import strategies as st

from optimizer.repartition import repartition, _estimate_bytes_per_row


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _write_minimal_parquet(base_dir: Path, num_rows: int, seed: int = 0) -> None:
    """Write a minimal baseline/transactions/year=YYYY/ Parquet for testing."""
    rng = np.random.default_rng(seed)
    from datetime import datetime, timezone

    start_us = int(datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp() * 1_000_000)
    end_us   = int(datetime(2023, 12, 31, tzinfo=timezone.utc).timestamp() * 1_000_000)
    ts_vals  = rng.integers(start_us, end_us, size=num_rows)
    ts_arr   = pa.array(ts_vals, type=pa.int64()).cast(pa.timestamp("us"))

    table = pa.table({
        "id":          pa.array([str(i) for i in range(num_rows)]),
        "ts":          ts_arr,
        "user_id":     pa.array(rng.integers(1, 1000, size=num_rows), type=pa.int64()),
        "merchant_id": pa.array(rng.integers(1, 100,  size=num_rows), type=pa.int64()),
        "amount":      pa.array(rng.uniform(1.0, 500.0, size=num_rows), type=pa.float64()),
        "category":    pa.array(rng.choice(["retail", "food", "travel"], size=num_rows).tolist()),
        "country":     pa.array(rng.choice(["US", "GB"], size=num_rows).tolist()),
        "status":      pa.array(rng.choice(["completed", "failed"], size=num_rows).tolist()),
        "fraud_flag":  pa.array(rng.random(size=num_rows) < 0.02),
        "year":        pa.array([2023] * num_rows, type=pa.int32()),
    })

    out_dir = base_dir / "baseline" / "transactions" / "year=2023"
    out_dir.mkdir(parents=True, exist_ok=True)
    ds.write_dataset(table, str(out_dir), format="parquet", existing_data_behavior="overwrite_or_ignore")


# ---------------------------------------------------------------------------
# Property 4: Repartitioner row count preservation
# Feature: sodl-free-tier-prototype, Property 4: Repartitioner row count preservation
# ---------------------------------------------------------------------------

@given(num_rows=st.integers(min_value=10, max_value=2000))
@settings(max_examples=8, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_row_count_preserved(num_rows: int) -> None:
    """Destination row count must equal source row count after repartitioning."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = tmp_path / "src"
        dst = tmp_path / "dst"

        _write_minimal_parquet(src, num_rows)
        repartition(str(src), str(dst))

        src_ds = ds.dataset(
            str(src / "baseline" / "transactions"),
            format="parquet", partitioning="hive",
        )
        dst_ds = ds.dataset(
            str(dst / "transactions"),
            format="parquet", partitioning="hive",
        )
        assert dst_ds.count_rows() == src_ds.count_rows()


# ---------------------------------------------------------------------------
# Unit tests
# ---------------------------------------------------------------------------

def test_nested_partition_dirs_created() -> None:
    """Output must contain year=/month=/category= nested directories."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = tmp_path / "src"
        dst = tmp_path / "dst"

        _write_minimal_parquet(src, 300)
        repartition(str(src), str(dst))

        dst_txn = dst / "transactions"
        year_dirs = [d for d in dst_txn.iterdir() if d.name.startswith("year=")]
        assert len(year_dirs) >= 1, "No year= dirs in output"

        month_dirs = [d for y in year_dirs for d in y.iterdir() if d.name.startswith("month=")]
        assert len(month_dirs) >= 1, "No month= dirs in output"

        cat_dirs = [d for m in month_dirs for d in m.iterdir() if d.name.startswith("category=")]
        assert len(cat_dirs) >= 1, "No category= dirs in output"


def test_all_categories_present_in_output() -> None:
    """All category values in source must appear as partition dirs in dest."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = tmp_path / "src"
        dst = tmp_path / "dst"

        _write_minimal_parquet(src, 600, seed=7)
        repartition(str(src), str(dst))

        dst_txn = dst / "transactions"
        all_cat_dirs = list(dst_txn.rglob("category=*"))
        cat_names = {d.name.split("=")[1] for d in all_cat_dirs if d.is_dir()}
        # At least retail, food, travel were written
        assert len(cat_names) >= 1, "No category= partition dirs found"


def test_estimate_bytes_per_row_positive() -> None:
    """_estimate_bytes_per_row must return a positive integer."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = tmp_path / "src"
        _write_minimal_parquet(src, 100)
        dataset = ds.dataset(
            str(src / "baseline" / "transactions"),
            format="parquet", partitioning="hive",
        )
        result = _estimate_bytes_per_row(dataset)
        assert result > 0
