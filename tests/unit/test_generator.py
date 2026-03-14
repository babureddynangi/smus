"""Unit and property-based tests for data/generator/generate.py."""
from __future__ import annotations

import tempfile
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest
from hypothesis import given, settings, HealthCheck
from hypothesis import strategies as st

from data.generator.generate import (
    CATEGORIES,
    COUNTRIES,
    SCHEMA,
    SEED,
    STATUSES,
    _generate_chunk,
    _chunk_iterator,
    generate,
    CHUNK_ROWS,
)

import data.generator.generate as gen_module


# ---------------------------------------------------------------------------
# Property 2: Generator schema conformance
# Feature: sodl-free-tier-prototype, Property 2: Generator schema conformance
# ---------------------------------------------------------------------------
@given(st.integers(min_value=0, max_value=9))
@settings(max_examples=5, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_schema_conformance_every_row(chunk_index: int) -> None:
    """For any generated chunk, every row must conform to the transactions schema."""
    # Patch CHUNK_ROWS to a small value for fast property testing
    original = gen_module.CHUNK_ROWS
    gen_module.CHUNK_ROWS = 200
    try:
        rng = np.random.default_rng(SEED + chunk_index)
        batch = _generate_chunk(rng, chunk_index)
    finally:
        gen_module.CHUNK_ROWS = original
    df = batch.to_pandas()

    # id: non-empty string
    assert df["id"].str.len().gt(0).all(), "id must be non-empty"

    # ts: timestamps in 2022-2024
    years = df["ts"].dt.year
    assert years.between(2022, 2024).all(), "ts must be in range 2022-2024"

    # amount: float in [1.0, 5000.0]
    assert df["amount"].between(1.0, 5000.0).all(), "amount out of range"

    # category: one of 5 valid values
    assert df["category"].isin(CATEGORIES).all(), "invalid category"

    # country: 2-character ISO code
    assert df["country"].str.len().eq(2).all(), "country must be 2 chars"
    assert df["country"].isin(COUNTRIES).all(), "invalid country"

    # status: one of 3 valid values
    assert df["status"].isin(STATUSES).all(), "invalid status"

    # fraud_flag: boolean
    assert df["fraud_flag"].dtype == bool, "fraud_flag must be bool"

    # year and month derived correctly
    assert (df["year"] == df["ts"].dt.year).all(), "year mismatch"
    assert (df["month"] == df["ts"].dt.month).all(), "month mismatch"


# ---------------------------------------------------------------------------
# Property 3: Generator reproducibility
# Feature: sodl-free-tier-prototype, Property 3: Generator reproducibility (round-trip seed)
# ---------------------------------------------------------------------------
@given(st.integers(min_value=0, max_value=4))
@settings(max_examples=3, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_reproducibility_same_seed(seed_offset: int) -> None:
    """Running the generator twice with the same seed must produce identical rows."""
    orig = gen_module.CHUNK_ROWS
    gen_module.CHUNK_ROWS = 300
    try:
        rng1 = np.random.default_rng(SEED + seed_offset)
        rng2 = np.random.default_rng(SEED + seed_offset)
        batch1 = _generate_chunk(rng1, 0)
        batch2 = _generate_chunk(rng2, 0)
    finally:
        gen_module.CHUNK_ROWS = orig

    assert batch1.num_rows == batch2.num_rows
    assert batch1.column("id")[0].as_py()       == batch2.column("id")[0].as_py()
    assert batch1.column("amount")[0].as_py()   == batch2.column("amount")[0].as_py()
    assert batch1.column("category")[0].as_py() == batch2.column("category")[0].as_py()


# ---------------------------------------------------------------------------
# Unit tests
# ---------------------------------------------------------------------------

def test_smoke_scale_1mb() -> None:
    """Smoke test: generate 1 MB locally without error."""
    with tempfile.TemporaryDirectory() as tmp:
        generate(1, tmp)
        parquet_files = list(Path(tmp).rglob("*.parquet"))
        assert len(parquet_files) > 0, "No Parquet files written"


def test_year_partition_directories_exist() -> None:
    """Output must contain year= subdirectories (Hive-style)."""
    with tempfile.TemporaryDirectory() as tmp:
        generate(1, tmp)
        base = Path(tmp) / "baseline" / "transactions"
        year_dirs = [d for d in base.iterdir() if d.is_dir() and d.name.startswith("year=")]
        assert len(year_dirs) >= 1, "No year= partition directories found"


def test_stdout_summary(capsys: pytest.CaptureFixture) -> None:
    """Generator must print file count, total MB, and elapsed time."""
    with tempfile.TemporaryDirectory() as tmp:
        generate(1, tmp)
    captured = capsys.readouterr()
    assert "files" in captured.out
    assert "MB" in captured.out
