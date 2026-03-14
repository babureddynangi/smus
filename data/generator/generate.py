"""
Module 1: Synthetic transactions data generator.

Generates Parquet files partitioned by year (Hive-style) and writes
them to a local path or directly to Amazon S3.
"""
from __future__ import annotations

import argparse
import time
import uuid
from pathlib import Path
from typing import Iterator

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as pafs

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
SEED = 42
CHUNK_ROWS = 100_000
TARGET_FILE_BYTES = 10 * 1024 * 1024  # ~10 MB per file
BYTES_PER_ROW_ESTIMATE = 100          # compressed Parquet estimate

CATEGORIES = ["retail", "food", "travel", "entertainment", "other"]
STATUSES = ["completed", "failed", "pending"]
COUNTRIES = [
    "US", "GB", "DE", "FR", "CA", "AU", "JP", "IN", "BR", "MX",
    "IT", "ES", "NL", "SE", "NO", "SG", "HK", "ZA", "AE", "PL",
]

SCHEMA = pa.schema([
    pa.field("id",           pa.string()),
    pa.field("ts",           pa.timestamp("us")),
    pa.field("user_id",      pa.int64()),
    pa.field("merchant_id",  pa.int64()),
    pa.field("amount",       pa.float64()),
    pa.field("category",     pa.string()),
    pa.field("country",      pa.string()),
    pa.field("status",       pa.string()),
    pa.field("fraud_flag",   pa.bool_()),
    pa.field("year",         pa.int32()),
    pa.field("month",        pa.int32()),
])


# ---------------------------------------------------------------------------
# Row generation
# ---------------------------------------------------------------------------

def _make_timestamp(rng: np.random.Generator) -> pa.Array:
    """Generate an array of random microsecond timestamps in 2022-2024."""
    from datetime import datetime, timezone
    start_us = int(datetime(2022, 1, 1, tzinfo=timezone.utc).timestamp() * 1_000_000)
    end_us   = int(datetime(2024, 12, 31, tzinfo=timezone.utc).timestamp() * 1_000_000)
    return pa.array(rng.integers(start_us, end_us, size=CHUNK_ROWS), type=pa.int64()).cast(pa.timestamp("us"))


def _generate_chunk(rng: np.random.Generator, chunk_index: int) -> pa.RecordBatch:
    """Generate one chunk of CHUNK_ROWS synthetic transaction rows."""
    import sys
    _self = sys.modules[__name__]
    n = _self.CHUNK_ROWS  # read dynamically so tests can patch it

    from datetime import datetime, timezone
    start_us = int(datetime(2022, 1, 1, tzinfo=timezone.utc).timestamp() * 1_000_000)
    end_us   = int(datetime(2024, 12, 31, tzinfo=timezone.utc).timestamp() * 1_000_000)
    ts_array = pa.array(rng.integers(start_us, end_us, size=n), type=pa.int64()).cast(pa.timestamp("us"))

    ts_list = ts_array.to_pylist()
    years  = pa.array([t.year  for t in ts_list], type=pa.int32())
    months = pa.array([t.month for t in ts_list], type=pa.int32())

    hi = rng.integers(0, 2**63, size=n, dtype=np.int64)
    lo = rng.integers(0, 2**63, size=n, dtype=np.int64)
    ids = pa.array([str(uuid.UUID(int=(int(h) << 64 | int(l)))) for h, l in zip(hi, lo)])

    return pa.record_batch({
        "id":          ids,
        "ts":          ts_array,
        "user_id":     pa.array(rng.integers(1, 1_000_000, size=n), type=pa.int64()),
        "merchant_id": pa.array(rng.integers(1, 50_000,    size=n), type=pa.int64()),
        "amount":      pa.array(np.round(rng.uniform(1.0, 5000.0, size=n), 2), type=pa.float64()),
        "category":    pa.array(rng.choice(CATEGORIES, size=n).tolist()),
        "country":     pa.array(rng.choice(COUNTRIES,  size=n).tolist()),
        "status":      pa.array(rng.choice(STATUSES,   size=n).tolist()),
        "fraud_flag":  pa.array(rng.random(size=n) < 0.02),
        "year":        years,
        "month":       months,
    }, schema=SCHEMA)


def _chunk_iterator(total_rows: int, rng: np.random.Generator) -> Iterator[pa.RecordBatch]:
    """Yield record batches until total_rows are produced."""
    import sys
    _self = sys.modules[__name__]
    produced = 0
    chunk_idx = 0
    while produced < total_rows:
        batch = _generate_chunk(rng, chunk_idx)
        remaining = total_rows - produced
        if remaining < _self.CHUNK_ROWS:
            batch = batch.slice(0, remaining)
        yield batch
        produced += len(batch)
        chunk_idx += 1


# ---------------------------------------------------------------------------
# Filesystem helpers
# ---------------------------------------------------------------------------

def _resolve_filesystem(output_path: str) -> tuple[pafs.FileSystem, str]:
    """Return a (PyArrow filesystem, base_path) pair for local or S3 paths."""
    if output_path.startswith("s3://"):
        fs = pafs.S3FileSystem(region="us-east-1")
        # Strip s3:// prefix for PyArrow
        base = output_path[len("s3://"):]
        return fs, base
    return pafs.LocalFileSystem(), output_path


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def generate(scale_mb: int, output_path: str) -> None:
    """Generate synthetic transactions and write Parquet to output_path.

    Args:
        scale_mb:    Target total size in megabytes.
        output_path: Local directory path or s3://bucket/prefix/.
    """
    rng = np.random.default_rng(SEED)
    total_rows = int((scale_mb * 1024 * 1024) / BYTES_PER_ROW_ESTIMATE)
    max_rows_per_file = max(1, TARGET_FILE_BYTES // BYTES_PER_ROW_ESTIMATE)

    dest = output_path.rstrip("/") + "/baseline/transactions"
    filesystem, base_path = _resolve_filesystem(dest)

    partitioning = ds.partitioning(
        pa.schema([pa.field("year", pa.int32())]),
        flavor="hive",
    )

    print(f"Generating ~{total_rows:,} rows ({scale_mb} MB target) → {dest}")
    t0 = time.monotonic()

    table = pa.Table.from_batches(list(_chunk_iterator(total_rows, rng)), schema=SCHEMA)

    # max_rows_per_group must be <= max_rows_per_file
    write_options = ds.ParquetFileFormat().make_write_options(compression="snappy")
    ds.write_dataset(
        table,
        base_dir=base_path,
        filesystem=filesystem,
        format="parquet",
        partitioning=partitioning,
        existing_data_behavior="overwrite_or_ignore",
        max_rows_per_file=max_rows_per_file,
        max_rows_per_group=min(max_rows_per_file, 1_048_576),
        file_options=write_options,
    )

    elapsed = time.monotonic() - t0

    # Count output files and total bytes
    file_info = list(filesystem.get_file_info(
        pafs.FileSelector(base_path, recursive=True)
    ))
    parquet_files = [f for f in file_info if f.type == pafs.FileType.File and f.path.endswith(".parquet")]
    total_bytes = sum(f.size for f in parquet_files if f.size)

    print(f"Done: {len(parquet_files)} files, {total_bytes / 1024 / 1024:.1f} MB, {elapsed:.1f}s")


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Generate synthetic transactions Parquet dataset")
    parser.add_argument("--scale-mb",    type=int, default=500,   help="Target dataset size in MB")
    parser.add_argument("--output-path", type=str, required=True, help="Local path or s3://bucket/prefix/")
    args = parser.parse_args()
    generate(args.scale_mb, args.output_path)


if __name__ == "__main__":
    main()
