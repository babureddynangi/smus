"""
Module 5: Repartitioner.

Reads the baseline Parquet dataset and rewrites it under a finer
year/month/category partition scheme to the destination path.

Usage:
    python repartition.py --source s3://bucket/baseline/ --dest s3://bucket/optimised/
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.fs as pafs

TARGET_FILE_BYTES = 32 * 1024 * 1024   # ~32 MB per output file
SAMPLE_ROWS = 1_000                     # rows used to estimate bytes-per-row


def _resolve_filesystem(path: str) -> tuple[pafs.FileSystem, str]:
    """Return (PyArrow filesystem, base_path) for local or S3 paths.

    Args:
        path: Local directory path or s3://bucket/prefix/.

    Returns:
        Tuple of (filesystem, base_path string without scheme).
    """
    if path.startswith("s3://"):
        fs = pafs.S3FileSystem(region="us-east-1")
        return fs, path[len("s3://"):]
    return pafs.LocalFileSystem(), path


def _estimate_bytes_per_row(dataset: ds.Dataset) -> int:
    """Estimate uncompressed bytes per row from a small sample.

    Args:
        dataset: PyArrow dataset to sample from.

    Returns:
        Estimated bytes per row (minimum 50 to avoid division issues).
    """
    sample = dataset.head(SAMPLE_ROWS)
    if sample.num_rows == 0:
        return 200
    nbytes = sample.nbytes
    return max(50, nbytes // sample.num_rows)


def repartition(source: str, dest: str) -> None:
    """Read source Parquet and write to dest with year/month/category partitioning.

    Args:
        source: Source path (local or s3://) containing baseline Parquet.
        dest:   Destination path (local or s3://) for optimised Parquet.

    Raises:
        AssertionError: If row counts in source and destination do not match.
    """
    src_fs, src_base = _resolve_filesystem(source.rstrip("/") + "/baseline/transactions")
    dst_fs, dst_base = _resolve_filesystem(dest.rstrip("/") + "/transactions")

    print(f"Reading source: {source}")
    src_dataset = ds.dataset(src_base, filesystem=src_fs, format="parquet", partitioning="hive")
    source_rows = src_dataset.count_rows()
    print(f"Source rows: {source_rows:,}")

    # Derive month from ts if not already a column
    schema = src_dataset.schema
    needs_month = "month" not in schema.names

    bytes_per_row = _estimate_bytes_per_row(src_dataset)
    max_rows_per_file = max(1, TARGET_FILE_BYTES // bytes_per_row)
    print(f"Estimated {bytes_per_row} bytes/row → max_rows_per_file={max_rows_per_file:,}")

    partitioning = ds.partitioning(
        pa.schema([
            pa.field("year",     pa.int32()),
            pa.field("month",    pa.int32()),
            pa.field("category", pa.string()),
        ]),
        flavor="hive",
    )

    t0 = time.monotonic()

    if needs_month:
        # Read in batches, add month column, write
        batches = []
        for batch in src_dataset.to_batches():
            ts_col = batch.column("ts")
            month_vals = pa.array(
                [t.as_py().month if t.as_py() is not None else None for t in ts_col],
                type=pa.int32(),
            )
            batch = batch.append_column(pa.field("month", pa.int32()), month_vals)
            batches.append(batch)
        table = pa.Table.from_batches(batches)
    else:
        table = src_dataset.to_table()

    ds.write_dataset(
        table,
        base_dir=dst_base,
        filesystem=dst_fs,
        format="parquet",
        partitioning=partitioning,
        existing_data_behavior="overwrite_or_ignore",
        max_rows_per_file=max_rows_per_file,
        max_rows_per_group=min(max_rows_per_file, 1_048_576),
    )

    elapsed = time.monotonic() - t0

    # Verify row count invariant
    dst_dataset = ds.dataset(dst_base, filesystem=dst_fs, format="parquet", partitioning="hive")
    dest_rows = dst_dataset.count_rows()

    assert dest_rows == source_rows, (
        f"Row count mismatch: source={source_rows:,}, dest={dest_rows:,}"
    )

    # Count output files and total bytes
    file_info = list(dst_fs.get_file_info(pafs.FileSelector(dst_base, recursive=True)))
    parquet_files = [f for f in file_info if f.type == pafs.FileType.File and f.path.endswith(".parquet")]
    total_bytes = sum(f.size for f in parquet_files if f.size)

    print(
        f"Done: {len(parquet_files)} files, "
        f"{total_bytes / 1024 / 1024:.1f} MB, "
        f"{elapsed:.1f}s — row count verified ({dest_rows:,})"
    )


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Repartition baseline Parquet to optimised layout")
    parser.add_argument("--source", required=True, help="Source path (local or s3://bucket/prefix/)")
    parser.add_argument("--dest",   required=True, help="Destination path (local or s3://bucket/prefix/)")
    args = parser.parse_args()
    repartition(args.source, args.dest)


if __name__ == "__main__":
    main()
