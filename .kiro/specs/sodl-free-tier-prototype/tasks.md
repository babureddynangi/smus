# Implementation Plan: SODL Free-Tier Prototype

## Overview

Implement the six-module SODL pipeline in Python: data generation, DuckDB benchmarking, column frequency analysis, partition recommendation, repartitioning, and delta reporting. All modules use Amazon S3 (free tier) for storage and DuckDB (local) as the query engine.

## Tasks

- [x] 1. Project scaffold and configuration
  - Create directory structure: `data/generator/`, `benchmark/runner/`, `benchmark/queries/`, `benchmark/configs/`, `optimizer/`, `reports/summary_tables/`, `reports/figures/`, `metrics/exports/`, `tests/unit/`, `tests/integration/`
  - Create `benchmark/configs/benchmark_config.yaml` with scale_mb, seed, s3_bucket env var reference, phase query lists, repetition counts, duckdb_threads, duckdb_memory_limit
  - Create `pytest.ini` with testpaths and addopts
  - Create `requirements.txt` with: duckdb, boto3, pandas, pyarrow, faker, matplotlib, pytest, hypothesis, pyyaml, numpy
  - _Requirements: 8.1, 8.2, 9.4_

- [x] 2. Write all 20 SQL query files
  - [x] 2.1 Write Phase A queries q01–q05 in `benchmark/queries/`
    - q01–q05: `WHERE year=2023 AND category IN ('retail','food') AND amount > {threshold}` with thresholds 50, 100, 200, 500, 1000; aggregate by category
    - Each file contains exactly one SELECT statement
    - _Requirements: 7.1, 7.2, 7.6_

  - [x] 2.2 Write Phase A queries q06–q10 in `benchmark/queries/`
    - q06–q10: `WHERE year=2023 AND category='entertainment' AND amount > {threshold}` with varying thresholds; q08–q10 add `AND status='completed'`
    - _Requirements: 7.1, 7.2, 7.6_

  - [x] 2.3 Write Phase B queries q11–q15 in `benchmark/queries/`
    - q11–q15: `WHERE year=2024 AND category='travel' AND country IN ('US','GB') AND ts >= TIMESTAMP '{date}'` with varying date lower bounds
    - _Requirements: 7.1, 7.3, 7.6_

  - [x] 2.4 Write Phase B queries q16–q20 in `benchmark/queries/`
    - q16–q20: `WHERE year=2024 AND category='travel' AND country='US' AND ts >= TIMESTAMP '{date}' AND fraud_flag=false` with varying dates
    - _Requirements: 7.1, 7.3, 7.6_

- [x] 3. Implement Module 1: Data Generator (`data/generator/generate.py`)
  - [x] 3.1 Implement core generation logic
    - Accept `--scale-mb` and `--output-path` CLI arguments
    - Use `numpy.random.default_rng(seed=42)` and `Faker(seed=42)` for all random generation
    - Generate in chunks of 100,000 rows; derive `year` and `month` from `ts`
    - Write to output path using `pyarrow.dataset.write_dataset()` with `partitioning=ds.partitioning(pa.schema([('year', pa.int32())]), flavor='hive')` and computed `max_rows_per_file`
    - Print file count, total MB, elapsed time on completion
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7_

  - [x] 3.2 Write property test: Generator schema conformance
    - **Property 2: Generator schema conformance**
    - **Validates: Requirements 1.5**
    - Generate a small local Parquet file; read back all rows; assert every field satisfies schema constraints

  - [x] 3.3 Write property test: Generator reproducibility
    - **Property 3: Generator reproducibility (round-trip seed)**
    - **Validates: Requirements 1.2, 8.3, 8.4**
    - Run generator twice with same seed and scale; assert identical row counts and first-row values

  - [x] 3.4 Write unit tests for generator
    - Test smoke run at --scale-mb 1 completes without error
    - Test output directory contains year= subdirectories
    - Test file count and total MB are printed to stdout
    - _Requirements: 1.3, 1.6_

- [x] 4. Checkpoint — Verify generator
  - Run `python data/generator/generate.py --scale-mb 10 --output-path /tmp/sodl_test/`
  - Verify year= subdirectories exist and files are ~10 MB each
  - Ensure all tests pass: `pytest tests/ -v`

- [x] 5. Implement Module 2: Benchmark Runner (`benchmark/runner/run_benchmark.py`)
  - [x] 5.1 Implement DuckDB connection and view registration
    - Accept `--phase`, `--run-id`, `--layout` CLI arguments
    - Load `benchmark_config.yaml`; resolve `S3_BUCKET` from environment variable
    - For each query execution: create fresh `duckdb.connect()`, load httpfs, set S3 credentials from env vars, register view with `hive_partitioning=true`
    - _Requirements: 2.1, 2.2, 2.3, 2.8_

  - [x] 5.2 Implement execution timing and CSV output
    - Time each query with `time.monotonic()`; fetch all rows; compute `execution_ms`
    - Write `BenchmarkResult` rows to `metrics/exports/{run_id}_results.csv`
    - Write `run_manifest.json` on completion
    - Print p50/p95 summary per query on completion
    - Handle query failures: log error, continue, do not write partial row
    - _Requirements: 2.4, 2.5, 2.6, 2.11, 2.12, 8.5_

  - [x] 5.3 Implement bytes_read computation via boto3 partition enumeration
    - Parse equality and IN-list predicates for partition columns from SQL WHERE clause using regex
    - Enumerate S3 objects under `{layout}/transactions/` with `list_objects_v2`
    - Filter object keys to those whose Hive path components satisfy all partition predicates
    - Sum `Size` of matching objects; assign to `bytes_read`
    - _Requirements: 2.7_

  - [x] 5.4 Write property test: Benchmark CSV completeness
    - **Property 5: Benchmark CSV completeness**
    - **Validates: Requirements 2.9, 2.10**
    - Use Hypothesis to generate arbitrary (N queries, R repetitions) pairs; mock DuckDB and S3; assert CSV has exactly N×R rows with no null fields

  - [x] 5.5 Write property test: bytes_read computation correctness
    - For any set of mock S3 partition paths and a query predicate, assert bytes_read equals sum of sizes of matching partition files only
    - **Validates: Requirements 2.7**

  - [x] 5.6 Write unit tests for benchmark runner
    - Test CSV row count for a single query, single repetition
    - Test run_manifest.json is written with correct fields
    - Test error handling: missing SQL file logs error and continues
    - _Requirements: 2.5, 2.12, 8.5_

- [ ] 6. Checkpoint — Verify benchmark runner
  - Run smoke test: `python benchmark/runner/run_benchmark.py --phase A --run-id smoke --layout baseline` against local Parquet
  - Verify CSV has correct row count and no null values
  - Ensure all tests pass: `pytest tests/ -v`

- [x] 7. Implement Module 3: Analyser (`optimizer/analyze_logs.py`)
  - [x] 7.1 Implement CSV reading and SQL WHERE clause parsing
    - Read all `*_results.csv` from `metrics/exports/` where `layout == 'baseline'`
    - For each unique `query_id`, load corresponding SQL from `benchmark/queries/`
    - Extract WHERE clause using regex; match column names against known schema columns
    - Compute per-column frequency score; write to `optimizer/column_scores.json`
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5_

  - [x] 7.2 Write property test: Analyser scoring correctness
    - **Property 8: Analyser score non-negativity and completeness**
    - **Validates: Requirements 3.3, 3.4**
    - Use Hypothesis to generate random sets of SQL WHERE clauses with known column names; assert scores match expected counts and are all ≥ 0

  - [x] 7.3 Write unit tests for analyser
    - Test with mock CSV and SQL files; assert correct scores for known predicates
    - Test with empty CSV; assert ValueError is raised
    - _Requirements: 3.1, 10.1_

- [x] 8. Implement Module 4: Recommender (`optimizer/recommend.py`)
  - [x] 8.1 Implement cardinality filtering and top-3 selection
    - Load `optimizer/column_scores.json`
    - Apply hard-coded cardinality map; filter to columns with cardinality in [2, 500]
    - Sort by score descending; select top-3
    - Write `optimizer/recommendation.json`; print recommendation to stdout
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5_

  - [x] 8.2 Write property test: Recommender cardinality filtering
    - **Property 7: Recommender selects only cardinality-valid columns**
    - **Validates: Requirements 4.2, 4.3**
    - Use Hypothesis to generate arbitrary column score dicts; assert output only contains columns with cardinality in [2, 500] and is sorted by score

  - [x] 8.3 Write unit tests for recommender
    - Test with mock scores; assert year/month/category are recommended
    - Test with scores where a high-cardinality column scores highest; assert it is excluded
    - _Requirements: 4.2, 10.2_

- [x] 9. Implement Module 5: Repartitioner (`optimizer/repartition.py`)
  - [x] 9.1 Implement dataset read and repartitioned write
    - Accept `--source` and `--dest` CLI arguments
    - Read source Parquet with `pyarrow.dataset.dataset()` and `partitioning='hive'`
    - Derive `month` column from `ts` if not present
    - Compute `max_rows_per_file` targeting ~32 MB files from sample row size
    - Write to dest with `partition_cols=['year', 'month', 'category']`
    - Print files written, total MB, elapsed time
    - _Requirements: 5.1, 5.2, 5.3, 5.4_

  - [x] 9.2 Implement and verify row count invariant
    - After write, count rows in source and destination using PyArrow
    - Assert counts are equal; raise `AssertionError` with counts if not
    - _Requirements: 5.5_

  - [x] 9.3 Write property test: Repartitioner row count preservation
    - **Property 4: Repartitioner row count preservation**
    - **Validates: Requirements 5.5**
    - Use Hypothesis to generate arbitrary local Parquet datasets; repartition locally; assert row counts match exactly

  - [x] 9.4 Write unit tests for repartitioner
    - Test nested partition directories are created (year=/month=/category=)
    - Test with a dataset containing all category values; assert all appear in output
    - _Requirements: 5.2, 10.3_

- [ ] 10. Checkpoint — Verify optimiser pipeline
  - Run: `python optimizer/analyze_logs.py && python optimizer/recommend.py && python optimizer/repartition.py --source /tmp/sodl_test/baseline/ --dest /tmp/sodl_test/optimised/`
  - Verify `column_scores.json` has year, category, month in top scores
  - Verify `recommendation.json` recommends year/month/category
  - Verify row count: source == destination
  - Ensure all tests pass: `pytest tests/ -v`

- [x] 11. Implement Module 6: Delta Reporter (`reports/delta_report.py`)
  - [x] 11.1 Implement delta computation and Markdown table
    - Load baseline and optimised Phase A CSVs from `metrics/exports/`
    - Compute per-query p50, p95, mean_bytes using pandas groupby and numpy.percentile
    - Compute `latency_delta_pct` and `bytes_delta_pct` per query
    - Write `reports/summary_tables/delta_table.md` as Markdown table
    - Print aggregate summary (overall p50 delta, overall bytes delta) to stdout
    - Print warning if fewer than 7 Phase A queries show positive bytes_delta_pct
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.5, 6.9, 6.10_

  - [x] 11.2 Implement chart generation
  - [x] 11.3 Write property test: Delta computation correctness
  - [x] 11.4 Write unit tests for delta reporter

- [x] 12. Implement integration test
  - [x] 12.1 Write `tests/integration/test_full_pipeline.py`

- [x] 13. Final checkpoint — Full test suite and reproducibility
  - 36/36 tests pass: `pytest tests/ -v`

## Notes

- All tasks are required, including tests and property-based tests
- Each task references specific requirements for traceability
- Checkpoints ensure incremental validation at each pipeline stage
- Property tests use Hypothesis with minimum 100 examples per property
- Unit tests focus on specific examples, edge cases, and error conditions
- The bytes_read measurement uses boto3 partition path enumeration (not DuckDB profiling) for consistency across DuckDB versions
