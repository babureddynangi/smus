# Requirements Document

## Introduction

The SODL Free-Tier Prototype is a self-optimising data lake experiment that validates two performance claims using only AWS Free Tier services and local open-source tooling. The system generates a synthetic financial transactions dataset, stores it in Amazon S3 as Parquet files, benchmarks query performance using DuckDB against a baseline partition layout, applies a workload-aware partition optimiser, repartitions the data, and re-benchmarks to measure improvement. The experiment validates:

- **Claim A**: Median query latency reduces after workload-aware repartition.
- **Claim B**: DuckDB bytes_read reduces after repartition (partition pruning effect).

The entire experiment runs at $0 cost using Amazon S3 (5 GB free tier), DuckDB (local, open-source), and Python 3.10+. No Athena, Glue crawlers, SageMaker, or Redshift are used.

## Glossary

- **Generator**: The Python script (`generate.py`) that produces synthetic Parquet data and uploads it to S3.
- **Benchmark_Runner**: The Python script (`run_benchmark.py`) that executes SQL queries via DuckDB and records metrics.
- **Analyser**: The Python script (`analyze_logs.py`) that reads benchmark CSVs and scores predicate columns.
- **Recommender**: The Python script (`recommend.py`) that selects the optimal partition key from column scores.
- **Repartitioner**: The Python script (`repartition.py`) that rewrites the dataset under the recommended partition scheme.
- **Delta_Reporter**: The Python script (`delta_report.py`) that computes deltas and generates charts and tables.
- **DuckDB**: Local open-source query engine with httpfs extension for reading Parquet files directly from S3.
- **Baseline_Layout**: Parquet dataset partitioned by `year=` only (Hive-style), with ~10 MB target file size.
- **Optimised_Layout**: Parquet dataset partitioned by `year=/month=/category=` (Hive-style nested), with ~32 MB target file size.
- **Phase_A**: Benchmark queries q01–q10 using stable predicates on year, category, and amount.
- **Phase_B**: Benchmark queries q11–q20 using drifted predicates on year=2024, category=travel, country, and date range.
- **bytes_read**: Sum of S3 object sizes for Parquet files in partition directories accessed by a query, computed via boto3.
- **execution_ms**: Wall-clock time in milliseconds from query submission to last row fetched, measured with `time.monotonic()`.
- **p50_latency**: Median execution_ms across repetitions for a given query.
- **p95_latency**: 95th percentile execution_ms across repetitions for a given query.
- **run_id**: A string identifier for a benchmark run, used to name output CSV files.
- **S3_BUCKET**: Environment variable holding the S3 bucket name; never hardcoded.

---

## Requirements

### Requirement 1: Synthetic Data Generation

**User Story:** As a researcher, I want to generate a reproducible synthetic transactions dataset and upload it to S3, so that I have a controlled baseline for benchmarking.

#### Acceptance Criteria

1. WHEN the Generator is invoked with `--scale-mb` and `--output-path` arguments, THE Generator SHALL produce Parquet files totalling approximately the specified scale in megabytes.
2. THE Generator SHALL use seed 42 for all random data generation to ensure reproducibility.
3. THE Generator SHALL write Parquet files to the output path partitioned by `year=` using Hive-style directory naming.
4. THE Generator SHALL target a file size of approximately 10 MB per file using `max_rows_per_file` in PyArrow's `write_to_dataset`.
5. THE Generator SHALL produce records conforming to the schema: `id` (string), `ts` (timestamp, range 2022–2024), `user_id` (integer), `merchant_id` (integer), `amount` (float, 1.0–5000.0), `category` (one of: retail, food, travel, entertainment, other), `country` (ISO alpha-2, top 20 countries), `status` (one of: completed, failed, pending), `fraud_flag` (boolean, approximately 2% true rate).
6. WHEN the Generator completes, THE Generator SHALL print the file count, total megabytes written, and elapsed time.
7. IF the output path begins with `s3://`, THEN THE Generator SHALL write directly to Amazon S3 using PyArrow's S3 filesystem support.
8. WHEN invoked with `--scale-mb 50`, THE Generator SHALL complete within 60 seconds.

---

### Requirement 2: DuckDB Benchmark Runner

**User Story:** As a researcher, I want to execute SQL queries against both the baseline and optimised S3 layouts using DuckDB, so that I can collect consistent execution_ms and bytes_read metrics for comparison.

#### Acceptance Criteria

1. WHEN the Benchmark_Runner is invoked with `--phase`, `--run-id`, and `--layout` arguments, THE Benchmark_Runner SHALL execute all queries in the specified phase against the specified layout.
2. THE Benchmark_Runner SHALL load query SQL from `benchmark/queries/{query_id}.sql` files.
3. THE Benchmark_Runner SHALL load configuration from `benchmark/configs/benchmark_config.yaml`, including repetition count and S3 bucket name.
4. FOR each query execution, THE Benchmark_Runner SHALL record: `query_id`, `run_id`, `repetition`, `layout`, `execution_ms`, `bytes_read`, `rows_returned`, and `timestamp`.
5. THE Benchmark_Runner SHALL write all results to `metrics/exports/{run_id}_results.csv`.
6. THE Benchmark_Runner SHALL compute `execution_ms` using `time.monotonic()` from query submission to last row fetched.
7. THE Benchmark_Runner SHALL compute `bytes_read` as the sum of S3 object sizes for Parquet files in partition directories that match the query's WHERE clause predicates, using boto3 `list_objects_v2`.
8. THE Benchmark_Runner SHALL read S3 credentials exclusively from environment variables or `~/.aws/credentials`; credentials SHALL NOT be hardcoded.
9. WHEN Phase A completes with 10 queries and 5 repetitions, THE Benchmark_Runner SHALL produce a CSV with exactly 50 rows.
10. WHEN Phase B completes with 10 queries and 3 repetitions, THE Benchmark_Runner SHALL produce a CSV with exactly 30 rows.
11. WHEN a run completes, THE Benchmark_Runner SHALL print a p50/p95 summary per query to stdout.
12. IF a query execution fails, THEN THE Benchmark_Runner SHALL log the error and continue with the next repetition.

---

### Requirement 3: Column Frequency Analyser

**User Story:** As a researcher, I want to analyse baseline benchmark logs to identify which columns are most frequently used as query predicates, so that the partition recommender has accurate input.

#### Acceptance Criteria

1. WHEN the Analyser is invoked, THE Analyser SHALL read all CSV files from `metrics/exports/` that correspond to baseline runs.
2. THE Analyser SHALL load the corresponding SQL files from `benchmark/queries/` for each query in the baseline runs.
3. THE Analyser SHALL parse the WHERE clause of each SQL file to extract column names used as filter predicates.
4. THE Analyser SHALL compute a score for each column equal to the count of queries that filter on that column.
5. WHEN analysis is complete, THE Analyser SHALL write the column scores to `optimizer/column_scores.json`.

---

### Requirement 4: Partition Key Recommender

**User Story:** As a researcher, I want the system to recommend an optimal partition key based on column scores and cardinality constraints, so that the repartitioned layout aligns with the query workload.

#### Acceptance Criteria

1. WHEN the Recommender is invoked, THE Recommender SHALL load `optimizer/column_scores.json`.
2. THE Recommender SHALL filter columns to those with cardinality between 2 and 500, using the following hard-coded cardinality hints: `year=3`, `month=12`, `category=5`, `country=20`, `status=3`, `fraud_flag=2`.
3. THE Recommender SHALL select the top-3 scoring columns that pass the cardinality filter as the recommended partition key.
4. WHEN recommendation is complete, THE Recommender SHALL write the result to `optimizer/recommendation.json`.
5. WHEN recommendation is complete, THE Recommender SHALL print the recommended partition key to stdout.

---

### Requirement 5: Dataset Repartitioner

**User Story:** As a researcher, I want to rewrite the baseline dataset under the recommended partition scheme, so that the optimised layout can be benchmarked.

#### Acceptance Criteria

1. WHEN the Repartitioner is invoked with `--source` and `--dest` arguments, THE Repartitioner SHALL read all Parquet files from the source S3 path using PyArrow `ParquetDataset`.
2. THE Repartitioner SHALL write the dataset to the destination S3 path partitioned by `year`, `month`, and `category` using Hive-style directory naming.
3. THE Repartitioner SHALL target a file size of approximately 32 MB per file by computing `max_rows_per_file` accordingly.
4. WHEN repartitioning is complete, THE Repartitioner SHALL print the number of files written, total megabytes written, and elapsed time.
5. WHEN repartitioning is complete, THE total row count in the destination SHALL equal the total row count in the source.

---

### Requirement 6: Delta Reporter

**User Story:** As a researcher, I want to compare baseline and optimised benchmark results and generate charts and a summary table, so that I can include evidence of improvement in the paper.

#### Acceptance Criteria

1. WHEN the Delta_Reporter is invoked, THE Delta_Reporter SHALL load the baseline Phase A CSV and the optimised Phase A CSV from `metrics/exports/`.
2. THE Delta_Reporter SHALL compute per-query `p50_latency`, `p95_latency`, and `mean_bytes_read` for both layouts.
3. THE Delta_Reporter SHALL compute `latency_delta_pct` as `(baseline_p50 − opt_p50) / baseline_p50 × 100` for each query.
4. THE Delta_Reporter SHALL compute `bytes_delta_pct` as `(baseline_bytes − opt_bytes) / baseline_bytes × 100` for each query.
5. THE Delta_Reporter SHALL write a Markdown summary table to `reports/summary_tables/delta_table.md`.
6. THE Delta_Reporter SHALL generate a grouped bar chart of p50 latency (baseline vs. optimised, one pair per query) and save it to `reports/figures/latency_chart.png`.
7. THE Delta_Reporter SHALL generate a grouped bar chart of mean bytes_read in MB (baseline vs. optimised, one pair per query) and save it to `reports/figures/bytes_chart.png`.
8. THE Delta_Reporter SHALL generate a bar chart of total S3 storage for the baseline prefix vs. the optimised prefix and save it to `reports/figures/storage_chart.png`.
9. WHEN reporting is complete, THE Delta_Reporter SHALL print an aggregate summary including overall p50 latency delta and overall bytes delta to stdout.
10. WHEN Phase A results are loaded, THE Delta_Reporter SHALL confirm that at least 7 of 10 Phase A queries show a positive `bytes_delta_pct`.

---

### Requirement 7: Query Workload Definition

**User Story:** As a researcher, I want a defined set of 20 SQL queries in two phases, so that the benchmark is reproducible and covers both stable and drifted predicate patterns.

#### Acceptance Criteria

1. THE system SHALL include exactly 20 SQL query files named `q01.sql` through `q20.sql` in `benchmark/queries/`.
2. THE Phase_A queries (q01–q10) SHALL filter on `year`, `category`, and `amount` predicates.
3. THE Phase_B queries (q11–q20) SHALL filter on `year=2024`, `category`, `country`, and `ts` (date range) predicates.
4. WHEN executed against the Baseline_Layout, THE Phase_A queries SHALL scan the full `year=` partition because `category` is not a baseline partition column.
5. WHEN executed against the Optimised_Layout, THE Phase_A queries SHALL access only the `year=/month=/category=` subdirectories matching the predicate, reducing bytes_read.
6. THE query files SHALL each contain exactly one SELECT statement.

---

### Requirement 8: Configuration and Reproducibility

**User Story:** As a researcher, I want all experiment parameters centralised in a config file and all runs to be reproducible, so that the experiment can be independently verified.

#### Acceptance Criteria

1. THE system SHALL load experiment parameters from `benchmark/configs/benchmark_config.yaml`, including `scale_mb`, `seed`, `s3_bucket`, phase query lists, and repetition counts.
2. THE `benchmark_config.yaml` SHALL reference `S3_BUCKET` as an environment variable placeholder, not a hardcoded value.
3. WHEN any script is rerun with the same seed and config, THE script SHALL produce `bytes_read` values within 5% of the original run.
4. THE Generator SHALL use seed 42 for all Faker and random number generation calls.
5. WHEN a benchmark run completes, THE Benchmark_Runner SHALL write a `run_manifest.json` file containing: `run_id`, `timestamp`, `layout`, `phase`, and `config_hash`.

---

### Requirement 9: S3 Free Tier Compliance

**User Story:** As a researcher, I want the experiment to stay within AWS Free Tier limits, so that the total cost is $0.

#### Acceptance Criteria

1. THE total S3 storage used across all prefixes (baseline, optimised, results) SHALL remain below 2 GB.
2. THE total S3 PUT requests across all data generation and repartition runs SHALL remain below 2,000.
3. THE total S3 GET requests across all benchmark runs SHALL remain below 20,000.
4. THE system SHALL NOT use Amazon Athena, AWS Glue crawlers, Amazon SageMaker, or Amazon Redshift.
5. IF S3 credentials are required, THEN THE system SHALL read them from environment variables or `~/.aws/credentials` only.

---

### Requirement 10: Test Coverage

**User Story:** As a researcher, I want automated tests for all pipeline modules, so that I can verify correctness and reproduce results confidently.

#### Acceptance Criteria

1. THE system SHALL include unit tests for the Analyser using mock CSV input.
2. THE system SHALL include unit tests for the Recommender using mock column scores.
3. THE system SHALL include unit tests for the Repartitioner verifying row count preservation using local Parquet files.
4. THE system SHALL include unit tests for the Delta_Reporter using mock CSVs.
5. THE system SHALL include one integration test that runs the full pipeline on a 5 MB local Parquet file without S3.
6. WHEN `pytest tests/ -v` is executed, THE test suite SHALL pass with zero failures.
