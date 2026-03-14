# Design Document: SODL Free-Tier Prototype

## Overview

The SODL Free-Tier Prototype is a six-module Python pipeline that validates two performance claims about workload-aware Parquet partition optimisation on Amazon S3. The pipeline runs entirely at $0 cost using DuckDB (local, open-source) as the query engine and the AWS S3 Free Tier (5 GB) for storage.

The experiment flow is linear:

```
generate.py → [S3 baseline/] → run_benchmark.py (Phase A+B baseline)
                                     ↓
                              analyze_logs.py → column_scores.json
                                     ↓
                              recommend.py → recommendation.json
                                     ↓
                              repartition.py → [S3 optimised/]
                                     ↓
                              run_benchmark.py (Phase A+B optimised)
                                     ↓
                              delta_report.py → delta_table.md + charts
```

**Claims being validated:**
- Claim A: Median query latency (p50) reduces after workload-aware repartition.
- Claim B: DuckDB `bytes_read` reduces after repartition (partition pruning effect).

---

## Architecture

### Component Diagram

```mermaid
graph TD
    A[generate.py<br/>Module 1] -->|Parquet files<br/>year= partition| S3B[S3: baseline/]
    S3B --> BR1[run_benchmark.py<br/>Module 2<br/>Phase A+B baseline]
    BR1 -->|baseline_A_results.csv<br/>baseline_B_results.csv| CSV[metrics/exports/]
    CSV --> AL[analyze_logs.py<br/>Module 3]
    AL -->|column_scores.json| REC[recommend.py<br/>Module 4]
    REC -->|recommendation.json| REP[repartition.py<br/>Module 5]
    S3B --> REP
    REP -->|Parquet files<br/>year/month/category partition| S3O[S3: optimised/]
    S3O --> BR2[run_benchmark.py<br/>Module 2<br/>Phase A+B optimised]
    BR2 -->|optimised_A_results.csv<br/>optimised_B_results.csv| CSV
    CSV --> DR[delta_report.py<br/>Module 6]
    DR -->|delta_table.md<br/>latency_chart.png<br/>bytes_chart.png<br/>storage_chart.png| OUT[reports/]
```

### Technology Stack

| Layer | Tool | Version | Rationale |
|---|---|---|---|
| Query engine | DuckDB + httpfs | 0.10+ | Reads Parquet from S3 natively; performs Hive partition pruning; $0 cost |
| Data storage | Amazon S3 | Free Tier | 5 GB free; Hive-style directory layout supported |
| Data generation | PyArrow + Faker | PyArrow 14+, Faker 24+ | `write_to_dataset` with `max_rows_per_file`; deterministic with seed |
| S3 interaction | boto3 | 1.34+ | `list_objects_v2` for partition path enumeration and bytes_read computation |
| Orchestration | Python 3.10+ | 3.10+ | Type hints, dataclasses, pathlib |
| Testing | pytest + Hypothesis | pytest 8+, Hypothesis 6+ | Property-based testing for universal correctness properties |
| Visualisation | matplotlib | 3.8+ | Grouped bar charts; 300 DPI PNG output |
| Config | PyYAML | 6+ | `benchmark_config.yaml` loading |

---

## Components and Interfaces

### Module 1: Generator (`data/generator/generate.py`)

**Responsibility:** Produce a reproducible synthetic transactions dataset and write it to S3 (or local path) as Hive-partitioned Parquet.

**Interface:**
```
python generate.py --scale-mb <int> --output-path <s3://bucket/prefix/ | local/path/>
```

**Key design decisions:**
- Uses `numpy.random.default_rng(seed=42)` for all numeric generation and `Faker(seed=42)` for string fields.
- Generates data in chunks of 100,000 rows to control memory usage.
- Derives `year` and `month` columns from `ts` before writing, so they are available as partition columns.
- Uses `pyarrow.dataset.write_dataset()` with `partitioning=ds.partitioning(pa.schema([('year', pa.int32())]), flavor='hive')` and `max_rows_per_file` computed as `target_file_bytes / bytes_per_row_estimate`.
- `fraud_flag` is set to `True` with probability 0.02 using a Bernoulli draw.

**Output structure:**
```
{output-path}/baseline/transactions/
  year=2022/
    part-0.parquet  (~10 MB)
    part-1.parquet  (~10 MB)
  year=2023/
    ...
  year=2024/
    ...
```

---

### Module 2: Benchmark Runner (`benchmark/runner/run_benchmark.py`)

**Responsibility:** Execute SQL queries against a specified S3 layout via DuckDB and record metrics to CSV.

**Interface:**
```
python run_benchmark.py --phase <A|B> --run-id <str> --layout <baseline|optimised>
```

**Key design decisions:**

**DuckDB connection per query:** A fresh `duckdb.connect()` is created for each query execution to avoid cross-query caching effects. The httpfs extension is loaded and S3 credentials are set from environment variables on each connection.

**View registration:** A `CREATE OR REPLACE VIEW transactions` is registered pointing to `s3://{S3_BUCKET}/{layout}/transactions/**/*.parquet` with `hive_partitioning=true`. DuckDB uses the Hive directory names to prune partitions at query time.

**bytes_read computation (boto3 fallback):** DuckDB does not expose per-query S3 bytes read as a stable API across all versions. The runner uses a deterministic boto3-based approach:
1. Parse the query's WHERE clause to extract partition column predicates (`year`, `month`, `category`).
2. Enumerate S3 object keys under `{layout}/transactions/` using `list_objects_v2`.
3. Filter keys to those whose partition path components satisfy all extracted predicates.
4. Sum the `Size` field of matching objects.

This is an upper-bound estimate but is consistent across baseline and optimised runs, making the delta valid. The baseline cannot prune on `category` (not a partition column), so it sums all files in the matching `year=` directory. The optimised layout sums only files in matching `year=/month=/category=` subdirectories.

**Predicate parsing:** A lightweight regex-based parser extracts equality and IN-list predicates for partition columns from the SQL WHERE clause. Non-partition predicates (e.g., `amount > 100`) are ignored for partition path matching.

**Output CSV schema:**
```
query_id, run_id, repetition, layout, execution_ms, bytes_read, rows_returned, timestamp
```

---

### Module 3: Analyser (`optimizer/analyze_logs.py`)

**Responsibility:** Score predicate columns by frequency across baseline benchmark queries.

**Interface:**
```
python analyze_logs.py
```

**Key design decisions:**
- Reads all `*_results.csv` files from `metrics/exports/` where `layout == 'baseline'`.
- Loads the corresponding `.sql` file for each unique `query_id` found.
- Uses a regex pattern `WHERE\s+(.+?)(?:GROUP|ORDER|LIMIT|$)` to extract the WHERE clause, then matches column names against a known set: `{year, month, category, country, status, fraud_flag, amount, ts, user_id, merchant_id}`.
- Outputs `optimizer/column_scores.json`: `{"year": 20, "category": 18, "month": 5, ...}`.

---

### Module 4: Recommender (`optimizer/recommend.py`)

**Responsibility:** Select the optimal partition key from column scores, filtered by cardinality constraints.

**Interface:**
```
python recommend.py
```

**Key design decisions:**
- Hard-coded cardinality map: `{"year": 3, "month": 12, "category": 5, "country": 20, "status": 3, "fraud_flag": 2}`.
- Filters to columns with cardinality in `[2, 500]` (all schema columns pass this filter).
- Sorts by score descending; selects top-3.
- Outputs `optimizer/recommendation.json`: `{"partition_cols": ["year", "month", "category"], "scores": {...}}`.

---

### Module 5: Repartitioner (`optimizer/repartition.py`)

**Responsibility:** Read the baseline dataset and write it to S3 under the recommended nested partition scheme.

**Interface:**
```
python repartition.py --source s3://bucket/baseline/ --dest s3://bucket/optimised/
```

**Key design decisions:**
- Uses `pyarrow.dataset.dataset()` to read all Parquet from source with `partitioning='hive'`.
- Derives `month` column from `ts` if not already present (it won't be in the baseline layout).
- Uses `pyarrow.dataset.write_dataset()` with `partition_cols=['year', 'month', 'category']` and `max_rows_per_file` targeting ~32 MB files.
- `max_rows_per_file` is computed as: `target_bytes / estimated_bytes_per_row`, where `estimated_bytes_per_row` is derived from a sample of the source data.
- Row count invariant: verified post-write by counting rows in source and destination.

---

### Module 6: Delta Reporter (`reports/delta_report.py`)

**Responsibility:** Compute performance deltas and generate paper-ready charts and a Markdown summary table.

**Interface:**
```
python delta_report.py
```

**Key design decisions:**
- Loads `baseline_A_results.csv` and `optimised_A_results.csv` (and B variants).
- Computes per-query aggregates using `pandas.groupby('query_id')`.
- Uses `numpy.percentile` for p50/p95 computation.
- Generates three charts using `matplotlib`:
  - `latency_chart.png`: grouped bar chart, p50 latency per query, baseline vs. optimised.
  - `bytes_chart.png`: grouped bar chart, mean bytes_read (MB) per query, baseline vs. optimised.
  - `storage_chart.png`: two bars, total S3 storage for baseline vs. optimised prefix.
- Writes `delta_table.md` as a Markdown table with columns: `query_id`, `baseline_p50_ms`, `opt_p50_ms`, `latency_delta_pct`, `baseline_bytes_mb`, `opt_bytes_mb`, `bytes_delta_pct`.

---

### Query Files (`benchmark/queries/`)

20 SQL files, each containing one SELECT statement. The runner substitutes the view name at runtime.

**Phase A template (q01–q10):** Filters on `year`, `category` (IN list), `amount`. Aggregates by `category`.

**Phase B template (q11–q20):** Filters on `year=2024`, `category`, `country`, `ts >= timestamp`. Aggregates by `country`, `category`, `DATE_TRUNC('month', ts)`.

**Predicate variation across queries:**
- q01–q05: `category IN ('retail', 'food')`, varying `amount` thresholds (50, 100, 200, 500, 1000).
- q06–q10: `category = 'entertainment'`, varying `amount` ranges and adding `status = 'completed'`.
- q11–q15: `category = 'travel'`, `country IN ('US', 'GB')`, varying date ranges.
- q16–q20: `category = 'travel'`, `country = 'US'`, varying `ts` lower bounds and adding `fraud_flag = false`.

---

## Data Models

### Transactions Schema

```python
import pyarrow as pa

TRANSACTIONS_SCHEMA = pa.schema([
    pa.field("id",          pa.string()),
    pa.field("ts",          pa.timestamp("us")),
    pa.field("user_id",     pa.int64()),
    pa.field("merchant_id", pa.int64()),
    pa.field("amount",      pa.float64()),
    pa.field("category",    pa.string()),   # retail|food|travel|entertainment|other
    pa.field("country",     pa.string()),   # ISO alpha-2
    pa.field("status",      pa.string()),   # completed|failed|pending
    pa.field("fraud_flag",  pa.bool_()),
    # Partition columns (derived, written as Hive directory names):
    pa.field("year",        pa.int32()),
    pa.field("month",       pa.int32()),    # present in optimised layout only
])
```

### Benchmark Result Row

```python
from dataclasses import dataclass
from datetime import datetime

@dataclass
class BenchmarkResult:
    query_id:     str       # e.g. "q01"
    run_id:       str       # e.g. "baseline_A"
    repetition:   int       # 1-indexed
    layout:       str       # "baseline" | "optimised"
    execution_ms: float     # wall-clock ms
    bytes_read:   int       # bytes, from boto3 partition enumeration
    rows_returned: int
    timestamp:    datetime
```

### Column Scores

```python
# optimizer/column_scores.json
{
    "year":     20,
    "category": 18,
    "month":    5,
    "country":  8,
    "amount":   10,   # not a partition candidate (continuous)
    "status":   3
}
```

### Recommendation

```python
# optimizer/recommendation.json
{
    "partition_cols": ["year", "month", "category"],
    "scores": {"year": 20, "month": 5, "category": 18},
    "cardinality": {"year": 3, "month": 12, "category": 5}
}
```

### Run Manifest

```python
# metrics/exports/{run_id}_manifest.json
{
    "run_id":      "baseline_A",
    "timestamp":   "2024-01-15T10:30:00Z",
    "layout":      "baseline",
    "phase":       "A",
    "config_hash": "sha256:abc123..."
}
```

### Benchmark Config

```yaml
# benchmark/configs/benchmark_config.yaml
scale_mb: 500
seed: 42
s3_bucket: ${S3_BUCKET}
phases:
  A:
    queries: [q01, q02, q03, q04, q05, q06, q07, q08, q09, q10]
    repetitions: 5
  B:
    queries: [q11, q12, q13, q14, q15, q16, q17, q18, q19, q20]
    repetitions: 3
duckdb_threads: 4
duckdb_memory_limit: "2GB"
```

---

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property-Based Testing Overview

Property-based testing (PBT) validates software correctness by testing universal properties across many generated inputs. Each property is a formal specification that should hold for all valid inputs. The testing framework used is **Hypothesis** (Python), configured with a minimum of 100 examples per property.

Tag format for each test: `# Feature: sodl-free-tier-prototype, Property N: <property_text>`

---

### Property 1: Generator row count matches scale

*For any* `scale_mb` value between 1 and 500, the number of rows written by the Generator should be approximately `scale_mb * 1_000_000 / bytes_per_row_estimate`, within a 10% tolerance.

**Validates: Requirements 1.1**

---

### Property 2: Generator schema conformance

*For any* generated Parquet file, every row must conform to the transactions schema: `id` is a non-empty string, `ts` is a timestamp in range 2022-01-01 to 2024-12-31, `amount` is a float in [1.0, 5000.0], `category` is one of the five valid values, `country` is a two-character string, `status` is one of three valid values, `fraud_flag` is boolean.

**Validates: Requirements 1.5**

---

### Property 3: Generator reproducibility (round-trip seed)

*For any* fixed seed value, running the Generator twice with the same seed and scale should produce Parquet files with identical row counts, identical `bytes_read` sums, and identical first-row values.

**Validates: Requirements 1.2, 8.3, 8.4**

---

### Property 4: Repartitioner row count preservation

*For any* source Parquet dataset, the total row count in the destination after repartitioning must equal the total row count in the source.

**Validates: Requirements 5.5**

---

### Property 5: Benchmark CSV completeness

*For any* benchmark run with `N` queries and `R` repetitions, the output CSV must contain exactly `N × R` rows, with no null values in `execution_ms`, `bytes_read`, or `rows_returned`.

**Validates: Requirements 2.9, 2.10**

---

### Property 6: bytes_read monotonicity under partition pruning

*For any* query that filters on `category`, the `bytes_read` value against the optimised layout (partitioned by `year/month/category`) must be less than or equal to the `bytes_read` value against the baseline layout (partitioned by `year` only), for the same query and same data volume.

**Validates: Requirements 7.4, 7.5**

---

### Property 7: Recommender selects only cardinality-valid columns

*For any* column scores input, the Recommender must only include columns whose cardinality falls within [2, 500] in the recommendation output.

**Validates: Requirements 4.2, 4.3**

---

### Property 8: Analyser score non-negativity and completeness

*For any* set of baseline CSV files and corresponding SQL files, every column name extracted from WHERE clauses must appear in `column_scores.json` with a score ≥ 1, and no column should have a negative score.

**Validates: Requirements 3.3, 3.4**

---

### Property 9: Delta reporter bytes_delta_pct direction

*For any* pair of baseline and optimised result CSVs where the optimised layout has finer partition granularity on the query's filter columns, the `bytes_delta_pct` for queries that filter on those columns must be positive (optimised reads fewer bytes).

**Validates: Requirements 6.4, 6.10**

---

## Error Handling

| Scenario | Module | Handling |
|---|---|---|
| S3 credentials missing | All modules | Raise `EnvironmentError` with message listing required env vars before any S3 operation |
| S3 bucket does not exist | Generator, Repartitioner | Propagate `boto3.exceptions.S3UploadFailedError`; print actionable message |
| Query SQL file not found | Benchmark Runner | Log error, skip query, continue with next; record `rows_returned=-1` in CSV |
| Query execution fails in DuckDB | Benchmark Runner | Log error with query_id and repetition; continue; do not write partial row |
| Parquet file unreadable | Repartitioner | Log warning, skip file, continue; print count of skipped files at end |
| Empty baseline CSV | Analyser | Raise `ValueError("No baseline results found in metrics/exports/")` |
| Fewer than 7 Phase A queries show positive bytes_delta | Delta Reporter | Print warning to stdout; do not raise; paper section note is added |
| S3 storage exceeds 2 GB | Generator / Repartitioner | Print warning with current usage; do not abort (user may have cleaned up) |

---

## Testing Strategy

### Dual Testing Approach

Both unit tests and property-based tests are required. They are complementary:
- Unit tests verify specific examples, edge cases, and error conditions.
- Property tests verify universal properties across many generated inputs.

### Property-Based Testing (Hypothesis)

Framework: **Hypothesis** (`pip install hypothesis`)

Each property from the Correctness Properties section maps to exactly one Hypothesis test. Minimum 100 examples per test (`settings(max_examples=100)`).

```python
# Example property test structure
from hypothesis import given, settings
import hypothesis.strategies as st

# Feature: sodl-free-tier-prototype, Property 4: Repartitioner row count preservation
@given(st.integers(min_value=1, max_value=10000))
@settings(max_examples=100)
def test_repartitioner_row_count_preservation(num_rows):
    # Generate local Parquet, repartition locally, assert counts match
    ...
```

### Unit Tests

Located in `tests/unit/`. One test file per module:
- `test_generator.py` — schema conformance, file count, smoke test at 50 MB
- `test_benchmark_runner.py` — CSV row count, no-null assertions, bytes_read computation logic
- `test_analyze_logs.py` — mock CSV input, correct column scoring
- `test_recommend.py` — mock scores, cardinality filtering, top-3 selection
- `test_repartition.py` — local Parquet round-trip, row count preservation
- `test_delta_report.py` — mock CSVs, delta computation, chart file creation

### Integration Test

`tests/integration/test_full_pipeline.py` — runs the complete pipeline on a 5 MB local Parquet file (no S3), verifying:
1. Generator produces valid Parquet.
2. Benchmark runner produces a CSV with correct row count.
3. Analyser produces `column_scores.json`.
4. Recommender produces `recommendation.json` with `year`, `month`, `category`.
5. Repartitioner preserves row count.
6. Delta reporter produces `delta_table.md` and three PNG files.

### Test Configuration

```ini
# pytest.ini
[pytest]
testpaths = tests
addopts = -v --tb=short
```

### Property Test Tags

Each property test must include a comment in the format:
```python
# Feature: sodl-free-tier-prototype, Property N: <property_text>
```
