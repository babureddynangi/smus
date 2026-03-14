# SODL Free-Tier Prototype

A six-module Python pipeline that validates workload-aware Parquet partition optimisation on Amazon S3 using DuckDB as the local query engine — at $0 cost.

## Claims Being Validated

- **Claim A**: Median query latency (p50) reduces after workload-aware repartition.
- **Claim B**: DuckDB `bytes_read` reduces after repartition (partition pruning effect).

## Stack

| Layer | Tool |
|---|---|
| Query engine | DuckDB + httpfs |
| Storage | Amazon S3 (free tier) |
| Data generation | PyArrow + NumPy |
| S3 interaction | boto3 |
| Testing | pytest + Hypothesis |
| Visualisation | matplotlib |

## Project Structure

```
├── data/generator/
│   └── generate.py          # Module 1: synthetic data generator
├── benchmark/
│   ├── queries/             # 20 SQL query files (q01–q20)
│   ├── configs/
│   │   └── benchmark_config.yaml
│   └── runner/
│       └── run_benchmark.py # Module 2: DuckDB benchmark runner
├── optimizer/
│   ├── analyze_logs.py      # Module 3: predicate column analyser
│   ├── recommend.py         # Module 4: partition recommender
│   └── repartition.py       # Module 5: dataset repartitioner
├── reports/
│   └── delta_report.py      # Module 6: delta reporter + charts
├── tests/
│   ├── unit/                # Unit + property-based tests (35 tests)
│   └── integration/         # Full pipeline integration test
├── metrics/exports/         # CSV results + run manifests (git-ignored)
├── reports/figures/         # PNG charts (git-ignored)
└── requirements.txt
```

## Setup

```bash
pip install -r requirements.txt
```

Set required environment variables:

```bash
# Windows PowerShell
$env:S3_BUCKET = "your-bucket-name"
$env:AWS_ACCESS_KEY_ID = "..."
$env:AWS_SECRET_ACCESS_KEY = "..."
$env:AWS_DEFAULT_REGION = "us-east-1"

# Linux / macOS
export S3_BUCKET=your-bucket-name
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_DEFAULT_REGION=us-east-1
```

## Running the Pipeline

### 1. Generate data

```bash
python data/generator/generate.py --scale-mb 500 --output-path s3://$S3_BUCKET/
```

### 2. Run baseline benchmark (Phase A + B)

```bash
python benchmark/runner/run_benchmark.py --phase A --run-id baseline_A --layout baseline
python benchmark/runner/run_benchmark.py --phase B --run-id baseline_B --layout baseline
```

### 3. Analyse predicate columns

```bash
python optimizer/analyze_logs.py
```

### 4. Get partition recommendation

```bash
python optimizer/recommend.py
```

### 5. Repartition to optimised layout

```bash
python optimizer/repartition.py \
  --source s3://$S3_BUCKET/baseline/ \
  --dest   s3://$S3_BUCKET/optimised/
```

### 6. Run optimised benchmark

```bash
python benchmark/runner/run_benchmark.py --phase A --run-id optimised_A --layout optimised
python benchmark/runner/run_benchmark.py --phase B --run-id optimised_B --layout optimised
```

### 7. Generate delta report

```bash
python reports/delta_report.py
```

Outputs: `reports/summary_tables/delta_table.md`, `reports/figures/latency_chart.png`, `bytes_chart.png`, `storage_chart.png`.

## Running Tests

```bash
pytest tests/ -v
```

36 tests across 6 modules — unit tests + property-based tests (Hypothesis) + one full integration test.

## Metrics

| Metric | Definition |
|---|---|
| `execution_ms` | Wall-clock ms from query submit to last row fetched (`time.monotonic()`) |
| `bytes_read` | Sum of S3 object sizes for matching partition files (boto3) |
| `p50_latency` | `numpy.percentile(execution_ms_list, 50)` |
| `p95_latency` | `numpy.percentile(execution_ms_list, 95)` |
| `latency_delta_pct` | `(baseline_p50 - opt_p50) / baseline_p50 * 100` |
| `bytes_delta_pct` | `(baseline_bytes - opt_bytes) / baseline_bytes * 100` |

## Constraints

- No Athena, Glue, SageMaker, or Redshift
- No hardcoded AWS credentials — all via environment variables
- Seed 42 for full reproducibility
- Each run writes a `run_manifest.json` for traceability
