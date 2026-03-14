---
inclusion: always
---

# Metrics Definitions

- **execution_ms**: wall-clock time in milliseconds using `time.monotonic()` from query submit to last row fetched
- **bytes_read**: sum of S3 object sizes for all Parquet files accessed during the query.
  - Primary method: enumerate matching partition paths via boto3 `list_objects_v2`, sum `Size` fields
  - Secondary method: S3 GetObject metrics from CloudWatch if available
- **p50_latency**: `numpy.percentile(execution_ms_list, 50)`
- **p95_latency**: `numpy.percentile(execution_ms_list, 95)`
- **bytes_read_mean**: mean across all repetitions for a given query
- **latency_delta_pct**: `(baseline_p50 - opt_p50) / baseline_p50 * 100`
- **bytes_delta_pct**: `(baseline_bytes - opt_bytes) / baseline_bytes * 100`
- **storage_mb**: total size of S3 prefix in MB via boto3 sum of object sizes
