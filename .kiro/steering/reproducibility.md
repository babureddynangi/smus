---
inclusion: always
---

# Reproducibility Rules

- Seed 42 for all data generation (Faker and numpy)
- Query files versioned in `benchmark/queries/`
- Each run writes `run_manifest.json`: run_id, timestamp, layout, phase, config_hash
- Rerun must produce `bytes_read` within 5% of original
  - Acceptable variance: DuckDB may read slightly different file ordering; partition pruning result is deterministic
- To disable DuckDB result cache between runs: `SET enable_object_cache=false`
