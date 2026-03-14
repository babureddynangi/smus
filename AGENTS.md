# SODL Free-Tier Prototype

Project: SODL free-tier prototype experiment
Stack: DuckDB + Amazon S3 + local Python

## Constraints

- Disallowed services: Athena, Glue crawlers, SageMaker, Redshift
- No hardcoded AWS credentials anywhere
- All S3 paths use the S3_BUCKET environment variable
- All scripts are runnable from the command line with no GUI
