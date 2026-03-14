---
inclusion: always
---

# Coding Standards

## Python
- Use `black` formatting
- All public functions must have type hints and docstrings
- No f-strings with SQL — use string templates with clearly labelled placeholder comments

## SQL
- File names in snake_case
- Each SQL file contains exactly one SELECT statement

## Security
- No hardcoded AWS credentials anywhere in the codebase
- All S3 paths reference the `S3_BUCKET` environment variable
