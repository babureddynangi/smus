"""
Module 3: Analyser.

Reads baseline benchmark CSVs from metrics/exports/, scores predicate columns
by frequency across all queries, and writes optimizer/column_scores.json.

Usage:
    python analyze_logs.py
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import pandas as pd

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parent.parent
METRICS_DIR = REPO_ROOT / "metrics" / "exports"
QUERIES_DIR = REPO_ROOT / "benchmark" / "queries"
OUTPUT_PATH = REPO_ROOT / "optimizer" / "column_scores.json"

# ---------------------------------------------------------------------------
# Known schema columns eligible for scoring
# ---------------------------------------------------------------------------
KNOWN_COLUMNS = {
    "year", "month", "category", "country", "status",
    "fraud_flag", "amount", "ts", "user_id", "merchant_id",
}

# Regex to extract the WHERE clause body (handles GROUP BY / ORDER BY / LIMIT / end)
_WHERE_RE = re.compile(
    r"\bWHERE\b\s+(.+?)(?:\bGROUP\s+BY\b|\bORDER\s+BY\b|\bLIMIT\b|;|$)",
    re.IGNORECASE | re.DOTALL,
)


def _extract_columns_from_where(sql: str) -> list[str]:
    """Return list of known column names referenced in the WHERE clause.

    Args:
        sql: Full SQL query text.

    Returns:
        List of matched known column names (may contain duplicates if a column
        appears multiple times).
    """
    m = _WHERE_RE.search(sql)
    if not m:
        return []
    where_body = m.group(1)
    found = []
    for col in KNOWN_COLUMNS:
        # Match whole-word occurrences only
        if re.search(rf"\b{col}\b", where_body, re.IGNORECASE):
            found.append(col)
    return found


def compute_scores(csv_paths: list[Path], queries_dir: Path = QUERIES_DIR) -> dict[str, int]:
    """Compute per-column predicate frequency scores from baseline CSVs.

    Args:
        csv_paths:   List of CSV file paths to read (all must have a 'layout' column).
        queries_dir: Directory containing .sql files named by query_id.

    Returns:
        Dict mapping column name -> frequency count across all baseline queries.

    Raises:
        ValueError: If no baseline rows are found across all provided CSVs.
    """
    frames = [pd.read_csv(p) for p in csv_paths]
    df = pd.concat(frames, ignore_index=True)

    baseline_df = df[df["layout"] == "baseline"]
    if baseline_df.empty:
        raise ValueError("No baseline results found in metrics/exports/")

    query_ids = baseline_df["query_id"].unique().tolist()
    scores: dict[str, int] = {}

    for qid in query_ids:
        sql_path = queries_dir / f"{qid}.sql"
        if not sql_path.exists():
            continue
        sql = sql_path.read_text()
        cols = _extract_columns_from_where(sql)
        for col in cols:
            scores[col] = scores.get(col, 0) + 1

    return scores


def analyze(
    metrics_dir: Path = METRICS_DIR,
    queries_dir: Path = QUERIES_DIR,
    output_path: Path = OUTPUT_PATH,
) -> dict[str, int]:
    """Main analysis entry point: read CSVs, score columns, write JSON.

    Args:
        metrics_dir:  Directory containing *_results.csv files.
        queries_dir:  Directory containing .sql query files.
        output_path:  Path to write column_scores.json.

    Returns:
        The computed scores dict.

    Raises:
        ValueError: If no baseline results are found.
    """
    csv_paths = list(metrics_dir.glob("*_results.csv"))
    if not csv_paths:
        raise ValueError("No baseline results found in metrics/exports/")

    scores = compute_scores(csv_paths, queries_dir=queries_dir)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w") as fh:
        json.dump(scores, fh, indent=2, sort_keys=True)

    print(f"Column scores written to {output_path}")
    for col, score in sorted(scores.items(), key=lambda x: -x[1]):
        print(f"  {col}: {score}")

    return scores


def main() -> None:
    """CLI entry point."""
    analyze()


if __name__ == "__main__":
    main()
