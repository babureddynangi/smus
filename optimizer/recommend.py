"""
Module 4: Recommender.

Loads column_scores.json, filters by cardinality constraints, selects top-3
partition columns, and writes optimizer/recommendation.json.

Usage:
    python recommend.py
"""
from __future__ import annotations

import json
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parent.parent
SCORES_PATH = REPO_ROOT / "optimizer" / "column_scores.json"
OUTPUT_PATH = REPO_ROOT / "optimizer" / "recommendation.json"

# ---------------------------------------------------------------------------
# Hard-coded cardinality map (distinct value counts in the synthetic dataset)
# ---------------------------------------------------------------------------
CARDINALITY_MAP: dict[str, int] = {
    "year":        3,
    "month":       12,
    "category":    5,
    "country":     20,
    "status":      3,
    "fraud_flag":  2,
    "amount":      100_000,   # continuous — excluded by cardinality filter
    "ts":          10_000_000,
    "user_id":     1_000_000,
    "merchant_id": 50_000,
}

CARDINALITY_MIN = 2
CARDINALITY_MAX = 500
TOP_N = 3


def select_partition_cols(
    scores: dict[str, int],
    cardinality_map: dict[str, int] = CARDINALITY_MAP,
    top_n: int = TOP_N,
) -> dict:
    """Filter scores by cardinality and return top-N recommendation.

    Args:
        scores:          Column name -> frequency score dict.
        cardinality_map: Column name -> estimated distinct value count.
        top_n:           Number of partition columns to recommend.

    Returns:
        Dict with keys 'partition_cols', 'scores', 'cardinality'.
    """
    eligible = {
        col: score
        for col, score in scores.items()
        if CARDINALITY_MIN <= cardinality_map.get(col, 0) <= CARDINALITY_MAX
    }

    ranked = sorted(eligible.items(), key=lambda x: -x[1])[:top_n]
    partition_cols = [col for col, _ in ranked]

    return {
        "partition_cols": partition_cols,
        "scores":         {col: eligible[col] for col in partition_cols},
        "cardinality":    {col: cardinality_map.get(col, 0) for col in partition_cols},
    }


def recommend(
    scores_path: Path = SCORES_PATH,
    output_path: Path = OUTPUT_PATH,
) -> dict:
    """Load scores, apply cardinality filter, write recommendation.json.

    Args:
        scores_path: Path to column_scores.json.
        output_path: Path to write recommendation.json.

    Returns:
        The recommendation dict.
    """
    with open(scores_path) as fh:
        scores = json.load(fh)

    result = select_partition_cols(scores)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w") as fh:
        json.dump(result, fh, indent=2)

    print(f"Recommendation: {result['partition_cols']}")
    print(f"Written to {output_path}")
    return result


def main() -> None:
    """CLI entry point."""
    recommend()


if __name__ == "__main__":
    main()
