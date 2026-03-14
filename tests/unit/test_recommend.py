"""Unit and property-based tests for optimizer/recommend.py."""
from __future__ import annotations

import json
import tempfile
from pathlib import Path

from hypothesis import given, settings, HealthCheck
from hypothesis import strategies as st

from optimizer.recommend import (
    CARDINALITY_MAP,
    CARDINALITY_MAX,
    CARDINALITY_MIN,
    TOP_N,
    select_partition_cols,
    recommend,
)


# ---------------------------------------------------------------------------
# Property 7: Recommender selects only cardinality-valid columns
# Feature: sodl-free-tier-prototype, Property 7: Recommender selects only cardinality-valid columns
# ---------------------------------------------------------------------------

# Strategy: generate arbitrary score dicts using known column names
_all_cols = list(CARDINALITY_MAP.keys())


@given(
    scores=st.dictionaries(
        keys=st.sampled_from(_all_cols),
        values=st.integers(min_value=0, max_value=50),
        min_size=1,
        max_size=len(_all_cols),
    )
)
@settings(max_examples=20, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_recommender_only_valid_cardinality(scores: dict[str, int]) -> None:
    """Output must only contain columns with cardinality in [2, 500], sorted by score."""
    result = select_partition_cols(scores)

    for col in result["partition_cols"]:
        card = CARDINALITY_MAP.get(col, 0)
        assert CARDINALITY_MIN <= card <= CARDINALITY_MAX, (
            f"Column {col} has cardinality {card} outside [{CARDINALITY_MIN}, {CARDINALITY_MAX}]"
        )

    # Scores must be in descending order
    score_vals = [result["scores"][col] for col in result["partition_cols"]]
    assert score_vals == sorted(score_vals, reverse=True), "Scores not in descending order"

    # At most TOP_N columns
    assert len(result["partition_cols"]) <= TOP_N


# ---------------------------------------------------------------------------
# Unit tests
# ---------------------------------------------------------------------------

def test_year_month_category_recommended() -> None:
    """With high scores for year/month/category, they must be the top-3."""
    scores = {"year": 20, "month": 15, "category": 18, "country": 5, "status": 2}
    result = select_partition_cols(scores)
    assert set(result["partition_cols"]) == {"year", "month", "category"}


def test_high_cardinality_column_excluded() -> None:
    """A column with cardinality > 500 must be excluded even if it scores highest."""
    scores = {"user_id": 100, "year": 10, "month": 8, "category": 6}
    result = select_partition_cols(scores)
    assert "user_id" not in result["partition_cols"]
    assert "year" in result["partition_cols"]


def test_recommend_writes_json() -> None:
    """recommend() must write recommendation.json with correct fields."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        scores_path = tmp_path / "column_scores.json"
        output_path = tmp_path / "recommendation.json"

        scores_path.write_text(json.dumps({"year": 20, "month": 15, "category": 18}))
        result = recommend(scores_path=scores_path, output_path=output_path)

        assert output_path.exists()
        data = json.loads(output_path.read_text())
        assert "partition_cols" in data
        assert "scores" in data
        assert "cardinality" in data
        assert set(data["partition_cols"]) == {"year", "month", "category"}


def test_recommend_top_n_limit() -> None:
    """Never returns more than TOP_N columns."""
    scores = {col: i for i, col in enumerate(_all_cols)}
    result = select_partition_cols(scores)
    assert len(result["partition_cols"]) <= TOP_N
