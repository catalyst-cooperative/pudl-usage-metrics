"""Tests for the core GitHub assets."""

import json
from typing import cast

import pandas as pd
from dagster import build_asset_context

from usage_metrics.core.github_nonpartitioned import core_github_star_history
from usage_metrics.raw.github_partitioned import GithubExtractor


def test_star_history_becomes_a_daily_running_total(tmp_path):
    """Weeks, newest first, become past days in order with a running total."""
    weeks = [
        # Days that haven't happened yet are dropped.
        ("2100-01-03", [0, 0, 0, 0, 0, 0, 0]),
        ("2024-06-16", [0, 3, 0, 0, 0, 0, 0]),
        ("2024-06-09", [1, 0, 2, 0, 0, 0, 0]),
    ]
    path = tmp_path / "star_history.json"
    path.write_text(
        json.dumps(
            [
                {"week": int(pd.Timestamp(sunday, tz="UTC").timestamp()), "days": days}
                for sunday, days in weeks
            ]
        )
    )

    raw = GithubExtractor(metric="star_history").load_file(path)
    df = cast(pd.DataFrame, core_github_star_history(build_asset_context(), raw))

    expected_dates = pd.date_range("2024-06-09", "2024-06-22")
    assert df.metrics_date.tolist() == expected_dates.tolist()
    assert df.total_stars.tolist() == [1, 1, 3, 3, 3, 3, 3, 3, 6, 6, 6, 6, 6, 6]
