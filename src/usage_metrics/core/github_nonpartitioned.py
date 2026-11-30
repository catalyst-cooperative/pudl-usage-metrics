"""Transform data from Github logs for stargazer, star history and fork data."""

import os

import pandas as pd
from dagster import (
    AssetExecutionContext,
    asset,
)


@asset(
    io_manager_key="parquet_manager",
    kinds={"parquet"},
    tags={"source": "github_nonpartitioned"},
)
def core_github_forks(
    context: AssetExecutionContext,
    raw_github_forks: pd.DataFrame,
) -> pd.DataFrame:
    """Transform the forks to the PUDL Github repository."""
    df = raw_github_forks

    # Drop 'fork' column and all URLs other than the main one for the repository
    # Also drop "open_issues_count" which is identical to "open_issues"
    df = df.rename(columns={"size": "size_kb"}).drop(
        columns=[
            col
            for col in df.columns
            if "_url" in col
            or col == "fork"
            or col == "open_issues_count"
            or col == "pull_request_creation_policy"  # always 'all'
        ]
    )

    # Convert string to datetime using Pandas
    df[["created_at", "updated_at", "pushed_at"]] = df[
        ["created_at", "updated_at", "pushed_at"]
    ].apply(pd.to_datetime)

    # Check validity of PK column
    df = df.set_index("id")
    assert df.index.is_unique

    # For now, dump dictionaries and lists into a string
    # We don't need these for metrics and expect them to stay essentially the same over time.
    df[["owner", "permissions", "license", "topics"]] = df[
        ["owner", "permissions", "license", "topics"]
    ].astype(str)

    context.log.info(f"Saving to {os.getenv('METRICS_PROD_ENV', 'local')} environment.")

    return df.reset_index()


@asset(
    io_manager_key="parquet_manager",
    kinds={"parquet"},
    tags={"source": "github_nonpartitioned"},
)
def core_github_stargazers(
    context: AssetExecutionContext,
    raw_github_stargazers: pd.DataFrame,
) -> pd.DataFrame:
    """Transform the stargazers to the PUDL Github repository."""
    df = raw_github_stargazers

    # Drop fields that don't pertain to usage metrics
    df = df.rename({"size": "size_kb"}).drop(
        columns=["gravatar_id", "avatar_url", "user_view_type"],
    )

    # Convert string to datetime using Pandas
    df["starred_at"] = pd.to_datetime(df["starred_at"])

    # Check validity of PK column
    df = df.set_index("id")
    assert df.index.is_unique

    context.log.info(f"Saving to {os.getenv('METRICS_PROD_ENV', 'local')} environment.")

    return df.reset_index()


@asset(
    io_manager_key="parquet_manager",
    kinds={"parquet"},
    tags={"source": "github_nonpartitioned"},
)
def core_github_star_history(
    context: AssetExecutionContext,
    raw_github_star_history: pd.DataFrame,
) -> pd.DataFrame:
    """Add a running total to the daily stars of the PUDL Github repository."""
    df = raw_github_star_history.set_index("metrics_date").sort_index()
    # The latest week includes days that haven't happened yet.
    df = df.loc[: pd.Timestamp.now()]

    # Check validity of PK column
    assert df.index.is_unique

    df["total_stars"] = df["new_stars"].cumsum()

    context.log.info(f"Saving to {os.getenv('METRICS_PROD_ENV', 'local')} environment.")

    return df.reset_index()
