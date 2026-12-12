"""This script pull github traffic metrics and saves them to a GC Bucket."""

import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import UTC, datetime

import requests
from google.cloud import storage

from usage_metrics.paths import PUDL_METRICS_ARCHIVES_BUCKET

logger = logging.getLogger(__name__)


@dataclass
class Metric:
    """Format metrics into folder names."""

    name: str
    folder: str


def get_biweekly_metrics(owner: str, repo: str, token: str, metric: str) -> str:
    """Get json data for a biweekly github metric.

    Args:
        metric (str): The github metric name.

    Returns:
        json (str): The metric data as json text.
    """
    url = f"https://api.github.com/repos/{owner}/{repo}/traffic/{metric}"
    headers = {
        "Authorization": f"token {token}",
        "Accept": "application/vnd.github.v3+json",
    }

    response = requests.get(url, headers=headers, timeout=100)
    response_json = response.json()

    # If "status" returned by API or noted in JSON, it's always an error. If the
    # status code is bad or the JSON itself contains a status, raise an error.
    if (response.status_code != 200) or (
        # Can be a dictionary or a list of dictionaries, so we have to check both cases
        (
            isinstance(response_json, dict)
            and response_json.get("status") not in [None, "200"]
        )
        or (
            isinstance(response_json, list)
            and any(
                resp_dict.get("status") not in [None, "200"]
                for resp_dict in response_json
            )
        )
    ):
        raise ValueError(
            f"Github API for {metric} returning message {response_json}. See URL {url}"
        )
    return json.dumps(response_json)


def get_persistent_metrics(owner: str, repo: str, token: str, metric: str) -> str:
    """Get githubs persistent metrics: forks and stargazers.

    Args:
        metrics (str): the metric to retrieve (forks | stargazers)

    Returns:
        json (str): A json string of metrics.
    """
    url = f"https://api.github.com/repos/{owner}/{repo}/{metric}"
    headers = {
        "Authorization": f"token {token}",
        "Accept": "application/vnd.github.v3.star+json",
    }

    metrics = []
    page = 1

    timeout = 600  # Set 10 minute timeout
    timeout_start = time.time()

    while time.time() < timeout_start + timeout:
        params = {"page": page}
        response = requests.get(url=url, headers=headers, params=params, timeout=100)
        metrics_json = response.json()

        if len(metrics_json) <= 0:
            break

        metrics += metrics_json
        page += 1
    return json.dumps(metrics)


def get_all_pages(url: str, headers: dict[str, str]) -> list:
    """Get the items from every page of a Github API listing.

    Raises:
        requests.HTTPError: If any page can't be read.
    """
    items = []
    next_url: str | None = url
    while next_url:
        response = requests.get(next_url, headers=headers, timeout=100)
        response.raise_for_status()
        items += response.json()
        next_url = response.links.get("next", {}).get("url")
    return items


def get_stargazers(owner: str, repo: str, token: str) -> str:
    """Get the users who have starred a repository, and when they did.

    Github only lets admins and collaborators of the repository see this list.

    Returns:
        json (str): A JSON list of stargazers.

    Raises:
        ValueError: If the list is empty, so that it never replaces a real one.
    """
    stargazers = get_all_pages(
        f"https://api.github.com/repos/{owner}/{repo}/stargazers?per_page=100",
        headers={
            "Authorization": f"token {token}",
            # Includes the time of each star.
            "Accept": "application/vnd.github.star+json",
        },
    )
    if not stargazers:
        raise ValueError(f"Github API returned no stargazers for {owner}/{repo}.")
    return json.dumps(stargazers)


def get_star_history(owner: str, repo: str, token: str) -> str:
    """Get the number of stars given to a repository on each day since it was created.

    Returns:
        json (str): A JSON list of weeks, most recent first.
    """
    url = f"https://api.github.com/repos/{owner}/{repo}/stargazers/history?per_page=30"
    return json.dumps(get_all_pages(url, {"Authorization": f"token {token}"}))


def upload_to_bucket(data, metric):
    """Upload a gcp object."""
    bucket_name = PUDL_METRICS_ARCHIVES_BUCKET
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    today = datetime.now(tz=UTC).date()
    blob_name = f"github/{metric.folder}/{today.strftime('%Y-%m-%d')}.json"

    blob = bucket.blob(blob_name)
    blob.upload_from_string(data)

    logger.info(f"Uploaded {metric.name} data to {blob_name}.")


def save_metrics():
    """Save github traffic metrics to google cloud bucket."""
    token = os.getenv("API_TOKEN_GITHUB", "...")
    owner = "catalyst-cooperative"
    repo = "pudl"

    biweekly_metrics = [
        Metric("clones", "clones"),
        Metric("popular/paths", "popular_paths"),
        Metric("popular/referrers", "popular_referrers"),
        Metric("views", "views"),
    ]
    persistent_metrics = [Metric("forks", "forks")]

    for metric in biweekly_metrics:
        metric_data = get_biweekly_metrics(owner, repo, token, metric.name)
        upload_to_bucket(metric_data, metric)

    for metric in persistent_metrics:
        metric_data = get_persistent_metrics(owner, repo, token, metric.name)
        upload_to_bucket(metric_data, metric)

    star_history = Metric("stargazers/history", "star_history")
    upload_to_bucket(get_star_history(owner, repo, token), star_history)

    # Only used to read the stargazers: this token can do more than the one above.
    stargazers_token = os.environ["API_TOKEN_GITHUB_STARGAZERS"]
    upload_to_bucket(
        get_stargazers(owner, repo, stargazers_token),
        Metric("stargazers", "stargazers"),
    )
