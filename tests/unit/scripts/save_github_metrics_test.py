"""Tests for archiving GitHub metrics."""

import json

import pytest

from usage_metrics.scripts import save_github_metrics


@pytest.fixture
def github_pages(mocker):
    """Return a function that makes GitHub answer requests with the given pages."""

    def _serve(*pages: tuple[int, list | dict]):
        responses = []
        for number, (status, body) in enumerate(pages, start=1):
            links = (
                {"next": {"url": f"page-{number + 1}"}} if number < len(pages) else {}
            )
            response = mocker.Mock(status_code=status, links=links, text=str(body))
            response.json.return_value = body
            responses.append(response)
        mocker.patch.object(
            save_github_metrics.requests, "get", autospec=True, side_effect=responses
        )

    return _serve


def test_star_history_includes_every_page(github_pages):
    github_pages((200, [{"week": 2}]), (200, [{"week": 1}]))
    history = save_github_metrics.get_star_history("owner", "repo", "token")
    assert json.loads(history) == [{"week": 2}, {"week": 1}]


@pytest.mark.parametrize(
    "pages",
    [
        [(200, [{"week": 2}]), (403, {"message": "forbidden"})],
        [(200, [])],
    ],
    ids=["failed_page", "no_history"],
)
def test_incomplete_star_history_is_not_returned(github_pages, pages):
    github_pages(*pages)
    with pytest.raises(ValueError):
        save_github_metrics.get_star_history("owner", "repo", "token")
