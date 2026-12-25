from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import respx
from pydantic import JsonValue

from pulse.config import Settings, get_settings


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove every variable Settings reads so tests never see the developer's real setup."""
    for field_name in Settings.model_fields:
        monkeypatch.delenv(field_name.upper(), raising=False)
    get_settings.cache_clear()


@pytest.fixture(autouse=True)
def no_real_aws(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Make it impossible for a test to reach a real AWS account.

    Fake credentials replace any real ones, and the shared credentials and config
    files are pointed at nonexistent paths. Tests that exercise AWS code must still
    use ``moto`` or a botocore ``Stubber``; this is the safety net if one forgets.
    """
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-credentials"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))


type PayloadFactory = Callable[..., dict[str, JsonValue]]


@pytest.fixture
def reddit_payload() -> PayloadFactory:
    """Build a realistic raw Reddit post dict, with overrides. Extra fields mimic the real API."""

    def build(**overrides: JsonValue) -> dict[str, JsonValue]:
        post: dict[str, JsonValue] = {
            "id": "1gih13v",
            "title": "Why Popular Programming Books Might Be Ruining Your Skills",
            "score": 99,
            "num_comments": 36,
            "author": "Xavio_M",
            "created_utc": 1730616281.0,
            "url": "https://www.reddit.com/r/dataengineering/comments/1gih13v/x/",
            "over_18": False,
            "edited": False,
            "spoiler": False,
            "stickied": False,
            "selftext": "Body text",
            "subreddit": "dataengineering",
            "permalink": "/r/dataengineering/comments/1gih13v/x/",
            "upvote_ratio": 0.96,
            "domain": "self.dataengineering",
            "ups": 99,
        }
        post.update(overrides)
        return post

    return build


@pytest.fixture
def hn_payload() -> PayloadFactory:
    """Build a raw Hacker News Algolia hit dict, with overrides."""

    def build(**overrides: JsonValue) -> dict[str, JsonValue]:
        hit: dict[str, JsonValue] = {
            "objectID": "42424242",
            "title": "Show HN: A tiny orchestrator",
            "url": "https://example.com/orchestrator",
            "author": "pg",
            "points": 120,
            "num_comments": 45,
            "created_at_i": 1730616281,
            "story_text": None,
            "_tags": ["story", "show_hn"],
            "relevancy_score": 1234,
        }
        hit.update(overrides)
        return hit

    return build


def requests_to(router: respx.MockRouter, name: str) -> list[httpx.Request]:
    """Requests received by a named route (respx's call objects are untyped)."""
    calls: list[Any] = list(router.routes[name].calls)
    return [cast("httpx.Request", call.request) for call in calls]
