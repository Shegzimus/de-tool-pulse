import itertools
import json
import logging
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import respx
from pydantic import JsonValue

from pulse.config import Settings
from pulse.errors import RateLimited, SourceError
from pulse.logging import configure_logging
from pulse.models import RawRedditPost
from pulse.quality.quarantine import validate_records
from pulse.sources.base import TimeWindow
from pulse.sources.reddit import API_BASE, MAX_WAIT_SECONDS, TOKEN_URL, RedditSource

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "reddit"
NOW = datetime(2026, 12, 22, 6, 0, tzinfo=UTC)
WINDOW = TimeWindow(NOW - timedelta(hours=6), NOW)
LISTING_URL = f"{API_BASE}/r/dataengineering/new"
CLIENT_SECRET = "client-secret-value"  # noqa: S105 - test value
ACCESS_TOKEN = "fixture-access-token"  # noqa: S105 - matches tests/fixtures/reddit/token.json


def fixture(name: str) -> dict[str, JsonValue]:
    data: dict[str, JsonValue] = json.loads((FIXTURES / name).read_text())
    return data


PAGE1 = fixture("new_page1.json")
PAGE2 = fixture("new_page2.json")
TOKEN = fixture("token.json")
EMPTY: dict[str, JsonValue] = {"kind": "Listing", "data": {"after": None, "children": []}}


def requests_to(router: respx.MockRouter, name: str) -> list[httpx.Request]:
    """Requests received by a named route (respx's call objects are untyped)."""
    calls: list[Any] = list(router.routes[name].calls)
    return [cast("httpx.Request", call.request) for call in calls]


class Clock:
    """A controllable clock."""

    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def paged(request: httpx.Request) -> httpx.Response:
    """Serve fixture page 1, then page 2, then an empty listing, following ``after``."""
    after = request.url.params.get("after")
    if after is None:
        return httpx.Response(200, json=PAGE1)
    if after == "t3_r3cccc":
        return httpx.Response(200, json=PAGE2)
    return httpx.Response(200, json=EMPTY)


def _without_cursor(page: dict[str, JsonValue]) -> dict[str, JsonValue]:
    data = page["data"]
    assert isinstance(data, dict)
    return {**page, "data": {**data, "after": None}}


SINGLE_PAGE = _without_cursor(PAGE1)


def single_page(**headers: str) -> httpx.Response:
    """Fixture page 1 with no next-page cursor, so a scan ends after one request."""
    return httpx.Response(200, json=SINGLE_PAGE, headers=headers)


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as mock:
        mock.post(TOKEN_URL, name="token").mock(return_value=httpx.Response(200, json=TOKEN))
        mock.get(LISTING_URL, name="listing").mock(side_effect=paged)
        yield mock


@pytest.fixture
def sleeps() -> list[float]:
    return []


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def source(sleeps: list[float], clock: Clock) -> Iterator[RedditSource]:
    with httpx.Client() as http:
        yield RedditSource(
            client_id="client-id",
            client_secret=CLIENT_SECRET,
            username="tester",
            subreddit="dataengineering",
            http=http,
            clock=clock,
            sleep=sleeps.append,
            max_attempts=3,
        )


def ids(records: Iterator[dict[str, JsonValue]] | list[dict[str, JsonValue]]) -> list[str]:
    return [str(record["id"]) for record in records]


# -- protocol surface ---------------------------------------------------------------------


def test_exposes_the_source_protocol(source: RedditSource) -> None:
    assert source.name == "reddit"
    assert source.entity == "dataengineering"
    assert source.contract is RawRedditPost


# -- fetching and pagination --------------------------------------------------------------


def test_yields_posts_newest_first_and_stops_at_the_snapshot_horizon(
    router: respx.MockRouter, source: RedditSource
) -> None:
    result = ids(source.fetch(WINDOW))
    # r5eeee is 100h old, beyond the 72h horizon. r3cccc appears on both pages but only once.
    assert result == ["r1aaaa", "r2bbbb", "r3cccc", "r4dddd"]
    assert router.routes["listing"].call_count == 2


def test_follows_the_after_cursor(router: respx.MockRouter, source: RedditSource) -> None:
    ids(source.fetch(WINDOW))
    first, second = (request.url.params for request in requests_to(router, "listing"))
    assert "after" not in first
    assert second["after"] == "t3_r3cccc"
    assert first["limit"] == "100"
    assert first["raw_json"] == "1"


def test_non_post_children_are_ignored(router: respx.MockRouter, source: RedditSource) -> None:
    assert "t5" in json.dumps(PAGE1)  # the fixture really contains a non-post child
    assert len(ids(source.fetch(WINDOW))) == 4
    assert router.routes["listing"].called


def test_posts_created_after_the_window_end_are_skipped(
    router: respx.MockRouter, source: RedditSource
) -> None:
    window = TimeWindow(NOW - timedelta(hours=9), NOW - timedelta(hours=3))
    # r1aaaa is 1h old, newer than the window end. Horizon is 72h before the window end.
    assert ids(source.fetch(window)) == ["r2bbbb", "r3cccc", "r4dddd"]
    assert router.routes["listing"].called


def test_a_window_starting_before_the_horizon_reaches_back_further(
    router: respx.MockRouter, source: RedditSource
) -> None:
    window = TimeWindow(NOW - timedelta(hours=120), NOW)
    assert ids(source.fetch(window)) == ["r1aaaa", "r2bbbb", "r3cccc", "r4dddd", "r5eeee"]
    assert router.routes["listing"].call_count == 3  # page 3 is empty and ends the scan


def test_fetch_is_lazy(router: respx.MockRouter, source: RedditSource) -> None:
    first = list(itertools.islice(source.fetch(WINDOW), 1))
    assert ids(first) == ["r1aaaa"]
    assert router.routes["listing"].call_count == 1
    assert not router.routes["token"].call_count > 1


def test_max_pages_bounds_the_number_of_requests(
    router: respx.MockRouter, sleeps: list[float], clock: Clock
) -> None:
    router.routes["listing"].mock(return_value=httpx.Response(200, json=PAGE1))
    with httpx.Client() as http:
        capped = RedditSource(
            client_id="id",
            client_secret=CLIENT_SECRET,
            username="tester",
            subreddit="dataengineering",
            http=http,
            clock=clock,
            sleep=sleeps.append,
            max_pages=2,
        )
        list(capped.fetch(WINDOW))
    assert router.routes["listing"].call_count == 2


def test_records_with_unusable_timestamps_are_passed_through_for_quarantine(
    router: respx.MockRouter, source: RedditSource
) -> None:
    def bad(post_id: str, *, created: JsonValue) -> JsonValue:
        return {"kind": "t3", "data": {"id": post_id, "created_utc": created}}

    page: dict[str, JsonValue] = {
        "kind": "Listing",
        "data": {
            "after": None,
            "children": [
                bad("x1", created="yesterday"),
                bad("x2", created=True),
                bad("x3", created=1e20),
            ],
        },
    }
    router.routes["listing"].mock(return_value=httpx.Response(200, json=page))
    records = list(source.fetch(WINDOW))
    assert ids(records) == ["x1", "x2", "x3"]
    assert len(validate_records(records, RawRedditPost, source="reddit", run_id="r").rejected) == 3


def test_fetched_fixture_posts_satisfy_the_contract(
    router: respx.MockRouter, source: RedditSource
) -> None:
    records = list(source.fetch(WINDOW))
    outcome = validate_records(records, source.contract, source="reddit", run_id="run-1")
    assert outcome.rejected == []
    edited = {post.id: post.edited for post in outcome.valid}
    assert edited["r1aaaa"] is False
    assert edited["r3cccc"] == 1797830000.0
    assert router.routes["listing"].called


# -- authentication -----------------------------------------------------------------------


def test_requests_carry_the_token_and_a_descriptive_user_agent(
    router: respx.MockRouter, source: RedditSource
) -> None:
    ids(source.fetch(WINDOW))
    request = requests_to(router, "listing")[0]
    assert request.headers["authorization"] == f"bearer {ACCESS_TOKEN}"
    assert request.headers["user-agent"] == "python:pulse:0.1.0 (by /u/tester)"


def test_token_request_uses_basic_auth_and_client_credentials(
    router: respx.MockRouter, source: RedditSource
) -> None:
    ids(source.fetch(WINDOW))
    request = requests_to(router, "token")[0]
    assert request.headers["authorization"].startswith("Basic ")
    assert request.content == b"grant_type=client_credentials"
    assert request.headers["user-agent"].startswith("python:pulse:")


def test_one_token_serves_many_pages(router: respx.MockRouter, source: RedditSource) -> None:
    ids(source.fetch(WINDOW))
    assert router.routes["listing"].call_count == 2
    assert router.routes["token"].call_count == 1


def test_an_expired_token_is_refreshed_before_use(
    router: respx.MockRouter, source: RedditSource, clock: Clock
) -> None:
    router.routes["token"].mock(return_value=httpx.Response(200, json=TOKEN | {"expires_in": 100}))
    router.routes["listing"].mock(return_value=single_page())
    ids(source.fetch(WINDOW))
    clock.advance(30)  # still inside the 100s lifetime minus the 60s safety margin
    ids(source.fetch(WINDOW))
    assert router.routes["token"].call_count == 1
    clock.advance(30)  # now within 60s of expiry
    ids(source.fetch(WINDOW))
    assert router.routes["token"].call_count == 2


def test_a_rejected_token_is_replaced_and_the_request_retried(
    router: respx.MockRouter, source: RedditSource
) -> None:
    router.routes["listing"].mock(side_effect=[httpx.Response(401), single_page()])
    assert ids(source.fetch(WINDOW)) == ["r1aaaa", "r2bbbb", "r3cccc"]
    assert router.routes["token"].call_count == 2


@pytest.mark.parametrize("status", [401, 403])
def test_rejected_client_credentials_fail_immediately(
    router: respx.MockRouter, source: RedditSource, status: int
) -> None:
    router.routes["token"].mock(return_value=httpx.Response(status))
    with pytest.raises(SourceError, match="REDDIT_CLIENT_ID"):
        ids(source.fetch(WINDOW))
    assert not router.routes["listing"].called


def test_a_malformed_token_response_is_a_source_error(
    router: respx.MockRouter, source: RedditSource
) -> None:
    router.routes["token"].mock(return_value=httpx.Response(200, json={"error": "invalid"}))
    with pytest.raises(SourceError, match="unexpected token response"):
        ids(source.fetch(WINDOW))


def test_secrets_never_appear_in_logs(
    router: respx.MockRouter, source: RedditSource, caplog: pytest.LogCaptureFixture
) -> None:
    configure_logging("DEBUG")
    with caplog.at_level(logging.DEBUG):
        ids(source.fetch(WINDOW))
    assert router.routes["token"].called
    output = " ".join(record.getMessage() for record in caplog.records)
    assert CLIENT_SECRET not in output
    assert ACCESS_TOKEN not in output


# -- rate limits and retries --------------------------------------------------------------


def test_a_429_waits_for_retry_after_then_succeeds(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["listing"].mock(
        side_effect=[httpx.Response(429, headers={"retry-after": "7"}), single_page()]
    )
    assert len(ids(source.fetch(WINDOW))) == 3
    assert sleeps == [7.0]


def test_a_429_without_retry_after_uses_the_ratelimit_reset_header(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["listing"].mock(
        side_effect=[httpx.Response(429, headers={"x-ratelimit-reset": "11"}), single_page()]
    )
    ids(source.fetch(WINDOW))
    assert sleeps == [11.0]


def test_an_excessive_retry_after_is_capped(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["listing"].mock(
        side_effect=[httpx.Response(429, headers={"retry-after": "99999"}), single_page()]
    )
    ids(source.fetch(WINDOW))
    assert sleeps == [MAX_WAIT_SECONDS]


def test_persistent_rate_limiting_raises_rate_limited(
    router: respx.MockRouter, source: RedditSource
) -> None:
    router.routes["listing"].mock(return_value=httpx.Response(429, headers={"retry-after": "1"}))
    with pytest.raises(RateLimited) as excinfo:
        ids(source.fetch(WINDOW))
    assert excinfo.value.retry_after == 1.0
    assert router.routes["listing"].call_count == 3  # max_attempts


def test_a_server_error_is_retried_with_backoff(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["listing"].mock(side_effect=[httpx.Response(503), single_page()])
    assert len(ids(source.fetch(WINDOW))) == 3
    assert len(sleeps) == 1
    assert 0 < sleeps[0] <= 30


def test_a_network_error_is_retried(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["listing"].mock(side_effect=[httpx.ConnectError("boom"), single_page()])
    assert len(ids(source.fetch(WINDOW))) == 3
    assert len(sleeps) == 1


def test_persistent_server_errors_raise_source_error(
    router: respx.MockRouter, source: RedditSource
) -> None:
    router.routes["listing"].mock(return_value=httpx.Response(500))
    with pytest.raises(SourceError, match="server error"):
        ids(source.fetch(WINDOW))
    assert router.routes["listing"].call_count == 3


@pytest.mark.parametrize("status", [403, 404])
def test_client_errors_fail_immediately_without_retrying(
    router: respx.MockRouter, source: RedditSource, status: int
) -> None:
    router.routes["listing"].mock(return_value=httpx.Response(status))
    with pytest.raises(SourceError, match=rf"HTTP {status}.*r/dataengineering"):
        ids(source.fetch(WINDOW))
    assert router.routes["listing"].call_count == 1


def test_an_exhausted_rate_budget_makes_the_client_pause_proactively(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["listing"].mock(
        return_value=single_page(**{"x-ratelimit-remaining": "0.0", "x-ratelimit-reset": "42"})
    )
    ids(source.fetch(WINDOW))
    assert sleeps == [42.0]


def test_a_healthy_rate_budget_does_not_pause(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["listing"].mock(
        return_value=single_page(**{"x-ratelimit-remaining": "540.0", "x-ratelimit-reset": "42"})
    )
    ids(source.fetch(WINDOW))
    assert sleeps == []


def test_a_garbled_ratelimit_header_is_ignored(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["listing"].mock(
        return_value=single_page(**{"x-ratelimit-remaining": "soon", "x-ratelimit-reset": "??"})
    )
    assert len(ids(source.fetch(WINDOW))) == 3
    assert sleeps == []


def test_a_network_error_on_the_token_endpoint_is_retried(
    router: respx.MockRouter, source: RedditSource, sleeps: list[float]
) -> None:
    router.routes["token"].mock(
        side_effect=[httpx.ConnectError("boom"), httpx.Response(200, json=TOKEN)]
    )
    assert len(ids(source.fetch(WINDOW))) == 4
    assert len(sleeps) == 1


def test_a_malformed_listing_is_a_source_error(
    router: respx.MockRouter, source: RedditSource
) -> None:
    router.routes["listing"].mock(return_value=httpx.Response(200, json={"unexpected": True}))
    with pytest.raises(SourceError, match="Unexpected listing shape"):
        ids(source.fetch(WINDOW))


# -- construction and lifecycle -----------------------------------------------------------


def configured_settings(monkeypatch: pytest.MonkeyPatch, **env: str) -> Settings:
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return Settings.from_env_file(None)


def test_from_settings_builds_a_source_when_credentials_are_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = configured_settings(
        monkeypatch,
        REDDIT_CLIENT_ID="id",
        REDDIT_CLIENT_SECRET="secret",  # noqa: S106
        REDDIT_USERNAME="tester",
    )
    built = RedditSource.from_settings(settings, subreddit="dbt")
    assert built is not None
    assert built.entity == "dbt"
    built.close()


def test_from_settings_returns_none_and_warns_when_not_configured(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    configure_logging("DEBUG")
    settings = configured_settings(
        monkeypatch,
        REDDIT_CLIENT_ID="REPLACE_ME_REDDIT_CLIENT_ID",
        REDDIT_USERNAME="tester",
    )
    with caplog.at_level(logging.WARNING):
        assert RedditSource.from_settings(settings, subreddit="dbt") is None
    payload = json.loads(caplog.records[-1].getMessage())
    assert payload["event"] == "reddit_source_disabled"
    assert payload["missing"] == ["REDDIT_CLIENT_ID", "REDDIT_CLIENT_SECRET"]


def test_from_settings_makes_no_network_calls_when_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = configured_settings(monkeypatch)
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as mock:
        assert RedditSource.from_settings(settings, subreddit="dbt") is None
    assert len(mock.calls) == 0


def test_context_manager_returns_the_source_and_leaves_an_injected_client_open() -> None:
    http = httpx.Client()
    with RedditSource(
        client_id="id",
        client_secret=CLIENT_SECRET,
        username="u",
        subreddit="dbt",
        http=http,
    ) as opened:
        assert opened.entity == "dbt"
    assert not http.is_closed
    http.close()
