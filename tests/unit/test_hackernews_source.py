import itertools
import json
import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import respx
from pydantic import JsonValue

from pulse.config import Settings
from pulse.errors import ConfigError, RateLimited, SourceError
from pulse.models import RawHNStory
from pulse.quality.quarantine import validate_records
from pulse.sources.base import TimeWindow
from pulse.sources.hackernews import SEARCH_URL, HackerNewsSource
from pulse.taxonomy import Taxonomy, default_taxonomy_path
from tests.unit.conftest import requests_to

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "hackernews"
NOW = datetime(2026, 12, 22, 6, 0, tzinfo=UTC)
WINDOW = TimeWindow(NOW - timedelta(hours=6), NOW)
HITS: list[dict[str, JsonValue]] = json.loads((FIXTURES / "hits.json").read_text())
FILTER = re.compile(r"created_at_i>=(\d+),created_at_i<(\d+)")


def created_at(hit: dict[str, JsonValue]) -> int:
    value = hit["created_at_i"]
    assert isinstance(value, int)
    return value


def algolia(request: httpx.Request) -> httpx.Response:
    """Behave like Algolia: apply the requested half-open time range, newest first."""
    match = FILTER.fullmatch(request.url.params["numericFilters"])
    assert match is not None
    low, high = int(match[1]), int(match[2])
    chosen = sorted(
        (hit for hit in HITS if low <= created_at(hit) < high), key=created_at, reverse=True
    )
    return httpx.Response(200, json={"hits": chosen, "nbPages": 1, "page": 0})


def one_page(hits: list[dict[str, JsonValue]], *, pages: int = 1) -> httpx.Response:
    return httpx.Response(200, json={"hits": hits, "nbPages": pages, "page": 0})


@pytest.fixture(scope="module")
def taxonomy() -> Taxonomy:
    return Taxonomy.from_csv(default_taxonomy_path())


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as mock:
        mock.get(SEARCH_URL, name="search").mock(side_effect=algolia)
        yield mock


@pytest.fixture
def sleeps() -> list[float]:
    return []


@pytest.fixture
def source(taxonomy: Taxonomy, sleeps: list[float]) -> Iterator[HackerNewsSource]:
    with httpx.Client() as http:
        yield HackerNewsSource(taxonomy=taxonomy, http=http, sleep=sleeps.append, max_attempts=3)


def ids(records: Iterator[dict[str, JsonValue]] | list[dict[str, JsonValue]]) -> list[str]:
    return [str(record["objectID"]) for record in records]


def filters(router: respx.MockRouter) -> list[tuple[int, int]]:
    result: list[tuple[int, int]] = []
    for request in requests_to(router, "search"):
        match = FILTER.fullmatch(request.url.params["numericFilters"])
        assert match is not None
        result.append((int(match[1]), int(match[2])))
    return result


def test_exposes_the_source_protocol(source: HackerNewsSource) -> None:
    assert source.name == "hackernews"
    assert source.entity == "stories"
    assert source.contract is RawHNStory


# -- relevance and the snapshot horizon ---------------------------------------------------


def test_yields_only_stories_that_mention_taxonomy_tools_newest_first(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    result = ids(source.fetch(WINDOW))
    # 40000002 cats, 40000004 "spark joy", 40000006 "tip of the iceberg", 40000008 Franz Kafka
    # are irrelevant. 40000010 is relevant but 100h old, beyond the 72h horizon.
    assert result == ["40000001", "40000011", "40000003", "40000005", "40000007", "40000009"]
    assert router.routes["search"].called


def test_a_tool_mentioned_only_in_the_url_counts(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    assert "40000009" in ids(source.fetch(WINDOW))  # title says nothing, URL is duckdb.org
    assert router.routes["search"].called


def test_a_story_with_no_usable_title_is_passed_through_for_quarantine(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    records = list(source.fetch(WINDOW))
    assert "40000007" in ids(records)
    outcome = validate_records(records, source.contract, source="hackernews", run_id="run-1")
    assert [r.record["objectID"] for r in outcome.rejected] == ["40000007"]
    assert len(outcome.valid) == 5
    assert router.routes["search"].called


def test_yielded_stories_keep_source_field_names(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    first = next(iter(source.fetch(WINDOW)))
    assert first["objectID"] == "40000001"
    assert first["_tags"] == ["story", "author_fixture_author", "story_40000001"]
    assert RawHNStory.model_validate(first).tags[0] == "story"
    assert router.routes["search"].called


# -- chunking -----------------------------------------------------------------------------


def test_lookback_is_split_into_contiguous_half_open_chunks_newest_first(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    ids(source.fetch(WINDOW))
    chunks = filters(router)
    assert len(chunks) == 12  # 72h horizon in 6h chunks
    assert chunks[0][1] == int(NOW.timestamp())
    assert chunks[-1][0] == int((NOW - timedelta(hours=72)).timestamp())
    for newer, older in itertools.pairwise(chunks):
        assert older[1] == newer[0]  # no gap and no overlap
    assert all(end - start == 6 * 3600 for start, end in chunks)


def test_a_story_exactly_on_a_chunk_boundary_is_returned_once(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    result = ids(source.fetch(WINDOW))
    assert result.count("40000011") == 1  # created exactly 6h before the window end
    assert router.routes["search"].called


def test_stories_newer_than_the_window_end_are_excluded(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    window = TimeWindow(NOW - timedelta(hours=9), NOW - timedelta(hours=3))
    result = ids(source.fetch(window))
    assert "40000001" not in result  # 1h old
    assert "40000003" in result  # 8h old
    assert router.routes["search"].called


def test_a_window_starting_before_the_horizon_reaches_back_further(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    window = TimeWindow(NOW - timedelta(hours=120), NOW)
    result = ids(source.fetch(window))
    assert "40000010" in result  # 100h old
    assert len(filters(router)) == 20


def test_chunks_that_do_not_divide_the_lookback_evenly_are_clipped(
    taxonomy: Taxonomy, router: respx.MockRouter
) -> None:
    with httpx.Client() as http:
        uneven = HackerNewsSource(
            taxonomy=taxonomy,
            snapshot_window=timedelta(hours=10),
            chunk=timedelta(hours=6),
            http=http,
        )
        list(uneven.fetch(WINDOW))
    chunks = filters(router)
    assert [(end - start) // 3600 for start, end in chunks] == [6, 4]


def test_stories_repeated_across_chunks_are_yielded_once(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    repeated = [hit for hit in HITS if hit["objectID"] == "40000001"]
    router.routes["search"].mock(return_value=one_page(repeated))
    assert ids(source.fetch(WINDOW)) == ["40000001"]
    assert router.routes["search"].call_count == 12


# -- pagination and laziness --------------------------------------------------------------


def test_every_page_of_a_chunk_is_requested(taxonomy: Taxonomy, router: respx.MockRouter) -> None:
    router.routes["search"].mock(return_value=one_page([], pages=3))
    with httpx.Client() as http:
        small = HackerNewsSource(taxonomy=taxonomy, snapshot_window=timedelta(hours=6), http=http)
        list(small.fetch(WINDOW))
    pages = [request.url.params["page"] for request in requests_to(router, "search")]
    assert pages == ["0", "1", "2"]


def test_max_pages_bounds_the_requests_for_a_chunk(
    taxonomy: Taxonomy, router: respx.MockRouter
) -> None:
    router.routes["search"].mock(return_value=one_page([], pages=100))
    with httpx.Client() as http:
        capped = HackerNewsSource(
            taxonomy=taxonomy, snapshot_window=timedelta(hours=6), max_pages=2, http=http
        )
        list(capped.fetch(WINDOW))
    assert router.routes["search"].call_count == 2


def test_fetch_is_lazy(router: respx.MockRouter, source: HackerNewsSource) -> None:
    first = list(itertools.islice(source.fetch(WINDOW), 1))
    assert ids(first) == ["40000001"]
    assert router.routes["search"].call_count == 1


def test_requests_ask_for_stories_with_the_maximum_page_size(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    ids(itertools.islice(source.fetch(WINDOW), 1))
    request = requests_to(router, "search")[0]
    assert request.url.params["tags"] == "story"
    assert request.url.params["hitsPerPage"] == "1000"
    assert request.headers["user-agent"] == "pulse/0.1.0"


# -- retries and errors -------------------------------------------------------------------


def test_a_429_waits_for_retry_after_then_succeeds(
    router: respx.MockRouter, source: HackerNewsSource, sleeps: list[float]
) -> None:
    router.routes["search"].mock(
        side_effect=[httpx.Response(429, headers={"retry-after": "5"}), one_page(HITS[:1])]
    )
    assert ids(itertools.islice(source.fetch(WINDOW), 1)) == ["40000001"]
    assert sleeps == [5.0]


def test_server_and_network_errors_are_retried(
    router: respx.MockRouter, source: HackerNewsSource, sleeps: list[float]
) -> None:
    router.routes["search"].mock(
        side_effect=[httpx.Response(502), httpx.ConnectError("boom"), one_page(HITS[:1])]
    )
    assert ids(itertools.islice(source.fetch(WINDOW), 1)) == ["40000001"]
    assert len(sleeps) == 2


def test_persistent_server_errors_raise_source_error(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    router.routes["search"].mock(return_value=httpx.Response(500))
    with pytest.raises(SourceError, match="Hacker News server error"):
        ids(source.fetch(WINDOW))
    assert router.routes["search"].call_count == 3


def test_persistent_rate_limiting_raises_rate_limited(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    router.routes["search"].mock(return_value=httpx.Response(429))
    with pytest.raises(RateLimited):
        ids(source.fetch(WINDOW))


def test_client_errors_fail_immediately(router: respx.MockRouter, source: HackerNewsSource) -> None:
    router.routes["search"].mock(return_value=httpx.Response(400))
    with pytest.raises(SourceError, match=r"HTTP 400"):
        ids(source.fetch(WINDOW))
    assert router.routes["search"].call_count == 1


def test_a_malformed_response_is_a_source_error(
    router: respx.MockRouter, source: HackerNewsSource
) -> None:
    router.routes["search"].mock(return_value=httpx.Response(200, json={"unexpected": True}))
    with pytest.raises(SourceError, match="Unexpected Hacker News response"):
        ids(source.fetch(WINDOW))


# -- construction -------------------------------------------------------------------------


def test_from_settings_loads_the_taxonomy_from_the_configured_path(
    monkeypatch: pytest.MonkeyPatch, router: respx.MockRouter
) -> None:
    monkeypatch.setenv("HN_SNAPSHOT_WINDOW_HOURS", "12")
    built = HackerNewsSource.from_settings(Settings.from_env_file(None))
    with built:
        ids(built.fetch(WINDOW))
    assert len(filters(router)) == 2  # 12h horizon in 6h chunks


def test_from_settings_with_a_bad_taxonomy_path_is_a_config_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("TAXONOMY_PATH", str(tmp_path / "missing.csv"))
    with pytest.raises(ConfigError, match="Cannot read taxonomy file"):
        HackerNewsSource.from_settings(Settings.from_env_file(None))


def test_a_non_positive_chunk_is_rejected(taxonomy: Taxonomy) -> None:
    with pytest.raises(ValueError, match="chunk must be a positive duration"):
        HackerNewsSource(taxonomy=taxonomy, chunk=timedelta(0))


def test_context_manager_leaves_an_injected_client_open(taxonomy: Taxonomy) -> None:
    http = httpx.Client()
    with HackerNewsSource(taxonomy=taxonomy, http=http) as opened:
        assert opened.entity == "stories"
    assert not http.is_closed
    http.close()
