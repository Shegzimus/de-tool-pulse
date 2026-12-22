"""Hacker News source, through the public Algolia search API (no authentication).

* **Snapshots.** Like the Reddit source, each run looks back to the start of the window or
  the snapshot horizon (default 72 hours), whichever is further, so a story's points and
  comment count are observed on every run while it is fresh.
* **Chunking.** Algolia returns at most 1000 hits per query, and three days of Hacker News
  stories exceed that. The lookback is therefore split into short chunks (default 6 hours),
  each of which fits comfortably under the cap, and fetched newest first.
* **Relevance.** Hacker News is a general site, so most stories are irrelevant. Only
  stories whose title, text or URL mention a tool from the taxonomy are yielded. A record
  whose title is missing or malformed cannot be judged, so it is passed through for the
  contract step to quarantine rather than silently discarded.
"""

import time
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta
from types import TracebackType
from typing import Self

import httpx
from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError

from pulse import __version__
from pulse.config import Settings
from pulse.errors import SourceError
from pulse.logging import get_logger
from pulse.models import RawHNStory, SourceName
from pulse.sources.base import TimeWindow
from pulse.sources.retry import TransientError, make_retrying, raise_for_status
from pulse.taxonomy import Taxonomy

SEARCH_URL = "https://hn.algolia.com/api/v1/search_by_date"
PAGE_SIZE = 1000  # Algolia's maximum

log = get_logger(__name__)


class _SearchResponse(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    hits: list[dict[str, JsonValue]]
    nb_pages: int = Field(alias="nbPages")


def _chunks(
    cutoff: datetime, end: datetime, step: timedelta
) -> Iterator[tuple[datetime, datetime]]:
    """Split ``[cutoff, end)`` into contiguous half-open chunks, newest first."""
    chunk_end = end
    while chunk_end > cutoff:
        chunk_start = max(cutoff, chunk_end - step)
        yield chunk_start, chunk_end
        chunk_end = chunk_start


class HackerNewsSource:
    """Reads Hacker News stories that mention tools from the taxonomy."""

    def __init__(  # noqa: PLR0913 - explicit keyword-only configuration reads best here
        self,
        *,
        taxonomy: Taxonomy,
        snapshot_window: timedelta = timedelta(hours=72),
        chunk: timedelta = timedelta(hours=6),
        page_size: int = PAGE_SIZE,
        max_pages: int = 5,
        max_attempts: int = 5,
        http: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        """Create the source. Nothing touches the network until ``fetch``."""
        if chunk <= timedelta(0):
            msg = "chunk must be a positive duration"
            raise ValueError(msg)
        self._taxonomy = taxonomy
        self._snapshot_window = snapshot_window
        self._chunk = chunk
        self._page_size = page_size
        self._max_pages = max_pages
        self._owns_http = http is None
        self._http = (
            http if http is not None else httpx.Client(timeout=httpx.Timeout(30.0, connect=10.0))
        )
        self._retrying = make_retrying(max_attempts=max_attempts, sleep=sleep)

    @classmethod
    def from_settings(cls, settings: Settings) -> Self:
        """Build a source from settings. Needs no credentials, so it is always available."""
        return cls(
            taxonomy=Taxonomy.from_csv(settings.taxonomy_path),
            snapshot_window=timedelta(hours=settings.hn_snapshot_window_hours),
        )

    # -- Source protocol -----------------------------------------------------------------

    @property
    def name(self) -> SourceName:
        """Source identifier."""
        return "hackernews"

    @property
    def entity(self) -> str:
        """Hacker News has one stream of stories."""
        return "stories"

    @property
    def contract(self) -> type[RawHNStory]:
        """Raw records must satisfy :class:`~pulse.models.RawHNStory`."""
        return RawHNStory

    def fetch(self, window: TimeWindow) -> Iterator[dict[str, JsonValue]]:
        """Yield relevant stories created before ``window.end`` within the lookback.

        Stories are yielded newest first, once each. Fetching is lazy, so stopping early
        stops the API calls.
        """
        cutoff = min(window.start, window.end - self._snapshot_window)
        seen: set[str] = set()
        for chunk_start, chunk_end in _chunks(cutoff, window.end, self._chunk):
            yield from self._fetch_chunk(chunk_start, chunk_end, seen)

    # -- Lifecycle -----------------------------------------------------------------------

    def close(self) -> None:
        """Close the HTTP client if this instance created it."""
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> Self:
        """Support ``with HackerNewsSource(...) as source``."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close on leaving the ``with`` block."""
        self.close()

    # -- Internals -----------------------------------------------------------------------

    def _is_relevant(self, hit: dict[str, JsonValue]) -> bool:
        if not isinstance(hit.get("title"), str):
            return True  # cannot be judged: let the contract step quarantine it
        text = " ".join(
            value
            for key in ("title", "story_text", "url")
            if isinstance(value := hit.get(key), str)
        )
        return self._taxonomy.mentions_any(text)

    def _fetch_chunk(
        self, chunk_start: datetime, chunk_end: datetime, seen: set[str]
    ) -> Iterator[dict[str, JsonValue]]:
        first, last = int(chunk_start.timestamp()), int(chunk_end.timestamp())
        numeric_filters = f"created_at_i>={first},created_at_i<{last}"
        for page in range(self._max_pages):
            result = self._search({"numericFilters": numeric_filters, "page": page})
            kept = 0
            for hit in result.hits:
                if not self._is_relevant(hit):
                    continue
                story_id = hit.get("objectID")
                if isinstance(story_id, str):
                    if story_id in seen:
                        continue
                    seen.add(story_id)
                kept += 1
                yield hit
            log.info(
                "hn_page_fetched",
                chunk_start=chunk_start.isoformat(),
                page=page,
                hits=len(result.hits),
                kept=kept,
            )
            if page + 1 >= result.nb_pages:
                return

    def _search(self, extra: dict[str, str | int]) -> _SearchResponse:
        params: dict[str, str | int] = {"tags": "story", "hitsPerPage": self._page_size, **extra}
        response = self._retrying(self._get_once, params)
        try:
            return _SearchResponse.model_validate_json(response.content)
        except ValidationError as error:
            msg = f"Unexpected Hacker News response ({error.error_count()} problems)"
            raise SourceError(msg) from error

    def _get_once(self, params: dict[str, str | int]) -> httpx.Response:
        try:
            response = self._http.get(
                SEARCH_URL, params=params, headers={"User-Agent": f"pulse/{__version__}"}
            )
        except httpx.TransportError as error:
            msg = f"Network error talking to Hacker News: {type(error).__name__}"
            raise TransientError(msg) from error
        raise_for_status(response, target="Hacker News")
        return response
