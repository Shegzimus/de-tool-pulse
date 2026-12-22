"""Reddit source: a typed OAuth client for ``/r/{subreddit}/new``.

Uses Reddit's app-only OAuth flow (``client_credentials``): read-only access to public
data, no user password involved. Behaviour worth knowing:

* **Snapshots.** Each run scans the ``new`` listing back to the start of the window or
  the snapshot horizon (default 72 hours), whichever is further. A post is therefore
  observed on every run for three days, which is what produces score and comment-count
  time series. Reddit caps a listing at about 1000 posts, which comfortably covers
  three days of the subreddits this project reads.
* **Rate limits.** Reddit reports its budget in ``X-Ratelimit-*`` headers. The client
  sleeps proactively when the budget hits zero and honours ``Retry-After`` on 429s.
* **Retries.** Rate limits, 5xx responses, network errors and an expired token are
  retried with backoff. Anything else (403 private subreddit, 404, bad credentials)
  fails immediately with :class:`~pulse.errors.SourceError`.
"""

import time
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Self

import httpx
from pydantic import BaseModel, JsonValue, ValidationError
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from pulse import __version__
from pulse.config import OptionalSettingName, Settings
from pulse.errors import RateLimited, SourceError
from pulse.logging import get_logger
from pulse.models import RawRedditPost, SourceName
from pulse.sources.base import TimeWindow

TOKEN_URL = "https://www.reddit.com/api/v1/access_token"  # noqa: S105 - a URL, not a secret
API_BASE = "https://oauth.reddit.com"
PAGE_SIZE = 100
MAX_PAGES = 10  # Reddit listings stop after roughly 1000 posts
MAX_WAIT_SECONDS = 120.0
HTTP_UNAUTHORIZED = 401
HTTP_FORBIDDEN = 403
HTTP_TOO_MANY_REQUESTS = 429
HTTP_BAD_REQUEST = 400
HTTP_SERVER_ERROR = 500
TOKEN_EARLY_REFRESH = timedelta(seconds=60)

log = get_logger(__name__)


class _TransientError(SourceError):
    """A failure worth retrying (5xx, network error). Never escapes unless retries run out."""


class _TokenExpiredError(_TransientError):
    """The API rejected our token; fetch a new one and retry."""


class _Child(BaseModel):
    kind: str
    data: dict[str, JsonValue]


class _ListingData(BaseModel):
    after: str | None = None
    children: list[_Child]


class _Listing(BaseModel):
    data: _ListingData


class _TokenResponse(BaseModel):
    access_token: str
    expires_in: int


def _seconds(value: str | None) -> float | None:
    """Parse a header holding a number of seconds, or return None."""
    if value is None:
        return None
    try:
        return max(float(value), 0.0)
    except ValueError:
        return None


def _created_at(record: Mapping[str, JsonValue]) -> datetime | None:
    """Return a record's creation time, or None if it is missing or not a sane timestamp."""
    created = record.get("created_utc")
    if isinstance(created, bool) or not isinstance(created, int | float):
        return None
    try:
        return datetime.fromtimestamp(created, UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _retry_wait(state: RetryCallState) -> float:
    """Wait as long as the server asked, else back off exponentially with jitter."""
    error = state.outcome.exception() if state.outcome is not None else None
    if isinstance(error, RateLimited) and error.retry_after is not None:
        return min(error.retry_after, MAX_WAIT_SECONDS)
    return wait_exponential_jitter(initial=1.0, max=30.0)(state)


class RedditSource:
    """Reads one subreddit's ``new`` listing through Reddit's OAuth API."""

    def __init__(  # noqa: PLR0913 - explicit keyword-only configuration reads best here
        self,
        *,
        client_id: str,
        client_secret: str,
        username: str,
        subreddit: str,
        snapshot_window: timedelta = timedelta(hours=72),
        max_pages: int = MAX_PAGES,
        max_attempts: int = 5,
        http: httpx.Client | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        """Create a source for one subreddit. Nothing touches the network until ``fetch``."""
        self._client_id = client_id
        self._client_secret = client_secret
        self._subreddit = subreddit
        self._snapshot_window = snapshot_window
        self._max_pages = max_pages
        self._user_agent = f"python:pulse:{__version__} (by /u/{username})"
        self._owns_http = http is None
        self._http = (
            http if http is not None else httpx.Client(timeout=httpx.Timeout(30.0, connect=10.0))
        )
        self._clock = clock
        self._sleep = sleep
        self._token: str | None = None
        self._token_expires_at: datetime = datetime.min.replace(tzinfo=UTC)
        self._retrying = Retrying(
            retry=retry_if_exception_type((RateLimited, _TransientError)),
            stop=stop_after_attempt(max_attempts),
            wait=_retry_wait,
            sleep=sleep,
            reraise=True,
        )

    @classmethod
    def from_settings(cls, settings: Settings, *, subreddit: str) -> Self | None:
        """Build a source from settings, or return None (with a warning) if not configured.

        Reddit closed self-service API access in 2025, so the project must keep working
        without it: callers treat None as "skip this source".
        """
        required: tuple[OptionalSettingName, ...] = (
            "reddit_client_id",
            "reddit_client_secret",
            "reddit_username",
        )
        missing = [name.upper() for name in required if not settings.is_configured(name)]
        if missing:
            log.warning("reddit_source_disabled", missing=missing, subreddit=subreddit)
            return None
        return cls(
            client_id=settings.require("reddit_client_id"),
            client_secret=settings.require("reddit_client_secret"),
            username=settings.require("reddit_username"),
            subreddit=subreddit,
            snapshot_window=timedelta(hours=settings.reddit_snapshot_window_hours),
        )

    # -- Source protocol -----------------------------------------------------------------

    @property
    def name(self) -> SourceName:
        """Source identifier."""
        return "reddit"

    @property
    def entity(self) -> str:
        """The subreddit this instance reads."""
        return self._subreddit

    @property
    def contract(self) -> type[RawRedditPost]:
        """Raw records must satisfy :class:`~pulse.models.RawRedditPost`."""
        return RawRedditPost

    def fetch(self, window: TimeWindow) -> Iterator[dict[str, JsonValue]]:
        """Yield posts created before ``window.end`` and not older than the lookback.

        The lookback reaches back to ``window.start`` or the snapshot horizon before
        ``window.end``, whichever is earlier. Posts are yielded newest first, once each.
        Pagination is lazy, so stopping early stops the API calls.
        """
        cutoff = min(window.start, window.end - self._snapshot_window)
        seen: set[str] = set()
        after: str | None = None
        for _ in range(self._max_pages):
            listing = self._get_listing(after)
            reached_cutoff = False
            for child in listing.data.children:
                if child.kind != "t3":
                    continue
                created = _created_at(child.data)
                if created is not None and created >= window.end:
                    continue
                if created is not None and created < cutoff:
                    reached_cutoff = True
                    continue
                post_id = child.data.get("id")
                if isinstance(post_id, str):
                    if post_id in seen:
                        continue
                    seen.add(post_id)
                yield child.data
            after = listing.data.after
            if reached_cutoff or after is None:
                return

    # -- Lifecycle -----------------------------------------------------------------------

    def close(self) -> None:
        """Close the HTTP client if this instance created it."""
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> Self:
        """Support ``with RedditSource(...) as source``."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close on leaving the ``with`` block."""
        self.close()

    # -- HTTP ----------------------------------------------------------------------------

    def _get_listing(self, after: str | None) -> _Listing:
        params: dict[str, str | int] = {"limit": PAGE_SIZE, "raw_json": 1}
        if after is not None:
            params["after"] = after
        response = self._retrying(self._get_once, f"{API_BASE}/r/{self._subreddit}/new", params)
        try:
            listing = _Listing.model_validate_json(response.content)
        except ValidationError as error:
            problems = error.error_count()
            msg = f"Unexpected listing shape from r/{self._subreddit} ({problems} problems)"
            raise SourceError(msg) from error
        log.info(
            "reddit_page_fetched",
            subreddit=self._subreddit,
            count=len(listing.data.children),
            has_more=listing.data.after is not None,
        )
        return listing

    def _get_once(self, url: str, params: Mapping[str, str | int]) -> httpx.Response:
        token = self._ensure_token()
        try:
            response = self._http.get(
                url,
                params=params,
                headers={"Authorization": f"bearer {token}", "User-Agent": self._user_agent},
            )
        except httpx.TransportError as error:
            msg = f"Network error talking to Reddit: {type(error).__name__}"
            raise _TransientError(msg) from error
        self._raise_for_status(response)
        self._throttle(response)
        return response

    def _ensure_token(self) -> str:
        if self._token is not None and self._clock() < self._token_expires_at - TOKEN_EARLY_REFRESH:
            return self._token
        try:
            response = self._http.post(
                TOKEN_URL,
                auth=(self._client_id, self._client_secret),
                data={"grant_type": "client_credentials"},
                headers={"User-Agent": self._user_agent},
            )
        except httpx.TransportError as error:
            msg = f"Network error getting a Reddit token: {type(error).__name__}"
            raise _TransientError(msg) from error
        if response.status_code in (HTTP_UNAUTHORIZED, HTTP_FORBIDDEN):
            msg = (
                "Reddit rejected the client credentials. "
                "Check REDDIT_CLIENT_ID and REDDIT_CLIENT_SECRET."
            )
            raise SourceError(msg)
        self._raise_for_status(response)
        try:
            token = _TokenResponse.model_validate_json(response.content)
        except ValidationError as error:
            msg = "Reddit returned an unexpected token response"
            raise SourceError(msg) from error
        self._token = token.access_token
        self._token_expires_at = self._clock() + timedelta(seconds=token.expires_in)
        log.info("reddit_token_acquired", expires_in=token.expires_in)
        return self._token

    def _raise_for_status(self, response: httpx.Response) -> None:
        status = response.status_code
        if status == HTTP_TOO_MANY_REQUESTS:
            retry_after = _seconds(response.headers.get("retry-after"))
            if retry_after is None:
                retry_after = _seconds(response.headers.get("x-ratelimit-reset"))
            log.warning("reddit_rate_limited", retry_after=retry_after)
            msg = "Reddit rate limit hit (HTTP 429)"
            raise RateLimited(msg, retry_after=retry_after)
        if status == HTTP_UNAUTHORIZED:
            self._token = None
            msg = "Reddit rejected the access token"
            raise _TokenExpiredError(msg)
        if status >= HTTP_SERVER_ERROR:
            msg = f"Reddit server error (HTTP {status})"
            raise _TransientError(msg)
        if status >= HTTP_BAD_REQUEST:
            msg = f"Reddit request failed (HTTP {status}) for r/{self._subreddit}"
            raise SourceError(msg)

    def _throttle(self, response: httpx.Response) -> None:
        """Sleep until the rate-limit window resets if the remaining budget is spent."""
        remaining = _seconds(response.headers.get("x-ratelimit-remaining"))
        reset = _seconds(response.headers.get("x-ratelimit-reset"))
        if remaining is not None and remaining < 1 and reset is not None:
            wait = min(reset, MAX_WAIT_SECONDS)
            log.info("reddit_throttling", sleep_seconds=wait)
            self._sleep(wait)
