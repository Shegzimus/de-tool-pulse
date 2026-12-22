"""HTTP retry and error mapping shared by every source.

One policy for all sources: rate limits (429), server errors (5xx) and network errors
are *transient* and retried with backoff, honouring the server's ``Retry-After`` when it
gives one. Any other 4xx is a real error and fails immediately.
"""

from collections.abc import Callable

import httpx
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from pulse.errors import RateLimited, SourceError
from pulse.logging import get_logger

MAX_WAIT_SECONDS = 120.0
HTTP_BAD_REQUEST = 400
HTTP_TOO_MANY_REQUESTS = 429
HTTP_SERVER_ERROR = 500

log = get_logger(__name__)


class TransientError(SourceError):
    """A failure worth retrying (5xx, network error). Escapes only when retries run out."""


def parse_seconds(value: str | None) -> float | None:
    """Parse a header holding a number of seconds, or return None if absent or garbled."""
    if value is None:
        return None
    try:
        return max(float(value), 0.0)
    except ValueError:
        return None


def retry_wait(state: RetryCallState) -> float:
    """Wait as long as the server asked, else back off exponentially with jitter."""
    error = state.outcome.exception() if state.outcome is not None else None
    if isinstance(error, RateLimited) and error.retry_after is not None:
        return min(error.retry_after, MAX_WAIT_SECONDS)
    return wait_exponential_jitter(initial=1.0, max=30.0)(state)


def make_retrying(*, max_attempts: int, sleep: Callable[[float], None]) -> Retrying:
    """Build the shared retry policy. ``sleep`` is injectable so tests never wait."""
    return Retrying(
        retry=retry_if_exception_type((RateLimited, TransientError)),
        stop=stop_after_attempt(max_attempts),
        wait=retry_wait,
        sleep=sleep,
        reraise=True,
    )


def raise_for_status(response: httpx.Response, *, target: str) -> None:
    """Map an HTTP response onto the project's error types.

    Args:
        response: The response to inspect.
        target: Human-readable description of what was called, used in messages.

    Raises:
        RateLimited: On 429, carrying ``Retry-After`` (or ``X-Ratelimit-Reset``) if sent.
        TransientError: On 5xx.
        SourceError: On any other 4xx.
    """
    status = response.status_code
    if status == HTTP_TOO_MANY_REQUESTS:
        retry_after = parse_seconds(response.headers.get("retry-after"))
        if retry_after is None:
            retry_after = parse_seconds(response.headers.get("x-ratelimit-reset"))
        log.warning("source_rate_limited", target=target, retry_after=retry_after)
        msg = f"{target} rate limit hit (HTTP 429)"
        raise RateLimited(msg, retry_after=retry_after)
    if status >= HTTP_SERVER_ERROR:
        msg = f"{target} server error (HTTP {status})"
        raise TransientError(msg)
    if status >= HTTP_BAD_REQUEST:
        msg = f"Request to {target} failed (HTTP {status})"
        raise SourceError(msg)
