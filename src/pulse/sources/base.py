"""The contract every data source implements.

A source only fetches and yields *raw* records (decoded JSON objects). It does not
validate them and never drops one it does not like: validation and quarantine are a
separate, shared step (:mod:`pulse.quality.quarantine`) so every source is held to
its contract the same way.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from pydantic import JsonValue

from pulse.models import RawModel, SourceName


@dataclass(frozen=True, slots=True)
class TimeWindow:
    """A half-open interval ``[start, end)`` of timezone-aware datetimes.

    Maps onto an Airflow data interval, so re-running a window is deterministic.
    """

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        """Reject naive datetimes and empty or inverted intervals."""
        if self.start.tzinfo is None or self.end.tzinfo is None:
            msg = "TimeWindow bounds must be timezone-aware"
            raise ValueError(msg)
        if self.start >= self.end:
            msg = f"TimeWindow start must be before end, got {self.start} >= {self.end}"
            raise ValueError(msg)

    def contains(self, moment: datetime) -> bool:
        """Return True if ``moment`` falls in ``[start, end)``."""
        return self.start <= moment < self.end


class Source[T: RawModel](Protocol):
    """A place records come from."""

    @property
    def name(self) -> SourceName:
        """Source identifier, used in envelopes and storage keys."""
        ...

    @property
    def entity(self) -> str:
        """Which slice of the source this instance reads, for example a subreddit."""
        ...

    @property
    def contract(self) -> type[T]:
        """The model raw records must satisfy."""
        ...

    def fetch(self, window: TimeWindow) -> Iterator[dict[str, JsonValue]]:
        """Yield raw records relevant to ``window``, lazily."""
        ...
