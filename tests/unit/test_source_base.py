from datetime import UTC, datetime, timedelta, timezone

import pytest

from pulse.sources.base import TimeWindow

START = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
END = datetime(2026, 12, 22, 6, 0, tzinfo=UTC)


def test_window_is_half_open() -> None:
    window = TimeWindow(START, END)
    assert window.contains(START)
    assert window.contains(END - timedelta(seconds=1))
    assert not window.contains(END)
    assert not window.contains(START - timedelta(seconds=1))


def test_window_works_across_time_zones() -> None:
    plus_two = timezone(timedelta(hours=2))
    window = TimeWindow(START, END)
    assert window.contains(datetime(2026, 12, 22, 2, 0, tzinfo=plus_two))  # 00:00 UTC


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (datetime(2026, 12, 22, 0, 0), END),  # noqa: DTZ001
        (START, datetime(2026, 12, 22, 6, 0)),  # noqa: DTZ001
    ],
)
def test_naive_bounds_are_rejected(start: datetime, end: datetime) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        TimeWindow(start, end)


@pytest.mark.parametrize("end", [START, START - timedelta(hours=1)])
def test_empty_or_inverted_window_is_rejected(end: datetime) -> None:
    with pytest.raises(ValueError, match="before end"):
        TimeWindow(START, end)
