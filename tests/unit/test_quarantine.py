from datetime import UTC, datetime

import pytest
from pydantic import JsonValue

from pulse.errors import ContractViolation
from pulse.models import RawHNStory, RawRedditPost
from pulse.quality.quarantine import (
    ValidationOutcome,
    enforce_rejection_limit,
    validate_records,
)
from tests.unit.conftest import PayloadFactory

STAMP = datetime(2026, 12, 22, 6, 0, tzinfo=UTC)


def run(records: list[dict[str, JsonValue]]) -> ValidationOutcome[RawRedditPost]:
    return validate_records(
        records, RawRedditPost, source="reddit", run_id="run-1", rejected_at=STAMP
    )


def test_valid_and_invalid_records_are_separated(reddit_payload: PayloadFactory) -> None:
    outcome = run(
        [
            reddit_payload(id="a"),
            reddit_payload(id="b", num_comments=-5),
            reddit_payload(id="c"),
        ]
    )
    assert [post.id for post in outcome.valid] == ["a", "c"]
    assert len(outcome.rejected) == 1
    assert outcome.total == 3


def test_a_rejected_record_keeps_the_original_data_and_the_reasons(
    reddit_payload: PayloadFactory,
) -> None:
    bad = reddit_payload(id="b", num_comments=-5, edited=True)
    rejected = run([bad]).rejected[0]
    assert rejected.record == bad
    assert rejected.source == "reddit"
    assert rejected.run_id == "run-1"
    assert rejected.rejected_at == STAMP
    assert any(error.startswith("num_comments:") for error in rejected.errors)
    assert any(error.startswith("edited") for error in rejected.errors)


def test_error_messages_do_not_echo_the_offending_input(
    reddit_payload: PayloadFactory,
) -> None:
    rejected = run([reddit_payload(score="a-very-specific-bad-value")]).rejected[0]
    assert "a-very-specific-bad-value" not in " ".join(rejected.errors)


def test_a_missing_field_is_reported_by_name(reddit_payload: PayloadFactory) -> None:
    record = reddit_payload()
    del record["subreddit"]
    assert run([record]).rejected[0].errors == ["subreddit: Field required"]


def test_rejected_at_defaults_to_an_aware_utc_now(reddit_payload: PayloadFactory) -> None:
    outcome = validate_records(
        [reddit_payload(score="bad")], RawRedditPost, source="reddit", run_id="run-1"
    )
    stamp = outcome.rejected[0].rejected_at
    assert stamp.tzinfo is not None
    assert abs((datetime.now(UTC) - stamp).total_seconds()) < 60


def test_works_for_other_contracts(hn_payload: PayloadFactory) -> None:
    outcome = validate_records(
        [hn_payload(), hn_payload(objectID="")],
        RawHNStory,
        source="hackernews",
        run_id="run-2",
    )
    assert len(outcome.valid) == 1
    assert len(outcome.rejected) == 1


def test_empty_batch_has_zero_ratio_and_never_raises() -> None:
    outcome = run([])
    assert outcome.rejected_ratio == 0.0
    enforce_rejection_limit(outcome, 0.0)


def batch(good: int, bad: int, factory: PayloadFactory) -> ValidationOutcome[RawRedditPost]:
    records = [factory(id=f"good-{i}") for i in range(good)]
    records += [factory(id=f"bad-{i}", num_comments=-1) for i in range(bad)]
    return run(records)


def test_ratio_exactly_at_the_limit_passes(reddit_payload: PayloadFactory) -> None:
    outcome = batch(good=19, bad=1, factory=reddit_payload)
    assert outcome.rejected_ratio == pytest.approx(0.05)
    enforce_rejection_limit(outcome, 0.05)


def test_ratio_above_the_limit_raises_with_counts_in_the_message(
    reddit_payload: PayloadFactory,
) -> None:
    outcome = batch(good=18, bad=2, factory=reddit_payload)
    with pytest.raises(ContractViolation, match=r"2 of 20 records \(10\.0%\).*5\.0% limit"):
        enforce_rejection_limit(outcome, 0.05)


def test_a_batch_that_is_entirely_bad_raises(reddit_payload: PayloadFactory) -> None:
    with pytest.raises(ContractViolation):
        enforce_rejection_limit(batch(good=0, bad=3, factory=reddit_payload), 0.05)


def test_zero_tolerance_rejects_any_bad_record(reddit_payload: PayloadFactory) -> None:
    with pytest.raises(ContractViolation):
        enforce_rejection_limit(batch(good=99, bad=1, factory=reddit_payload), 0.0)
