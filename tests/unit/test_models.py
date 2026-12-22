import json
from datetime import UTC, datetime

import pytest
from pydantic import JsonValue, ValidationError

from pulse.models import SCHEMA_VERSION, Envelope, RawHNStory, RawRedditPost
from tests.unit.conftest import PayloadFactory

EDIT_TIMESTAMP = 1730698765.0


def test_valid_reddit_post_parses(reddit_payload: PayloadFactory) -> None:
    post = RawRedditPost.model_validate(reddit_payload())
    assert post.id == "1gih13v"
    assert post.score == 99
    assert post.edited is False
    assert post.upvote_ratio == 0.96


def test_edited_timestamp_is_preserved_not_replaced_with_the_most_common_value(
    reddit_payload: PayloadFactory,
) -> None:
    """Regression test for the 2024 bug.

    The old transform replaced any `edited` value that was not True or False with the
    column's most common value (False), so every edited post was recorded as unedited.
    """
    post = RawRedditPost.model_validate(reddit_payload(edited=EDIT_TIMESTAMP))
    assert post.edited == EDIT_TIMESTAMP
    assert post.model_dump()["edited"] == EDIT_TIMESTAMP


@pytest.mark.parametrize("edited", [True, "yes", None, "1730698765"])
def test_edited_rejects_true_and_non_numeric_values(
    reddit_payload: PayloadFactory, edited: JsonValue
) -> None:
    with pytest.raises(ValidationError):
        RawRedditPost.model_validate(reddit_payload(edited=edited))


def test_deleted_author_is_allowed(reddit_payload: PayloadFactory) -> None:
    assert RawRedditPost.model_validate(reddit_payload(author=None)).author is None


@pytest.mark.parametrize(
    "overrides",
    [
        {"id": ""},
        {"num_comments": -1},
        {"upvote_ratio": 1.2},
        {"upvote_ratio": -0.1},
        {"created_utc": 0},
        {"score": "lots"},
        {"over_18": "maybe"},
        {"subreddit": ""},
    ],
)
def test_contract_violations_are_rejected(
    reddit_payload: PayloadFactory, overrides: dict[str, JsonValue]
) -> None:
    with pytest.raises(ValidationError):
        RawRedditPost.model_validate(reddit_payload(**overrides))


def test_missing_required_field_is_rejected(reddit_payload: PayloadFactory) -> None:
    payload = reddit_payload()
    del payload["title"]
    with pytest.raises(ValidationError, match="title"):
        RawRedditPost.model_validate(payload)


def test_unknown_fields_are_preserved_verbatim(reddit_payload: PayloadFactory) -> None:
    post = RawRedditPost.model_validate(reddit_payload())
    dumped = post.model_dump()
    assert dumped["domain"] == "self.dataengineering"
    assert dumped["ups"] == 99


def test_raw_models_are_immutable(reddit_payload: PayloadFactory) -> None:
    post = RawRedditPost.model_validate(reddit_payload())
    with pytest.raises(ValidationError):
        post.score = 0


def test_hn_story_parses_using_source_field_names(hn_payload: PayloadFactory) -> None:
    story = RawHNStory.model_validate(hn_payload())
    assert story.object_id == "42424242"
    assert story.tags == ["story", "show_hn"]
    assert story.model_dump()["relevancy_score"] == 1234


def test_hn_story_serializes_back_to_source_field_names(hn_payload: PayloadFactory) -> None:
    dumped = RawHNStory.model_validate(hn_payload()).model_dump(by_alias=True)
    assert dumped["objectID"] == "42424242"
    assert dumped["_tags"] == ["story", "show_hn"]
    assert "object_id" not in dumped


def test_hn_story_allows_missing_optional_fields(hn_payload: PayloadFactory) -> None:
    payload = hn_payload()
    for key in ("url", "points", "num_comments", "author", "story_text", "_tags"):
        payload.pop(key, None)
    story = RawHNStory.model_validate(payload)
    assert story.points is None
    assert story.tags == []


@pytest.mark.parametrize("overrides", [{"objectID": ""}, {"created_at_i": 0}, {"title": None}])
def test_hn_contract_violations_are_rejected(
    hn_payload: PayloadFactory, overrides: dict[str, JsonValue]
) -> None:
    with pytest.raises(ValidationError):
        RawHNStory.model_validate(hn_payload(**overrides))


def make_envelope(post: RawRedditPost) -> Envelope[RawRedditPost]:
    return Envelope[RawRedditPost](
        source="reddit",
        ingested_at=datetime(2026, 12, 22, 6, 0, tzinfo=UTC),
        run_id="run-1",
        payload=post,
    )


def test_envelope_defaults_to_the_current_schema_version(reddit_payload: PayloadFactory) -> None:
    envelope = make_envelope(RawRedditPost.model_validate(reddit_payload()))
    assert envelope.schema_version == SCHEMA_VERSION


def test_envelope_round_trips_through_json_keeping_extra_payload_fields(
    reddit_payload: PayloadFactory,
) -> None:
    original = make_envelope(RawRedditPost.model_validate(reddit_payload(edited=EDIT_TIMESTAMP)))
    line = original.model_dump_json()
    assert json.loads(line)["payload"]["domain"] == "self.dataengineering"

    restored = Envelope[RawRedditPost].model_validate_json(line)
    assert restored == original
    assert restored.payload.edited == EDIT_TIMESTAMP


def test_envelope_rejects_a_naive_timestamp(reddit_payload: PayloadFactory) -> None:
    with pytest.raises(ValidationError, match="timezone"):
        Envelope[RawRedditPost](
            source="reddit",
            ingested_at=datetime(2026, 12, 22, 6, 0),  # noqa: DTZ001 - the point of the test
            run_id="run-1",
            payload=RawRedditPost.model_validate(reddit_payload()),
        )


@pytest.mark.parametrize("overrides", [{"source": "twitter"}, {"run_id": ""}])
def test_envelope_rejects_bad_metadata(
    reddit_payload: PayloadFactory, overrides: dict[str, str]
) -> None:
    fields: dict[str, object] = {
        "source": "reddit",
        "ingested_at": datetime(2026, 12, 22, 6, 0, tzinfo=UTC),
        "run_id": "run-1",
        "payload": RawRedditPost.model_validate(reddit_payload()),
    }
    fields.update(overrides)
    with pytest.raises(ValidationError):
        Envelope[RawRedditPost].model_validate(fields)
