"""Tests for the idempotent S3 writer, against moto's in-memory S3."""

import gzip
import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

import boto3
import pytest
from botocore.exceptions import EndpointConnectionError
from botocore.stub import Stubber
from moto import mock_aws

from pulse.config import Settings
from pulse.errors import ConfigError, StorageError
from pulse.models import Envelope, RawHNStory, RawRedditPost
from pulse.quality.quarantine import QuarantinedRecord
from pulse.storage.aws import make_session
from pulse.storage.s3 import LakeWriter, WriteResult, object_key

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client

    from tests.unit.conftest import PayloadFactory

BUCKET = "pulse-test-lake"
START = datetime(2026, 12, 22, 6, 0, tzinfo=UTC)
INGESTED = datetime(2026, 12, 22, 12, 5, tzinfo=UTC)


@pytest.fixture
def s3() -> Iterator["S3Client"]:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield client


@pytest.fixture
def writer(s3: "S3Client") -> LakeWriter:
    return LakeWriter(s3, BUCKET)


def hn_envelope(object_id: str, title: str = "Show HN: a Kafka tool") -> Envelope[RawHNStory]:
    story = RawHNStory.model_validate(
        {"objectID": object_id, "title": title, "created_at_i": 1766383000, "extra_field": 7}
    )
    return Envelope[RawHNStory](
        source="hackernews", ingested_at=INGESTED, run_id="run-1", payload=story
    )


def read_lines(s3: "S3Client", key: str) -> list[dict[str, object]]:
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    text = gzip.decompress(body).decode("utf-8")
    return [json.loads(line) for line in text.splitlines()]


def keys_in_bucket(s3: "S3Client") -> list[str]:
    response = s3.list_objects_v2(Bucket=BUCKET)
    return [item.get("Key", "") for item in response.get("Contents", [])]


# --- object_key -------------------------------------------------------------------------


def test_key_layout_matches_the_glue_partition_scheme() -> None:
    key = object_key("raw", "reddit", "dataengineering", START)
    assert key == "raw/source=reddit/dt=2026-12-22/hr=06/dataengineering.jsonl.gz"


def test_quarantine_layer_gets_its_own_prefix() -> None:
    key = object_key("quarantine", "hackernews", "stories", START)
    assert key == "quarantine/source=hackernews/dt=2026-12-22/hr=06/stories.jsonl.gz"


def test_key_is_a_pure_function_of_its_inputs() -> None:
    assert object_key("raw", "reddit", "a", START) == object_key("raw", "reddit", "a", START)


def test_key_is_computed_in_utc_whatever_the_callers_timezone() -> None:
    plus_one = timezone(timedelta(hours=1))
    # 01:00 at +01:00 is 00:00 UTC, which is the previous calendar day's neighbour.
    local = datetime(2026, 12, 22, 1, 0, tzinfo=plus_one)
    assert object_key("raw", "reddit", "a", local) == object_key(
        "raw", "reddit", "a", datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    )


def test_key_date_rolls_over_when_utc_is_the_previous_day() -> None:
    plus_five = timezone(timedelta(hours=5))
    local = datetime(2026, 12, 22, 3, 0, tzinfo=plus_five)  # 22:00 UTC on the 21st
    assert "dt=2026-12-21/hr=22/" in object_key("raw", "reddit", "a", local)


def test_every_distinct_input_gives_a_distinct_key() -> None:
    keys = {
        object_key(layer, source, entity, start)
        for layer in ("raw", "quarantine")
        for source in ("reddit", "hackernews")
        for entity in ("a", "b")
        for start in (START, START + timedelta(hours=6), START + timedelta(days=1))
    }
    assert len(keys) == 2 * 2 * 2 * 3


@pytest.mark.parametrize("entity", ["dataengineering", "stories", "r_a-b1", "X" * 64])
def test_valid_entities_are_accepted(entity: str) -> None:
    assert object_key("raw", "reddit", entity, START).endswith(f"/{entity}.jsonl.gz")


@pytest.mark.parametrize(
    "entity", ["", "a/b", "../x", "a b", ".hidden", "x" * 65, "a.b", "caf\u00e9", "a\nb"]
)
def test_unsafe_entities_are_rejected(entity: str) -> None:
    with pytest.raises(StorageError, match="Entity"):
        object_key("raw", "reddit", entity, START)


def test_naive_datetime_is_rejected() -> None:
    with pytest.raises(StorageError, match="timezone-aware"):
        object_key("raw", "reddit", "a", datetime(2026, 12, 22, 6, 0))  # noqa: DTZ001


@pytest.mark.parametrize(
    "start",
    [
        datetime(2026, 12, 22, 6, 30, tzinfo=UTC),
        datetime(2026, 12, 22, 6, 0, 1, tzinfo=UTC),
        datetime(2026, 12, 22, 6, 0, 0, 1, tzinfo=UTC),
        # 06:00 at +05:30 is 00:30 UTC: aligned locally, not in UTC.
        datetime(2026, 12, 22, 6, 0, tzinfo=timezone(timedelta(hours=5, minutes=30))),
    ],
)
def test_interval_start_must_fall_on_a_whole_utc_hour(start: datetime) -> None:
    with pytest.raises(StorageError, match="whole UTC hour"):
        object_key("raw", "reddit", "a", start)


# --- LakeWriter.write -------------------------------------------------------------------


def test_write_lands_the_records_as_gzipped_jsonl(writer: LakeWriter, s3: "S3Client") -> None:
    result = writer.write(
        layer="raw",
        source="hackernews",
        entity="stories",
        data_interval_start=START,
        records=[hn_envelope("1"), hn_envelope("2")],
    )

    assert result == WriteResult(
        uri=f"s3://{BUCKET}/raw/source=hackernews/dt=2026-12-22/hr=06/stories.jsonl.gz",
        bucket=BUCKET,
        key="raw/source=hackernews/dt=2026-12-22/hr=06/stories.jsonl.gz",
        rows=2,
        size_bytes=result.size_bytes,
    )
    assert result.size_bytes > 0
    lines = read_lines(s3, result.key)
    assert [line["run_id"] for line in lines] == ["run-1", "run-1"]
    payloads = [cast("dict[str, object]", line["payload"]) for line in lines]
    assert [payload["objectID"] for payload in payloads] == ["1", "2"]


def test_write_records_row_count_and_content_type_on_the_object(
    writer: LakeWriter, s3: "S3Client"
) -> None:
    result = writer.write(
        layer="raw",
        source="hackernews",
        entity="stories",
        data_interval_start=START,
        records=[hn_envelope("1"), hn_envelope("2"), hn_envelope("3")],
    )
    head = s3.head_object(Bucket=BUCKET, Key=result.key)
    assert head["Metadata"] == {"rows": "3"}
    assert head["ContentType"] == "application/x-ndjson"


def test_raw_layer_keeps_source_field_names_and_unknown_fields(
    writer: LakeWriter, s3: "S3Client"
) -> None:
    result = writer.write(
        layer="raw",
        source="hackernews",
        entity="stories",
        data_interval_start=START,
        records=[hn_envelope("1")],
    )
    payload = cast("dict[str, object]", read_lines(s3, result.key)[0]["payload"])
    assert "objectID" in payload
    assert "object_id" not in payload
    assert payload["extra_field"] == 7


def test_reddit_post_edited_flag_round_trips_as_written(
    writer: LakeWriter, s3: "S3Client", reddit_payload: "PayloadFactory"
) -> None:
    """The 2024 pipeline corrupted ``edited``. Both shapes must survive landing."""
    never_edited = RawRedditPost.model_validate(reddit_payload(edited=False))
    edited = RawRedditPost.model_validate(reddit_payload(id="x2", edited=1730620000.0))
    envelopes = [
        Envelope[RawRedditPost](source="reddit", ingested_at=INGESTED, run_id="r", payload=post)
        for post in (never_edited, edited)
    ]
    result = writer.write(
        layer="raw",
        source="reddit",
        entity="dataengineering",
        data_interval_start=START,
        records=envelopes,
    )
    payloads = [cast("dict[str, object]", line["payload"]) for line in read_lines(s3, result.key)]
    assert [payload["edited"] for payload in payloads] == [False, 1730620000.0]


def test_text_with_newlines_and_non_ascii_stays_one_record_per_line(
    writer: LakeWriter, s3: "S3Client"
) -> None:
    title = "line one\nline two \u2013 na\u00efve \u30c7\u30fc\u30bf"
    result = writer.write(
        layer="raw",
        source="hackernews",
        entity="stories",
        data_interval_start=START,
        records=[hn_envelope("1", title=title), hn_envelope("2")],
    )
    lines = read_lines(s3, result.key)
    assert len(lines) == 2
    assert cast("dict[str, object]", lines[0]["payload"])["title"] == title


def test_quarantined_records_can_be_written_to_the_quarantine_layer(
    writer: LakeWriter, s3: "S3Client"
) -> None:
    rejected = QuarantinedRecord(
        source="reddit",
        run_id="run-1",
        rejected_at=INGESTED,
        errors=["score: Field required"],
        record={"id": "abc"},
    )
    result = writer.write(
        layer="quarantine",
        source="reddit",
        entity="dataengineering",
        data_interval_start=START,
        records=[rejected],
    )
    assert result.key.startswith("quarantine/source=reddit/")
    assert read_lines(s3, result.key)[0]["errors"] == ["score: Field required"]


def test_records_may_be_a_one_shot_generator(writer: LakeWriter) -> None:
    result = writer.write(
        layer="raw",
        source="hackernews",
        entity="stories",
        data_interval_start=START,
        records=(hn_envelope(str(n)) for n in range(5)),
    )
    assert result.rows == 5


def test_an_empty_batch_still_writes_an_object(writer: LakeWriter, s3: "S3Client") -> None:
    """'Ran and found nothing' must differ from 'never ran', and replace stale data."""
    result = writer.write(
        layer="raw",
        source="hackernews",
        entity="stories",
        data_interval_start=START,
        records=[],
    )
    assert result.rows == 0
    assert keys_in_bucket(s3) == [result.key]
    assert read_lines(s3, result.key) == []


# --- idempotency ------------------------------------------------------------------------


def write_stories(writer: LakeWriter, ids: list[str], start: datetime = START) -> WriteResult:
    return writer.write(
        layer="raw",
        source="hackernews",
        entity="stories",
        data_interval_start=start,
        records=[hn_envelope(object_id) for object_id in ids],
    )


def test_writing_the_same_interval_twice_leaves_one_identical_object(
    writer: LakeWriter, s3: "S3Client"
) -> None:
    first = write_stories(writer, ["1", "2"])
    first_body = s3.get_object(Bucket=BUCKET, Key=first.key)["Body"].read()
    second = write_stories(writer, ["1", "2"])
    second_body = s3.get_object(Bucket=BUCKET, Key=second.key)["Body"].read()

    assert keys_in_bucket(s3) == [first.key]
    assert second == first
    assert second_body == first_body, "output must be byte-for-byte deterministic"


def test_a_rerun_replaces_the_data_instead_of_appending(writer: LakeWriter, s3: "S3Client") -> None:
    write_stories(writer, ["1", "2", "3"])
    rerun = write_stories(writer, ["1"])
    assert rerun.rows == 1
    assert len(read_lines(s3, rerun.key)) == 1


def test_different_intervals_never_overwrite_each_other(writer: LakeWriter, s3: "S3Client") -> None:
    """The 2024 pipeline used one file name, so every day destroyed the day before."""
    results = [write_stories(writer, ["1"], START + timedelta(hours=6 * n)) for n in range(4)]
    assert len(keys_in_bucket(s3)) == 4
    assert len({result.key for result in results}) == 4


def test_different_entities_in_the_same_interval_coexist(
    writer: LakeWriter, s3: "S3Client"
) -> None:
    for entity in ("dataengineering", "bigdata"):
        writer.write(
            layer="raw",
            source="hackernews",
            entity=entity,
            data_interval_start=START,
            records=[hn_envelope("1")],
        )
    assert len(keys_in_bucket(s3)) == 2


def test_gzip_header_has_no_timestamp(writer: LakeWriter, s3: "S3Client") -> None:
    result = write_stories(writer, ["1"])
    body = s3.get_object(Bucket=BUCKET, Key=result.key)["Body"].read()
    assert body[4:8] == b"\x00\x00\x00\x00", "gzip mtime must be pinned to zero"


def test_a_failure_while_reading_records_writes_nothing(writer: LakeWriter, s3: "S3Client") -> None:
    """No half-written object: the batch is encoded fully before the upload starts."""

    def exploding() -> Iterator[Envelope[RawHNStory]]:
        yield hn_envelope("1")
        message = "source died"
        raise RuntimeError(message)

    with pytest.raises(RuntimeError, match="source died"):
        writer.write(
            layer="raw",
            source="hackernews",
            entity="stories",
            data_interval_start=START,
            records=exploding(),
        )
    assert keys_in_bucket(s3) == []


# --- failures are never swallowed -------------------------------------------------------


def test_a_missing_bucket_raises_instead_of_pretending_to_succeed(s3: "S3Client") -> None:
    """The 2024 code caught every S3 error and went green with nothing uploaded."""
    broken = LakeWriter(s3, "bucket-that-does-not-exist")
    with pytest.raises(StorageError, match="bucket-that-does-not-exist"):
        write_stories(broken, ["1"])


def test_access_denied_raises_storage_error_with_the_key(s3: "S3Client") -> None:
    with Stubber(s3) as stubber:
        stubber.add_client_error("put_object", service_error_code="AccessDenied")
        with pytest.raises(StorageError, match=r"raw/source=hackernews/dt=2026-12-22/hr=06/"):
            write_stories(LakeWriter(s3, BUCKET), ["1"])


def test_a_network_failure_raises_storage_error() -> None:
    client = MagicMock()
    client.put_object.side_effect = EndpointConnectionError(endpoint_url="https://s3.example")
    with pytest.raises(StorageError, match="Could not write"):
        write_stories(LakeWriter(cast("S3Client", client), BUCKET), ["1"])


def test_an_invalid_entity_is_rejected_before_any_upload() -> None:
    client = MagicMock()
    writer = LakeWriter(cast("S3Client", client), BUCKET)
    with pytest.raises(StorageError, match="Entity"):
        writer.write(
            layer="raw",
            source="reddit",
            entity="../escape",
            data_interval_start=START,
            records=[],
        )
    client.put_object.assert_not_called()


# --- construction from settings ---------------------------------------------------------


def test_from_settings_without_a_bucket_names_the_missing_setting() -> None:
    with pytest.raises(ConfigError, match="LAKE_BUCKET"):
        LakeWriter.from_settings(Settings.from_env_file(None))


def test_from_settings_with_a_placeholder_bucket_is_refused() -> None:
    settings = Settings(lake_bucket="REPLACE_ME_LAKE_BUCKET")
    with pytest.raises(ConfigError, match="LAKE_BUCKET"):
        LakeWriter.from_settings(settings)


def test_from_settings_builds_a_working_writer(s3: "S3Client") -> None:
    settings = Settings(lake_bucket=BUCKET, aws_region="us-east-1")
    result = write_stories(LakeWriter.from_settings(settings), ["1"])
    assert keys_in_bucket(s3) == [result.key]


def test_placeholder_profile_and_region_are_ignored_by_the_session() -> None:
    """A fresh checkout has REPLACE_ME_ values in .env; that must not break boto3."""
    settings = Settings(aws_profile="REPLACE_ME_AWS_PROFILE", aws_region="REPLACE_ME_AWS_REGION")
    session = make_session(settings)
    assert session.profile_name == "default"
    assert session.region_name == "us-east-1"  # from AWS_DEFAULT_REGION, not the placeholder


def test_a_configured_region_is_used_by_the_session() -> None:
    session = make_session(Settings(aws_region="eu-west-2"))
    assert session.region_name == "eu-west-2"
