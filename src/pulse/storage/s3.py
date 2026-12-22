"""Idempotent writes of records to the S3 data lake.

Why this exists: the 2024 pipeline wrote to the same file name every day, so each run
destroyed the previous one, and swallowed S3 errors so a failed upload still looked
green. This writer fixes both:

* The object key is a pure function of ``(layer, source, entity, data_interval_start)``.
  Running the same interval twice writes the same key, so a retry or a backfill
  overwrites in place instead of duplicating data. Different intervals never collide.
* The bytes are deterministic too (gzip header timestamp pinned to zero), so a re-run
  of unchanged data produces a byte-identical object.
* Any S3 failure raises :class:`~pulse.errors.StorageError`. Nothing is swallowed.

Key layout (``dt`` and ``hr`` are UTC and match Glue partition projection)::

    raw/source=reddit/dt=2026-12-22/hr=06/dataengineering.jsonl.gz
    quarantine/source=hackernews/dt=2026-12-22/hr=06/stories.jsonl.gz
"""

from __future__ import annotations

import gzip
import io
import re
from datetime import UTC
from typing import TYPE_CHECKING, Literal

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import BaseModel, ConfigDict

from pulse.errors import StorageError
from pulse.logging import get_logger
from pulse.storage.aws import RETRY_CONFIG, make_session

if TYPE_CHECKING:
    from collections.abc import Iterable
    from datetime import datetime

    from types_boto3_s3 import S3Client

    from pulse.config import Settings
    from pulse.models import SourceName

Layer = Literal["raw", "quarantine"]

_ENTITY_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_CONTENT_TYPE = "application/x-ndjson"

log = get_logger(__name__)


class WriteResult(BaseModel):
    """What a write returns: small and serializable, so tasks can pass it through XCom."""

    model_config = ConfigDict(frozen=True)

    uri: str
    bucket: str
    key: str
    rows: int
    size_bytes: int


def object_key(layer: Layer, source: SourceName, entity: str, data_interval_start: datetime) -> str:
    """Return the S3 key for one ``(layer, source, entity, interval)``.

    Args:
        layer: ``raw`` for valid records, ``quarantine`` for rejected ones.
        source: Which source the records came from.
        entity: The slice of the source, for example a subreddit name. Letters,
            digits, underscore and hyphen only, so it is always a safe file name.
        data_interval_start: Start of the Airflow data interval. Must be timezone
            aware and fall exactly on an hour in UTC, because the key has hour
            resolution and two sub-hour intervals would otherwise share a key.

    Raises:
        StorageError: If the entity or the interval start is not acceptable.
    """
    if not _ENTITY_PATTERN.fullmatch(entity):
        msg = f"Entity {entity!r} must match {_ENTITY_PATTERN.pattern} to be used in an S3 key"
        raise StorageError(msg)
    if data_interval_start.tzinfo is None:
        msg = "data_interval_start must be timezone-aware"
        raise StorageError(msg)
    # Read the date and hour in UTC so the key never depends on the caller's timezone.
    start = data_interval_start.astimezone(UTC)
    if start.minute or start.second or start.microsecond:
        msg = f"data_interval_start {start.isoformat()} is not aligned to a whole UTC hour"
        raise StorageError(msg)
    return f"{layer}/source={source}/dt={start:%Y-%m-%d}/hr={start:%H}/{entity}.jsonl.gz"


def _encode_jsonl_gz(records: Iterable[BaseModel]) -> tuple[bytes, int]:
    """Serialize ``records`` to gzipped JSON Lines. Returns the bytes and the row count.

    Fields are written under their source names (``by_alias=True``) so the raw layer
    stays verbatim. ``mtime=0`` and an empty file name keep the output deterministic.
    """
    buffer = io.BytesIO()
    rows = 0
    with gzip.GzipFile(fileobj=buffer, mode="wb", filename="", mtime=0) as gz:
        for record in records:
            gz.write(record.model_dump_json(by_alias=True).encode("utf-8"))
            gz.write(b"\n")
            rows += 1
    return buffer.getvalue(), rows


class LakeWriter:
    """Writes batches of records to one S3 bucket, one object per interval."""

    def __init__(self, client: S3Client, bucket: str) -> None:
        """Create a writer for ``bucket`` using an existing boto3 S3 client."""
        self._client = client
        self._bucket = bucket

    @classmethod
    def from_settings(cls, settings: Settings) -> LakeWriter:
        """Build a writer from the settings. Raises ``ConfigError`` if no bucket is set."""
        bucket = settings.require("lake_bucket")
        client = make_session(settings).client("s3", config=RETRY_CONFIG)
        return cls(client, bucket)

    def write(
        self,
        *,
        layer: Layer,
        source: SourceName,
        entity: str,
        data_interval_start: datetime,
        records: Iterable[BaseModel],
    ) -> WriteResult:
        """Write ``records`` to the key for this interval, replacing anything already there.

        An empty batch still writes an (empty) object, so "ran and found nothing" is
        distinguishable from "never ran" and a re-run cleanly replaces stale data.

        Args:
            layer: ``raw`` or ``quarantine``.
            source: Which source the records came from.
            entity: The slice of the source, for example a subreddit.
            data_interval_start: Start of the data interval, timezone-aware and on a UTC hour.
            records: Typically ``Envelope[...]`` models, or ``QuarantinedRecord``.

        Returns:
            The object's URI and the number of rows written.

        Raises:
            StorageError: On an invalid key component or any S3 failure.
        """
        key = object_key(layer, source, entity, data_interval_start)
        body, rows = _encode_jsonl_gz(records)
        try:
            self._client.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=body,
                ContentType=_CONTENT_TYPE,
                Metadata={"rows": str(rows)},
            )
        except (BotoCoreError, ClientError) as error:
            msg = f"Could not write s3://{self._bucket}/{key}: {error}"
            raise StorageError(msg) from error
        result = WriteResult(
            uri=f"s3://{self._bucket}/{key}",
            bucket=self._bucket,
            key=key,
            rows=rows,
            size_bytes=len(body),
        )
        log.info("lake_write", uri=result.uri, rows=rows, size_bytes=result.size_bytes)
        return result
