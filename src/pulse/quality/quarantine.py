"""Validate incoming records against their contract and quarantine the rejects.

A few bad records must not stop the pipeline, but a flood of them means the source
changed shape and someone needs to look. So records are validated one by one, rejects
are kept (with the reasons) instead of being dropped, and the batch as a whole fails
loudly if the rejected share is above a limit.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from pydantic import AwareDatetime, BaseModel, ConfigDict, JsonValue, ValidationError

from pulse.errors import ContractViolation
from pulse.models import SourceName


class QuarantinedRecord(BaseModel):
    """A record that failed validation, kept verbatim with the reasons it failed."""

    model_config = ConfigDict(frozen=True)

    source: SourceName
    run_id: str
    rejected_at: AwareDatetime
    errors: list[str]
    record: dict[str, JsonValue]


@dataclass(frozen=True, slots=True)
class ValidationOutcome[T: BaseModel]:
    """Result of validating a batch: the valid models and the quarantined rejects."""

    valid: list[T]
    rejected: list[QuarantinedRecord]

    @property
    def total(self) -> int:
        """Number of records examined."""
        return len(self.valid) + len(self.rejected)

    @property
    def rejected_ratio(self) -> float:
        """Share of records rejected, from 0.0 to 1.0 (0.0 for an empty batch)."""
        return len(self.rejected) / self.total if self.total else 0.0


def _format_errors(error: ValidationError) -> list[str]:
    """Render pydantic errors as short ``path: message`` strings, without echoing input."""
    return [
        f"{'.'.join(str(part) for part in item['loc']) or '<root>'}: {item['msg']}"
        for item in error.errors(include_url=False, include_context=False, include_input=False)
    ]


def validate_records[T: BaseModel](
    records: Iterable[Mapping[str, JsonValue]],
    model: type[T],
    *,
    source: SourceName,
    run_id: str,
    rejected_at: datetime | None = None,
) -> ValidationOutcome[T]:
    """Validate each record against ``model``, quarantining those that fail.

    Args:
        records: Raw records, typically decoded JSON objects.
        model: The pydantic contract to validate against.
        source: Which source the records came from, stored on rejects.
        run_id: Identifier of the current pipeline run, stored on rejects.
        rejected_at: Timestamp to stamp on rejects. Defaults to now in UTC.

    Returns:
        The valid models and the quarantined rejects. Nothing is raised for bad
        records; use :func:`enforce_rejection_limit` to fail a batch that is too bad.
    """
    stamp = rejected_at if rejected_at is not None else datetime.now(UTC)
    valid: list[T] = []
    rejected: list[QuarantinedRecord] = []
    for record in records:
        try:
            valid.append(model.model_validate(record))
        except ValidationError as error:
            rejected.append(
                QuarantinedRecord(
                    source=source,
                    run_id=run_id,
                    rejected_at=stamp,
                    errors=_format_errors(error),
                    record=dict(record),
                )
            )
    return ValidationOutcome(valid=valid, rejected=rejected)


def enforce_rejection_limit[T: BaseModel](outcome: ValidationOutcome[T], max_ratio: float) -> None:
    """Raise :class:`ContractViolation` if more than ``max_ratio`` of the batch was rejected.

    A ratio exactly equal to the limit passes. An empty batch never raises.
    """
    if outcome.rejected_ratio > max_ratio:
        msg = (
            f"{len(outcome.rejected)} of {outcome.total} records "
            f"({outcome.rejected_ratio:.1%}) failed their contract, above the "
            f"{max_ratio:.1%} limit. The source may have changed shape."
        )
        raise ContractViolation(msg)
