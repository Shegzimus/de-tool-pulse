import pytest

from pulse.errors import (
    ConfigError,
    ContractViolation,
    PulseError,
    RateLimited,
    SourceError,
    StorageError,
)


@pytest.mark.parametrize(
    "error_type", [ConfigError, SourceError, RateLimited, ContractViolation, StorageError]
)
def test_every_error_derives_from_pulse_error(error_type: type[PulseError]) -> None:
    assert issubclass(error_type, PulseError)


def test_rate_limited_is_a_source_error_and_carries_retry_after() -> None:
    error = RateLimited("slow down", retry_after=12.5)
    assert isinstance(error, SourceError)
    assert error.retry_after == 12.5
    assert str(error) == "slow down"


def test_rate_limited_retry_after_defaults_to_none() -> None:
    assert RateLimited("slow down").retry_after is None


def test_pulse_error_can_be_caught_as_a_family() -> None:
    with pytest.raises(PulseError):
        raise StorageError("boom")  # noqa: EM101
