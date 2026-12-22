"""Exception hierarchy for the pipeline.

Every error the pipeline raises on purpose derives from ``PulseError`` so callers
can catch the whole family. Nothing here is swallowed: a task that hits one of
these fails loudly and Airflow retries or alerts.
"""


class PulseError(Exception):
    """Base class for all errors raised deliberately by this project."""


class ConfigError(PulseError):
    """A required setting is missing, malformed or still a placeholder."""


class SourceError(PulseError):
    """A data source (Reddit, Hacker News) failed or returned unusable data."""


class RateLimited(SourceError):  # noqa: N818 - reads better as a state than as "RateLimitedError"
    """A source asked us to slow down.

    Attributes:
        retry_after: Seconds the source asked us to wait, when it said so.
    """

    def __init__(self, message: str, *, retry_after: float | None = None) -> None:
        """Create the error with an optional server-provided wait time."""
        super().__init__(message)
        self.retry_after = retry_after


class ContractViolation(PulseError):  # noqa: N818 - domain term from "data contract"
    """Incoming data broke its contract, for example too many rejected records."""


class StorageError(PulseError):
    """Reading or writing S3 or Athena failed."""
