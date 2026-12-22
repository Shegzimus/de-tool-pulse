"""Typed application settings.

Settings are loaded lazily through :func:`get_settings`, never at import time, so a
missing ``.env`` can never break importing a module (or an Airflow DAG file).

Placeholder convention
----------------------
``.env.example`` lists every value you must supply as ``REPLACE_ME_<NAME>``. A
setting that is unset, or still holds such a placeholder, counts as *not
configured*:

* ``Settings.is_configured(name)`` returns ``False``, so optional features (for
  example the Reddit source) can switch themselves off cleanly.
* ``Settings.require(name)`` raises :class:`~pulse.errors.ConfigError` naming the
  variable and pointing at ``MANUAL_STEPS.local.md``.

Settings that already have a real default can never be a placeholder; loading
fails immediately if one is.
"""

from datetime import date
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from pulse.errors import ConfigError
from pulse.taxonomy import default_taxonomy_path

PLACEHOLDER_PREFIX = "REPLACE_ME_"
MANUAL_STEPS_FILE = "MANUAL_STEPS.local.md"

OptionalSettingName = Literal[
    "aws_profile",
    "aws_region",
    "lake_bucket",
    "reddit_client_id",
    "reddit_client_secret",
    "reddit_username",
    "anthropic_api_key",
]
"""Settings that have no default and must be supplied by the operator."""


def is_placeholder(value: str | None) -> bool:
    """Return True if ``value`` is unset or still a ``REPLACE_ME_`` placeholder."""
    return value is None or value.strip() == "" or value.startswith(PLACEHOLDER_PREFIX)


class Settings(BaseSettings):
    """All runtime configuration, read from environment variables and ``.env``."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
    )

    environment: Literal["dev", "prod"] = "dev"

    # AWS. No defaults: the region and bucket are chosen when the infrastructure is created.
    aws_profile: str | None = None
    aws_region: str | None = None
    lake_bucket: str | None = None
    glue_raw_database: str = "pulse_raw"
    glue_staging_database: str = "pulse_stg"
    glue_marts_database: str = "pulse_marts"
    athena_workgroup: str = "pulse"

    # Sources.
    reddit_client_id: SecretStr | None = None
    reddit_client_secret: SecretStr | None = None
    reddit_username: str | None = None
    reddit_subreddits: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["dataengineering", "bigdata", "apachespark"]
    )
    reddit_snapshot_window_hours: int = Field(default=72, ge=1)
    hn_backfill_days: int = Field(default=90, ge=1)
    hn_snapshot_window_hours: int = Field(default=72, ge=1)
    taxonomy_path: Path = Field(default_factory=default_taxonomy_path)

    # Data quality.
    quarantine_max_ratio: float = Field(default=0.05, ge=0, le=1)

    # LLM enrichment.
    anthropic_api_key: SecretStr | None = None
    llm_model: str = "claude-haiku-5-5"
    enrich_daily_cap: int = Field(default=200, ge=0)
    llm_input_usd_per_mtok: Decimal = Field(default=Decimal("0.10"), ge=0)
    llm_output_usd_per_mtok: Decimal = Field(default=Decimal("0.50"), ge=0)
    batch_discount: Decimal = Field(default=Decimal("0.5"), gt=0, le=1)
    llm_prices_verified_on: date = date(2026, 11, 3)

    @classmethod
    def from_env_file(cls, env_file: Path | str | None) -> "Settings":
        """Load settings from a specific ``.env`` file, or from the environment only if None.

        Mainly for tests and tooling. pyright's synthesized constructor hides the
        ``_env_file`` argument that pydantic-settings adds, hence the suppression.
        """
        return cls(_env_file=env_file)  # pyright: ignore[reportCallIssue]

    @field_validator("reddit_subreddits", mode="before")
    @classmethod
    def _split_subreddits(cls, value: object) -> object:
        """Accept a comma-separated string such as ``a,b,c`` from the environment."""
        if isinstance(value, str):
            return [part.strip() for part in value.split(",") if part.strip()]
        return value

    @model_validator(mode="after")
    def _reject_placeholders_in_defaulted_settings(self) -> "Settings":
        """Fail fast if a setting that has a real default was set to a placeholder."""
        for name in (
            "glue_raw_database",
            "glue_staging_database",
            "glue_marts_database",
            "athena_workgroup",
            "llm_model",
        ):
            value: str = getattr(self, name)
            if value.startswith(PLACEHOLDER_PREFIX):
                msg = (
                    f"{name.upper()} is set to the placeholder {value!r}. "
                    f"Remove it from .env or set a real value (see {MANUAL_STEPS_FILE})."
                )
                raise ValueError(msg)
        return self

    def _raw(self, name: OptionalSettingName) -> str | None:
        value: SecretStr | str | None = getattr(self, name)
        if isinstance(value, SecretStr):
            return value.get_secret_value()
        return value

    def is_configured(self, name: OptionalSettingName) -> bool:
        """Return True if ``name`` has a real value (not unset, not a placeholder)."""
        return not is_placeholder(self._raw(name))

    def require(self, name: OptionalSettingName) -> str:
        """Return the value of ``name`` or raise :class:`ConfigError` if it is not configured."""
        value = self._raw(name)
        if value is None or is_placeholder(value):
            msg = (
                f"{name.upper()} is not configured. Set it in .env "
                f"(instructions are in {MANUAL_STEPS_FILE})."
            )
            raise ConfigError(msg)
        return value


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load and cache the settings on first use.

    Tests that change the environment should call ``get_settings.cache_clear()``.
    """
    return Settings()
