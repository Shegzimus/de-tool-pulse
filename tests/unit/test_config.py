from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
from pydantic import ValidationError

from pulse.config import (
    MANUAL_STEPS_FILE,
    OptionalSettingName,
    Settings,
    get_settings,
    is_placeholder,
)
from pulse.errors import ConfigError


def load() -> Settings:
    """Build Settings from the (isolated) environment only, ignoring any real .env file."""
    return Settings.from_env_file(None)


def test_defaults_load_with_no_environment_at_all() -> None:
    settings = load()
    assert settings.environment == "dev"
    assert settings.llm_model == "claude-haiku-5-5"
    assert settings.enrich_daily_cap == 200
    assert settings.quarantine_max_ratio == 0.05
    assert settings.reddit_subreddits == ["dataengineering", "bigdata", "apachespark"]
    assert settings.llm_input_usd_per_mtok == Decimal("0.10")
    assert settings.llm_prices_verified_on == date(2026, 11, 3)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, True),
        ("", True),
        ("   ", True),
        ("REPLACE_ME_BUCKET", True),
        ("my-real-bucket", False),
    ],
)
def test_is_placeholder(value: str | None, expected: bool) -> None:  # noqa: FBT001
    assert is_placeholder(value) is expected


def test_unset_and_placeholder_values_count_as_not_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LAKE_BUCKET", "REPLACE_ME_LAKE_BUCKET")
    settings = load()
    assert not settings.is_configured("lake_bucket")
    assert not settings.is_configured("reddit_client_id")


def test_real_values_count_as_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LAKE_BUCKET", "pulse-lake-123")
    monkeypatch.setenv("REDDIT_CLIENT_ID", "abc123")
    settings = load()
    assert settings.is_configured("lake_bucket")
    assert settings.require("lake_bucket") == "pulse-lake-123"
    assert settings.require("reddit_client_id") == "abc123"


@pytest.mark.parametrize("placeholder", [None, "REPLACE_ME_REDDIT_CLIENT_SECRET"])
def test_require_raises_naming_the_variable_and_the_instructions_file(
    monkeypatch: pytest.MonkeyPatch, placeholder: str | None
) -> None:
    if placeholder is not None:
        monkeypatch.setenv("REDDIT_CLIENT_SECRET", placeholder)
    with pytest.raises(ConfigError) as excinfo:
        load().require("reddit_client_secret")
    message = str(excinfo.value)
    assert "REDDIT_CLIENT_SECRET" in message
    assert MANUAL_STEPS_FILE in message


def test_secrets_are_masked_in_repr_and_str(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-super-secret-value")
    settings = load()
    assert "super-secret" not in repr(settings)
    assert "super-secret" not in str(settings)
    assert "super-secret" not in settings.model_dump_json()


def test_placeholder_in_a_setting_with_a_real_default_fails_at_load(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_MODEL", "REPLACE_ME_MODEL")
    with pytest.raises(ValidationError, match=r"LLM_MODEL.*MANUAL_STEPS\.local\.md"):
        load()


def test_subreddits_parse_from_a_comma_separated_string(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDDIT_SUBREDDITS", "dataengineering, dbt ,,apachespark")
    assert load().reddit_subreddits == ["dataengineering", "dbt", "apachespark"]


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("ENRICH_DAILY_CAP", "-1"),
        ("REDDIT_SNAPSHOT_WINDOW_HOURS", "0"),
        ("BATCH_DISCOUNT", "1.5"),
        ("QUARANTINE_MAX_RATIO", "1.5"),
        ("ENVIRONMENT", "staging"),
    ],
)
def test_out_of_range_values_are_rejected(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError):
        load()


def test_values_load_from_a_dotenv_file_and_the_environment_wins(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("LAKE_BUCKET=from-file\nENVIRONMENT=prod\nUNRELATED_KEY=ignored\n")
    monkeypatch.setenv("ENVIRONMENT", "dev")
    settings = Settings.from_env_file(env_file)
    assert settings.lake_bucket == "from-file"
    assert settings.environment == "dev"


def test_settings_are_immutable() -> None:
    settings = load()
    with pytest.raises(ValidationError):
        settings.environment = "prod"


def test_get_settings_loads_lazily_and_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ENVIRONMENT", "prod")
    first = get_settings()
    assert first.environment == "prod"

    monkeypatch.setenv("ENVIRONMENT", "dev")
    assert get_settings() is first

    get_settings.cache_clear()
    assert get_settings().environment == "dev"


def test_env_example_stays_in_sync_with_settings() -> None:
    """Every placeholder in .env.example maps to a real setting that reads as not configured."""
    example = Path(__file__).resolve().parents[2] / ".env.example"
    keys = [
        line.split("=", 1)[0]
        for line in example.read_text().splitlines()
        if line and not line.startswith("#")
    ]
    assert keys, ".env.example should list at least one variable"
    settings = Settings.from_env_file(example)
    for key in keys:
        name = key.lower()
        assert name in Settings.model_fields, f"{key} is not a Settings field"
        configured = settings.is_configured(cast("OptionalSettingName", name))
        assert not configured, f"{key} should be a placeholder"
