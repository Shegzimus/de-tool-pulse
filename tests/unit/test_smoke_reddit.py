import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
import respx

from pulse.config import Settings
from pulse.sources.reddit import API_BASE, TOKEN_URL
from scripts.smoke_reddit import main

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "reddit"
FIXTURE_NOW = datetime(2026, 12, 22, 6, 0, tzinfo=UTC)


def settings_with(monkeypatch: pytest.MonkeyPatch, **env: str) -> Settings:
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return Settings.from_env_file(None)


def test_reports_clearly_when_reddit_is_not_configured(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(settings=settings_with(monkeypatch)) == 1
    assert "REDDIT_CLIENT_ID" in capsys.readouterr().err


def test_prints_the_requested_number_of_posts(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = settings_with(
        monkeypatch,
        REDDIT_CLIENT_ID="id",
        REDDIT_CLIENT_SECRET="secret",  # noqa: S106
        REDDIT_USERNAME="tester",
    )
    page = json.loads((FIXTURES / "new_page1.json").read_text())
    token = json.loads((FIXTURES / "token.json").read_text())
    with respx.mock(assert_all_called=False) as mock:
        mock.post(TOKEN_URL).mock(return_value=httpx.Response(200, json=token))
        listing = mock.get(f"{API_BASE}/r/dataengineering/new").mock(
            return_value=httpx.Response(200, json=page)
        )
        code = main(limit=2, settings=settings, now=FIXTURE_NOW)
    out = capsys.readouterr().out
    assert code == 0
    assert "r1aaaa" in out
    assert "r2bbbb" in out
    assert "r3cccc" not in out  # limit=2
    assert "r/dataengineering: 2 valid, 0 rejected" in out
    assert listing.call_count == 1  # lazy: stopping at the limit stops the API calls


def test_a_failing_source_returns_exit_code_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = settings_with(
        monkeypatch,
        REDDIT_CLIENT_ID="id",
        REDDIT_CLIENT_SECRET="secret",  # noqa: S106
        REDDIT_USERNAME="tester",
    )
    with respx.mock(assert_all_called=False) as mock:
        mock.post(TOKEN_URL).mock(return_value=httpx.Response(401))
        assert main(settings=settings) == 2
    assert "Reddit fetch failed" in capsys.readouterr().err
