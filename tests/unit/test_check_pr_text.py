import pytest

from scripts.check_pr_text import find_emoji, is_emoji, main

ROCKET = "\U0001f680"
ROBOT = "\U0001f916"
CHECK_BUTTON = "\u2705"
HEAVY_CHECK = "\u2714"
STAR = "\u2b50"
VARIATION_SELECTOR = "\ufe0f"


@pytest.mark.parametrize(
    "char", [ROCKET, ROBOT, CHECK_BUTTON, HEAVY_CHECK, STAR, VARIATION_SELECTOR]
)
def test_is_emoji_true(char: str) -> None:
    assert is_emoji(char)


@pytest.mark.parametrize(
    "char", ["a", "Z", "7", " ", "\u2192", "\u2022", "\u2013", "\u2026", "\u00e9"]
)
def test_is_emoji_false_for_ordinary_typography(char: str) -> None:
    assert not is_emoji(char)


def test_find_emoji_reports_each_distinct_character_once_with_name() -> None:
    found = find_emoji(f"ship it {ROCKET}{ROCKET} {CHECK_BUTTON}")
    assert found == ["U+1F680 ROCKET", "U+2705 WHITE HEAVY CHECK MARK"]


def test_find_emoji_empty_for_plain_text() -> None:
    assert find_emoji("feat(core): add typed settings -> done") == []


def test_main_passes_for_clean_title_and_body(capsys: pytest.CaptureFixture[str]) -> None:
    code = main({"PR_TITLE": "chore: add tooling", "PR_BODY": "## Summary\nPlain text."})
    assert code == 0
    assert "passed" in capsys.readouterr().out


def test_main_treats_missing_variables_as_empty() -> None:
    assert main({}) == 0


def test_main_fails_and_names_the_offending_field(capsys: pytest.CaptureFixture[str]) -> None:
    code = main({"PR_TITLE": f"chore: tooling {ROCKET}", "PR_BODY": "clean"})
    err = capsys.readouterr().err
    assert code == 1
    assert "PR title contains an emoji: U+1F680" in err
    assert "PR body" not in err


def test_main_fails_for_emoji_in_body(capsys: pytest.CaptureFixture[str]) -> None:
    code = main({"PR_TITLE": "chore: tooling", "PR_BODY": f"Generated with {ROBOT}"})
    assert code == 1
    assert "PR body contains an emoji: U+1F916" in capsys.readouterr().err


def test_main_reads_the_real_environment_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PR_TITLE", f"bad {STAR}")
    monkeypatch.delenv("PR_BODY", raising=False)
    assert main() == 1
