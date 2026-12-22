import json
import logging
import sys
from collections.abc import Iterator

import pytest
import structlog

from pulse.logging import bind_run_context, clear_run_context, configure_logging, get_logger


@pytest.fixture(autouse=True)
def structured_logging() -> Iterator[None]:
    configure_logging("DEBUG")
    yield
    clear_run_context()
    structlog.reset_defaults()


def last_payload(caplog: pytest.LogCaptureFixture) -> dict[str, object]:
    payload: dict[str, object] = json.loads(caplog.records[-1].getMessage())
    return payload


def test_emits_one_json_object_per_line(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger="pulse"):
        get_logger("pulse.test").info("rows_landed", count=3)
    payload = last_payload(caplog)
    assert payload["event"] == "rows_landed"
    assert payload["count"] == 3
    assert payload["level"] == "info"
    assert payload["logger"] == "pulse.test"
    assert str(payload["timestamp"]).endswith("Z")


def test_bound_run_context_appears_on_every_line(caplog: pytest.LogCaptureFixture) -> None:
    bind_run_context(run_id="run-1", source="reddit", dt="2026-12-22")
    log = get_logger("pulse.test")
    with caplog.at_level(logging.INFO, logger="pulse"):
        log.info("first")
        log.info("second")
    for record in caplog.records:
        payload: dict[str, object] = json.loads(record.getMessage())
        assert payload["run_id"] == "run-1"
        assert payload["source"] == "reddit"
        assert payload["dt"] == "2026-12-22"


def test_optional_context_keys_are_omitted_when_not_given(
    caplog: pytest.LogCaptureFixture,
) -> None:
    bind_run_context(run_id="run-2")
    with caplog.at_level(logging.INFO, logger="pulse"):
        get_logger("pulse.test").info("hello")
    payload = last_payload(caplog)
    assert payload["run_id"] == "run-2"
    assert "source" not in payload
    assert "dt" not in payload


def test_clear_run_context_removes_bound_values(caplog: pytest.LogCaptureFixture) -> None:
    bind_run_context(run_id="run-3")
    clear_run_context()
    with caplog.at_level(logging.INFO, logger="pulse"):
        get_logger("pulse.test").info("after_clear")
    assert "run_id" not in last_payload(caplog)


def test_exceptions_are_rendered_into_the_json(caplog: pytest.LogCaptureFixture) -> None:
    log = get_logger("pulse.test")
    with caplog.at_level(logging.ERROR, logger="pulse"):
        try:
            msg = "bad value"
            raise ValueError(msg)  # noqa: TRY301
        except ValueError:
            log.exception("task_failed")
    payload = last_payload(caplog)
    assert payload["event"] == "task_failed"
    assert "ValueError: bad value" in str(payload["exception"])


def test_configure_sets_the_level_of_the_pulse_logger() -> None:
    configure_logging("warning")
    assert logging.getLogger("pulse").level == logging.WARNING


def test_install_root_handler_attaches_a_stdout_handler_and_is_restorable() -> None:
    root = logging.getLogger()
    saved_handlers, saved_level = list(root.handlers), root.level
    try:
        configure_logging("INFO", install_root_handler=True)
        assert any(getattr(handler, "stream", None) is sys.stdout for handler in root.handlers)
    finally:
        root.handlers[:] = saved_handlers
        root.setLevel(saved_level)
