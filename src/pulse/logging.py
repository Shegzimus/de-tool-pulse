"""Structured JSON logging built on structlog and the standard library.

Log lines are emitted through the stdlib ``logging`` module, so Airflow's task log
handlers (and CloudWatch later) capture them without extra wiring. Each line is one
JSON object. Run context such as ``run_id``, ``source`` and ``dt`` is bound once with
:func:`bind_run_context` and appears on every following line in that task.
"""

import logging
import sys
from typing import TYPE_CHECKING, cast

import structlog
from structlog.contextvars import bind_contextvars, clear_contextvars, merge_contextvars

if TYPE_CHECKING:
    from structlog.typing import Processor


def configure_logging(level: str = "INFO", *, install_root_handler: bool = False) -> None:
    """Configure structlog to emit JSON lines through stdlib logging.

    Args:
        level: Minimum level for the ``pulse`` logger, for example ``"DEBUG"``.
        install_root_handler: When True, also attach a stdout handler to the root
            logger. Use this in standalone scripts. Leave it False inside Airflow so
            Airflow's own handlers stay in charge.
    """
    processors: list[Processor] = [
        merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=False,
    )
    logging.getLogger("pulse").setLevel(level.upper())
    if install_root_handler:
        logging.basicConfig(
            level=level.upper(), format="%(message)s", stream=sys.stdout, force=True
        )


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Return a structured logger. Pass ``__name__`` from the calling module."""
    return cast("structlog.stdlib.BoundLogger", structlog.get_logger(name))


def bind_run_context(*, run_id: str, source: str | None = None, dt: str | None = None) -> None:
    """Attach run identifiers to every log line emitted in the current context."""
    values: dict[str, str] = {"run_id": run_id}
    if source is not None:
        values["source"] = source
    if dt is not None:
        values["dt"] = dt
    bind_contextvars(**values)


def clear_run_context() -> None:
    """Remove all bound run identifiers."""
    clear_contextvars()
