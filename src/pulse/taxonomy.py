r"""The data tool taxonomy and a regex matcher for finding tool mentions in text.

The taxonomy lives in a dbt seed (``dbt/seeds/tool_taxonomy.csv``) so the same list
drives the Python filters, the SQL baseline and the LLM prompt. Columns:

``tool``, ``category``
    Canonical name and group.
``aliases_regex``
    Unambiguous spellings. A match is always a mention (``apache spark``, ``pyspark``).
``ambiguous_aliases_regex``, ``context_regex``
    Spellings that are also ordinary words (``spark``, ``delta``, ``kafka``). A match
    only counts when ``context_regex`` also matches somewhere in the same text, so
    "Franz Kafka" is ignored but "Kafka consumer lag" is not.

Patterns must be lowercase and use only syntax shared by Python and Trino/Athena
(``\b``, groups, alternation), so the identical pattern works in both: SQL applies it
to ``lower(text)``.
"""

import csv
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from pulse.errors import ConfigError

REQUIRED_COLUMNS = (
    "tool",
    "category",
    "aliases_regex",
    "ambiguous_aliases_regex",
    "context_regex",
)


def default_taxonomy_path() -> Path:
    """Locate the seed in a source checkout. Override with ``TAXONOMY_PATH`` elsewhere."""
    return Path(__file__).resolve().parents[2] / "dbt" / "seeds" / "tool_taxonomy.csv"


@dataclass(frozen=True, slots=True)
class Tool:
    """One tool and the patterns that identify it."""

    name: str
    category: str
    strong: re.Pattern[str] | None
    weak: re.Pattern[str] | None
    context: re.Pattern[str] | None

    def matches(self, text: str) -> bool:
        """Return True if ``text`` mentions this tool."""
        if self.strong is not None and self.strong.search(text):
            return True
        return (
            self.weak is not None
            and self.context is not None
            and self.weak.search(text) is not None
            and self.context.search(text) is not None
        )


def _compile(pattern: str, *, where: str) -> re.Pattern[str] | None:
    if not pattern:
        return None
    try:
        return re.compile(pattern, re.IGNORECASE)
    except re.error as error:
        msg = f"{where}: invalid regex {pattern!r} ({error})"
        raise ConfigError(msg) from error


class Taxonomy:
    """An ordered collection of tools that can find mentions in text."""

    def __init__(self, tools: Sequence[Tool]) -> None:
        """Create a taxonomy from already-compiled tools."""
        self._tools = tuple(tools)

    @property
    def tools(self) -> tuple[Tool, ...]:
        """All tools, in seed order."""
        return self._tools

    @property
    def names(self) -> tuple[str, ...]:
        """Canonical tool names, in seed order."""
        return tuple(tool.name for tool in self._tools)

    def find(self, text: str) -> list[str]:
        """Return the canonical names of tools mentioned in ``text``, in seed order."""
        return [tool.name for tool in self._tools if tool.matches(text)]

    def mentions_any(self, text: str) -> bool:
        """Return True if ``text`` mentions at least one tool."""
        return any(tool.matches(text) for tool in self._tools)

    @classmethod
    def from_csv(cls, path: Path) -> "Taxonomy":
        """Load and validate a taxonomy seed.

        Raises:
            ConfigError: If the file is missing, has the wrong columns, repeats a tool,
                has an invalid regex, or gives ambiguous aliases without a context.
        """
        try:
            handle = path.open(newline="", encoding="utf-8")
        except OSError as error:
            msg = f"Cannot read taxonomy file {path}: {error.strerror}"
            raise ConfigError(msg) from error
        with handle:
            reader = csv.DictReader(handle)
            missing = [name for name in REQUIRED_COLUMNS if name not in (reader.fieldnames or [])]
            if missing:
                msg = f"{path.name} is missing columns: {', '.join(missing)}"
                raise ConfigError(msg)
            tools: list[Tool] = []
            seen: set[str] = set()
            for line, row in enumerate(reader, start=2):
                where = f"{path.name} line {line}"
                name = (row["tool"] or "").strip()
                if not name:
                    msg = f"{where}: tool name is empty"
                    raise ConfigError(msg)
                if name in seen:
                    msg = f"{where}: duplicate tool {name!r}"
                    raise ConfigError(msg)
                seen.add(name)
                strong = _compile(row["aliases_regex"] or "", where=where)
                weak = _compile(row["ambiguous_aliases_regex"] or "", where=where)
                context = _compile(row["context_regex"] or "", where=where)
                if strong is None and weak is None:
                    msg = f"{where}: {name!r} has no aliases"
                    raise ConfigError(msg)
                if weak is not None and context is None:
                    msg = f"{where}: {name!r} has ambiguous aliases but no context_regex"
                    raise ConfigError(msg)
                tools.append(
                    Tool(
                        name=name,
                        category=(row["category"] or "").strip(),
                        strong=strong,
                        weak=weak,
                        context=context,
                    )
                )
        return cls(tools)
