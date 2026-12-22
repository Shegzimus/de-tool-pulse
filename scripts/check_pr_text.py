"""Fail when a pull request title or body contains emoji.

The title and body are read from the PR_TITLE and PR_BODY environment variables,
never from command-line arguments, so untrusted PR text is never interpreted by a
shell. Usage in CI: ``python3 scripts/check_pr_text.py`` (standard library only).
"""

import os
import sys
import unicodedata
from collections.abc import Mapping

# Inclusive (start, end) code point ranges that count as emoji. Ordinary typography
# such as arrows (U+2190 block), bullets and dashes is deliberately not listed.
EMOJI_RANGES: tuple[tuple[int, int], ...] = (
    (0x1F000, 0x1FAFF),  # pictographs, emoticons, transport, flags, supplemental symbols
    (0x2600, 0x27BF),  # miscellaneous symbols and dingbats (includes check marks)
    (0x2300, 0x23FF),  # miscellaneous technical (watch, hourglass, media controls)
    (0x2B00, 0x2BFF),  # stars, large arrows and squares
    (0x2934, 0x2935),  # curved arrows with emoji presentation
    (0x3030, 0x3030),  # wavy dash
    (0x303D, 0x303D),  # part alternation mark
    (0x3297, 0x3299),  # circled ideographs
    (0x20E3, 0x20E3),  # combining enclosing keycap
    (0x200D, 0x200D),  # zero width joiner used to build emoji sequences
    (0xFE0F, 0xFE0F),  # emoji variation selector
)


def is_emoji(char: str) -> bool:
    """Return True if the single character falls in an emoji code point range."""
    code = ord(char)
    return any(start <= code <= end for start, end in EMOJI_RANGES)


def find_emoji(text: str) -> list[str]:
    """List each distinct emoji character in ``text`` as ``U+XXXX NAME``, in order."""
    found: list[str] = []
    for char in text:
        label = f"U+{ord(char):04X} {unicodedata.name(char, 'UNNAMED')}"
        if is_emoji(char) and label not in found:
            found.append(label)
    return found


def main(environ: Mapping[str, str] | None = None) -> int:
    """Check PR_TITLE and PR_BODY. Return 0 when clean, 1 when emoji are present."""
    env = os.environ if environ is None else environ
    fields = {"title": env.get("PR_TITLE", ""), "body": env.get("PR_BODY", "")}
    failed = False
    for name, text in fields.items():
        for label in find_emoji(text):
            failed = True
            sys.stderr.write(f"PR {name} contains an emoji: {label}\n")
    if failed:
        sys.stderr.write("Emoji are not allowed in PR titles or descriptions. Remove them.\n")
        return 1
    sys.stdout.write("PR text check passed: no emoji found.\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
