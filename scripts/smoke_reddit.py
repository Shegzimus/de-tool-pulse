"""Live smoke test for the Reddit source: fetch a few real posts and print them.

Run with ``make smoke-reddit`` after putting real values in ``.env``. This makes real
(read-only) API calls, so it is not part of the test suite.
"""

import itertools
import sys
from datetime import UTC, datetime, timedelta

from pulse.config import Settings, get_settings
from pulse.errors import SourceError
from pulse.logging import configure_logging
from pulse.quality.quarantine import validate_records
from pulse.sources.base import TimeWindow
from pulse.sources.reddit import RedditSource


def main(limit: int = 5, settings: Settings | None = None, now: datetime | None = None) -> int:
    """Fetch up to ``limit`` recent posts. Return 0 on success, 1 if unconfigured, 2 on failure."""
    configure_logging("WARNING", install_root_handler=True)
    config = settings if settings is not None else get_settings()
    source = RedditSource.from_settings(config, subreddit=config.reddit_subreddits[0])
    if source is None:
        sys.stderr.write(
            "Reddit is not configured. Set REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET and "
            "REDDIT_USERNAME in .env (see MANUAL_STEPS.local.md).\n"
        )
        return 1

    end = now if now is not None else datetime.now(UTC)
    window = TimeWindow(end - timedelta(hours=6), end)
    try:
        with source:
            records = list(itertools.islice(source.fetch(window), limit))
    except SourceError as error:
        sys.stderr.write(f"Reddit fetch failed: {error}\n")
        return 2

    outcome = validate_records(records, source.contract, source=source.name, run_id="smoke")
    for post in outcome.valid:
        sys.stdout.write(f"{post.id}  score={post.score:>5}  {post.title[:70]}\n")
    sys.stdout.write(
        f"r/{source.entity}: {len(outcome.valid)} valid, {len(outcome.rejected)} rejected\n"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
