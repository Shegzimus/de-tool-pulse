"""Record contracts for data landed in the raw layer.

Every record written to S3 is wrapped in an :class:`Envelope` (when it was ingested,
by which run, from which source, under which schema version) around a *raw* payload
that follows the source's own field names.

Raw payload models enforce the fields the pipeline depends on, with real types, but
keep any unknown extra fields (``extra="allow"``). That keeps the raw layer verbatim
and forward compatible: if Reddit adds a field tomorrow nothing breaks, and the new
field is preserved for later use.

Always parametrize the envelope, for example ``Envelope[RawRedditPost]``, so the
payload serializes with its extra fields.
"""

from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, Strict

SCHEMA_VERSION = 1

SourceName = Literal["reddit", "hackernews", "llm"]


class RawModel(BaseModel):
    """Base for raw source payloads: immutable, unknown fields preserved."""

    model_config = ConfigDict(frozen=True, extra="allow", populate_by_name=True)


class RawRedditPost(RawModel):
    """A post as returned by Reddit's JSON API (``/r/{sub}/new``, ``/api/info``).

    ``edited`` is the field the 2024 pipeline got wrong. Reddit sends ``false`` for a
    post that was never edited and a Unix timestamp (a number) for one that was. It is
    never ``true``, and a bool must not be accepted as a number, hence the strict float.
    """

    id: str = Field(min_length=1)
    title: str
    score: int
    num_comments: int = Field(ge=0)
    author: str | None
    created_utc: float = Field(gt=0)
    url: str
    over_18: bool
    edited: Literal[False] | Annotated[float, Strict()]
    spoiler: bool
    stickied: bool
    selftext: str = ""
    subreddit: str = Field(min_length=1)
    permalink: str
    upvote_ratio: float = Field(ge=0, le=1)


class RawHNStory(RawModel):
    """A story hit from the Hacker News Algolia search API."""

    object_id: str = Field(alias="objectID", min_length=1)
    title: str
    url: str | None = None
    author: str | None = None
    points: int | None = None
    num_comments: int | None = Field(default=None, ge=0)
    created_at_i: int = Field(gt=0)
    story_text: str | None = None
    tags: list[str] = Field(default_factory=list, alias="_tags")


class Envelope[T: BaseModel](BaseModel):
    """Metadata wrapper written around every raw payload."""

    model_config = ConfigDict(frozen=True)

    schema_version: int = SCHEMA_VERSION
    source: SourceName
    ingested_at: AwareDatetime
    run_id: str = Field(min_length=1)
    payload: T
