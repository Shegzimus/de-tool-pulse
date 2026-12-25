"""Shared boto3 setup so every AWS client retries and authenticates the same way."""

from __future__ import annotations

from typing import TYPE_CHECKING

import boto3
from botocore.config import Config

if TYPE_CHECKING:
    from pulse.config import Settings

RETRY_CONFIG = Config(retries={"mode": "standard", "max_attempts": 5})
"""boto3's standard retry mode: exponential backoff with jitter on throttling and 5xx."""


def make_session(settings: Settings) -> boto3.Session:
    """Create a boto3 session from the settings.

    ``AWS_PROFILE`` and ``AWS_REGION`` are optional. Left unset (or still a
    placeholder), boto3 falls back to its default credential chain, which is what
    you want on the EC2 host (instance role) and in CI (OIDC credentials).
    """
    profile = settings.aws_profile if settings.is_configured("aws_profile") else None
    region = settings.aws_region if settings.is_configured("aws_region") else None
    return boto3.Session(profile_name=profile, region_name=region)
