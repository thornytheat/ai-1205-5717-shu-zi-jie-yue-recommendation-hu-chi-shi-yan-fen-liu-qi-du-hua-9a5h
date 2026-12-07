"""Convenience alias module for the whitelist cross-slot targeting service."""

from ebook_ab_breaker.whitelist_targeting import (  # noqa: F401
    CrossSlotTargetingService,
    TargetingPublicationError,
    WhitelistDirective,
    WhitelistTargetingService,
    WhitelistReadbackResult,
    adjudicate_whitelist,
    parse_publish_request,
)

__all__ = [
    "CrossSlotTargetingService",
    "TargetingPublicationError",
    "WhitelistDirective",
    "WhitelistReadbackResult",
    "WhitelistTargetingService",
    "adjudicate_whitelist",
    "parse_publish_request",
]
