"""Top-level convenience alias for cross-slot whitelist targeting.

Canonical implementation: :mod:`ebook_ab_breaker.whitelist_targeting`.
"""

from ebook_ab_breaker.whitelist_targeting import (  # noqa: F401
    CrossSlotTargetingService,
    TargetingPublicationError,
    TargetingPublishRequest,
    TargetingPublishResult,
    TargetingPublishService,
    WhitelistDirective,
    WhitelistReadbackResult,
    WhitelistTargetingService,
    adjudicate_whitelist,
    parse_publish_request,
    reattribute_outcomes,
    validate_targets,
)

__all__ = [
    "CrossSlotTargetingService",
    "TargetingPublicationError",
    "TargetingPublishRequest",
    "TargetingPublishResult",
    "TargetingPublishService",
    "WhitelistDirective",
    "WhitelistReadbackResult",
    "WhitelistTargetingService",
    "adjudicate_whitelist",
    "parse_publish_request",
    "reattribute_outcomes",
    "validate_targets",
]
