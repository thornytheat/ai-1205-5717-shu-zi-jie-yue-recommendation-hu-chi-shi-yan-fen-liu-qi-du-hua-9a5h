"""Compatibility alias package for cross-slot whitelist targeting.

The canonical implementation lives in :mod:`ebook_ab_breaker.whitelist_targeting`;
this package re-exports its public API so imports using the cross-slot naming
(including ``ebook_ab_breaker.cross_slot_targeting.service``) resolve.
"""

from ebook_ab_breaker.whitelist_targeting import *  # noqa: F401,F403
from ebook_ab_breaker.whitelist_targeting import (  # noqa: F401
    CrossSlotTargetingService,
    CrossSlotWhitelistService,
    TargetingPublishResult,
    TargetingPublishService,
    TargetingService,
    WhitelistCrossSlotService,
    WhitelistTargetingService,
)

__all__ = [
    "CrossSlotTargetingService",
    "CrossSlotWhitelistService",
    "TargetingPublishResult",
    "TargetingPublishService",
    "TargetingService",
    "WhitelistCrossSlotService",
    "WhitelistTargetingService",
]
