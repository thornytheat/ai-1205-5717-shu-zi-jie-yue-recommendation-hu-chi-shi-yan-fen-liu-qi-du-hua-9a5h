"""Data contracts and error codes for salted 64-bit FNV-1a reader assignment."""

from __future__ import annotations

from dataclasses import dataclass

ERR_EMPTY_READER_ID = "ERR_EMPTY_READER_ID"
ERR_STALE_ASSIGNER_CACHE = "ERR_STALE_ASSIGNER_CACHE"
ERR_INVALID_TOTAL_SLOTS = "ERR_INVALID_TOTAL_SLOTS"

REASON_MUTEX_SLOT_MATCH = "MUTEX_SLOT_MATCH"
REASON_RULE_OVERRIDE = "RULE_OVERRIDE"
REASON_BREAKER_TRIPPED_TO_CONTROL = "BREAKER_TRIPPED_TO_CONTROL"
REASON_UNALLOCATED_SLOT = "UNALLOCATED_SLOT"
REASON_WHITELIST_DIRECT_TARGET = "WHITELIST_DIRECT_TARGET"
REASON_CROSS_SLOT_WHITELIST_REDIRECT = "CROSS_SLOT_WHITELIST_REDIRECT"

# Traffic-source adjudication labels for cross-slot whitelist routing.
TRAFFIC_SOURCE_SELF_SLOT = "SELF_SLOT"
TRAFFIC_SOURCE_COMMITTED_SEGMENT = "COMMITTED_FIXED_SEGMENT"
TRAFFIC_SOURCE_UNALLOCATED_POOL = "UNALLOCATED_SLOT_POOL"
TRAFFIC_SOURCE_POLICY_NATURAL_OWNER = "natural_owner"
TRAFFIC_SOURCE_POLICY_CROSS_SLOT_POOL = "cross_slot_pool"


class ReaderAssignerError(ValueError):
    """Domain error for reader bucketing and assignment failures."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class ReaderAssignmentRequest:
    """Reader context passed to deterministic salted FNV-1a bucketing."""

    reader_id: str
    layer_id: str
    audience_segment: str = "general"
    request_ts: int = 0


@dataclass(frozen=True)
class ReaderAssignmentDecision:
    """Immutable routing output for a single reader request."""

    reader_id: str
    layer_id: str
    audience_segment: str
    slot_index: int
    fnv64_digest: int
    experiment_id: str | None
    variant_id: str | None
    is_control: bool
    routing_reason: str
    catalog_version: int
    config_hash: str
    cache_hit: bool = False
    # Cross-slot whitelist attribution: the reader's natural FNV slot owner is the
    # traffic source; experiment_id/variant_id above remain the ACTUAL exposure.
    source_experiment_id: str | None = None
    source_variant_id: str | None = None
    cross_slot: bool = False
    directive_id: str | None = None
    publication_id: str | None = None
    traffic_source: str | None = None


@dataclass(frozen=True)
class DispersionReport:
    """Slot uniformity summary over a batch of reader assignments."""

    layer_id: str
    total_readers: int
    unique_slots_hit: int
    experiment_counts: dict[str, int]
    variant_counts: dict[str, int]
    tripped_to_control_count: int
    unallocated_count: int
