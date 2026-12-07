"""Contracts for cross-slot whitelist targeting publication and read-back attribution.

A *targeting publication* bundles the mutex slot allocation, arbitrated targeting
rules, explicit reader whitelist directives and the platform experiment registry
status.  Whitelist readers whose salted FNV slot naturally lands inside another
committed experiment segment are *cross-slot redirected* to the directive target;
the slot snapshot itself is never rewritten, so every fixed segment keeps its
promised exposure.  The adjudication ledger records the traffic source of each
redirect so the dropout monitor attributes exposure to the actual routed group.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from ebook_ab_breaker.reader_fnv_assigner.contracts import ReaderAssignmentDecision

# --- Structured error codes -------------------------------------------------

ERR_TARGET_PUBLICATION_INVALID = "ERR_TARGET_PUBLICATION_INVALID"
ERR_RULE_TARGET_EXPERIMENT_OFFLINE = "ERR_RULE_TARGET_EXPERIMENT_OFFLINE"
ERR_RULE_TARGET_EXPERIMENT_UNKNOWN = "ERR_RULE_TARGET_EXPERIMENT_UNKNOWN"
ERR_INVALID_RECOMMENDATION_GROUP = "ERR_INVALID_RECOMMENDATION_GROUP"
ERR_PUBLICATION_ID_CONFLICT = "ERR_PUBLICATION_ID_CONFLICT"
ERR_WHITELIST_READER_EMPTY = "ERR_WHITELIST_READER_EMPTY"
ERR_TRAFFIC_SOURCE_QUOTA_EXCEEDED = "ERR_TRAFFIC_SOURCE_QUOTA_EXCEEDED"
ERR_ACTIVE_TARGETING_MISSING = "ERR_ACTIVE_TARGETING_MISSING"
ERR_TARGETING_VERSION_ATTRIBUTION_MISMATCH = "ERR_TARGETING_VERSION_ATTRIBUTION_MISMATCH"

# Shorter spellings denoting the same domain condition.
ERR_TARGET_EXPERIMENT_OFFLINE = ERR_RULE_TARGET_EXPERIMENT_OFFLINE
ERR_TARGET_EXPERIMENT_NOT_FOUND = ERR_RULE_TARGET_EXPERIMENT_UNKNOWN
ERR_TARGET_VARIANT_INVALID = ERR_INVALID_RECOMMENDATION_GROUP
ERR_WHITELIST_PUBLICATION_CONFLICT = ERR_PUBLICATION_ID_CONFLICT

# Registry lifecycle statuses.
REGISTRY_STATUS_ACTIVE = "active"
REGISTRY_STATUS_OFFLINE = "offline"

# Traffic-source adjudication kinds.
SOURCE_KIND_SELF_TARGET = "SELF_TARGET_SLOT"
SOURCE_KIND_CROSS_SLOT_COMMITTED = "CROSS_SLOT_COMMITTED_SEGMENT"
SOURCE_KIND_CROSS_SLOT_UNALLOCATED_POOL = "CROSS_SLOT_UNALLOCATED_POOL"
SOURCE_KIND_NO_NATURAL_OWNER = "NO_NATURAL_SLOT"


class TargetingPublicationError(ValueError):
    """Domain error for targeting publication validation and idempotency conflicts."""

    def __init__(
        self,
        code: str,
        message: str,
        violations: tuple["TargetValidationViolation", ...] = (),
    ) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message
        self.violations = tuple(violations)

    def to_payload(self) -> dict[str, object]:
        """JSON-serializable error payload including structured violations."""
        return {
            "error_code": self.code,
            "message": self.message,
            "violations": [v.to_dict() for v in self.violations],
        }


@dataclass(frozen=True)
class ExperimentRegistration:
    """Platform registry entry: an experiment's online status and recommendation groups."""

    experiment_id: str
    status: str = REGISTRY_STATUS_ACTIVE
    recommendation_groups: tuple[str, ...] = ()
    layer_id: str = ""
    description: str = ""

    def is_active(self) -> bool:
        return self.status == REGISTRY_STATUS_ACTIVE


@dataclass(frozen=True)
class WhitelistDirective:
    """An explicit reader-whitelist cross-slot targeting directive.

    ``reader_ids`` is the roster of readers the curation/whitelist program wants
    to reach.  ``experiment_id`` / ``target_variant_id`` name the target experiment
    and its recommendation group.  ``traffic_source_policy`` selects how the
    adjudicator labels and budgets the borrowed traffic source.
    """

    directive_id: str
    experiment_id: str
    reader_ids: tuple[str, ...]
    target_variant_id: str | None = None
    rule_id: str | None = None
    layer_id: str = ""
    audience_segment: str = "curation_whitelist"
    priority_score: int = 200
    rule_type: str = "curation_whitelist"
    action: str = "force_variant"
    traffic_source_policy: str = "natural_owner"
    max_source_redirects: int | None = None
    enabled: bool = True
    description: str = ""

    def effective_rule_id(self) -> str:
        return self.rule_id or self.directive_id


@dataclass(frozen=True)
class TargetingPublishRequest:
    """Parsed, normalized targeting publication request."""

    layer_id: str
    publication_id: str | None
    total_slots: int
    hash_salt: str
    reason: str
    demands: tuple[object, ...]
    rules: tuple[object, ...]
    directives: tuple[WhitelistDirective, ...]
    registry: tuple[ExperimentRegistration, ...]
    expected_prior_version: int | None = None

    def routing_fingerprint(self) -> dict[str, object]:
        """Return the routing-affecting subset hashed for idempotency conflict checks."""
        return {
            "layer_id": self.layer_id,
            "total_slots": self.total_slots,
            "hash_salt": self.hash_salt,
            "experiments": [
                (
                    str(d.experiment_id),
                    str(getattr(d, "layer_id", self.layer_id)),
                    float(d.traffic_ratio),
                    tuple(
                        (str(v.variant_id), float(v.weight), bool(v.is_control))
                        for v in d.variants
                    ),
                    list(d.pinned_range) if d.pinned_range is not None else None,
                    bool(d.is_tripped_to_control),
                )
                for d in self.demands
            ],
            "targeting_rules": [
                (
                    r.rule_id,
                    r.layer_id,
                    r.audience_segment,
                    r.experiment_id,
                    int(r.priority_score),
                    r.rule_type,
                    r.action,
                    r.target_variant_id,
                )
                for r in self.rules
            ],
            "directives": [
                (
                    d.directive_id,
                    d.rule_id,
                    d.audience_segment,
                    d.experiment_id,
                    d.target_variant_id,
                    tuple(sorted(d.reader_ids)),
                    int(d.priority_score),
                    d.rule_type,
                    d.action,
                    d.traffic_source_policy,
                    d.max_source_redirects,
                    bool(d.enabled),
                )
                for d in self.directives
            ],
            "experiment_registry": [
                (
                    e.experiment_id,
                    e.status,
                    tuple(sorted(e.recommendation_groups)),
                    e.layer_id,
                )
                for e in self.registry
            ],
        }


@dataclass(frozen=True)
class TargetValidationViolation:
    """One rule/directive target that fails publication validation."""

    rule_ref: str
    rule_kind: str
    experiment_id: str
    code: str
    message: str
    target_variant_id: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "rule_ref": self.rule_ref,
            "rule_kind": self.rule_kind,
            "experiment_id": self.experiment_id,
            "code": self.code,
            "message": self.message,
            "target_variant_id": self.target_variant_id,
        }


@dataclass(frozen=True)
class CrossSlotTransferRecord:
    """Ledger row for one whitelist reader's cross-slot traffic transfer."""

    publication_id: str
    directive_id: str
    reader_id: str
    slot_index: int
    source_kind: str
    source_experiment_id: str | None
    source_variant_id: str | None
    source_slot_range: tuple[int, int] | None
    target_experiment_id: str
    target_variant_id: str
    routing_reason: str
    traffic_source: str
    cross_slot: bool


@dataclass(frozen=True)
class WhitelistReadbackEntry:
    """Read-back result for one whitelist reader: natural source vs actual exposure."""

    reader_id: str
    audience_segment: str
    fnv64_digest: int
    slot_index: int
    source_kind: str
    actual_experiment_id: str | None
    actual_variant_id: str | None
    is_control: bool
    routing_reason: str
    catalog_version: int
    config_hash: str
    directive_id: str | None = None
    rule_id: str | None = None
    source_experiment_id: str | None = None
    source_variant_id: str | None = None
    source_slot_range: tuple[int, int] | None = None
    traffic_source: str | None = None
    cross_slot: bool = False
    publication_id: str | None = None
    decision: ReaderAssignmentDecision | None = field(default=None, repr=False)

    def to_dict(self) -> dict[str, object]:
        return {
            "reader_id": self.reader_id,
            "directive_id": self.directive_id,
            "rule_id": self.rule_id,
            "audience_segment": self.audience_segment,
            "fnv64_digest": self.fnv64_digest,
            "slot_index": self.slot_index,
            "source_kind": self.source_kind,
            "source_experiment_id": self.source_experiment_id,
            "source_variant_id": self.source_variant_id,
            "source_slot_range": list(self.source_slot_range) if self.source_slot_range else None,
            "actual_experiment_id": self.actual_experiment_id,
            "actual_variant_id": self.actual_variant_id,
            "is_control": self.is_control,
            "routing_reason": self.routing_reason,
            "traffic_source": self.traffic_source,
            "cross_slot": self.cross_slot,
            "catalog_version": self.catalog_version,
            "config_hash": self.config_hash,
            "publication_id": self.publication_id,
            "decision": _decision_to_dict(self.decision) if self.decision is not None else None,
        }


def _decision_to_dict(decision: ReaderAssignmentDecision) -> dict[str, object]:
    from dataclasses import asdict

    return asdict(decision)


@dataclass(frozen=True)
class TrafficSourceAdjudication:
    """Deterministic adjudication summary of where cross-slot traffic is sourced."""

    layer_id: str
    publication_id: str | None
    policy: str
    total_whitelist_readers: int
    cross_slot_redirect_count: int
    self_target_count: int
    unallocated_source_count: int
    source_breakdown: dict[str, int]
    primary_source: str | None
    committed_slot_sum: int
    slot_layout_digest: str
    promised_exposure_preserved: bool
    transfers: tuple[CrossSlotTransferRecord, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "layer_id": self.layer_id,
            "publication_id": self.publication_id,
            "policy": self.policy,
            "total_whitelist_readers": self.total_whitelist_readers,
            "cross_slot_redirect_count": self.cross_slot_redirect_count,
            "self_target_count": self.self_target_count,
            "unallocated_source_count": self.unallocated_source_count,
            "source_breakdown": dict(sorted(self.source_breakdown.items())),
            "primary_source": self.primary_source,
            "committed_slot_sum": self.committed_slot_sum,
            "slot_layout_digest": self.slot_layout_digest,
            "promised_exposure_preserved": self.promised_exposure_preserved,
            "transfers": [_transfer_to_dict(t) for t in self.transfers],
        }


def _transfer_to_dict(t: CrossSlotTransferRecord) -> dict[str, object]:
    return {
        "publication_id": t.publication_id,
        "directive_id": t.directive_id,
        "reader_id": t.reader_id,
        "slot_index": t.slot_index,
        "source_kind": t.source_kind,
        "source_experiment_id": t.source_experiment_id,
        "source_variant_id": t.source_variant_id,
        "source_slot_range": list(t.source_slot_range) if t.source_slot_range else None,
        "target_experiment_id": t.target_experiment_id,
        "target_variant_id": t.target_variant_id,
        "routing_reason": t.routing_reason,
        "traffic_source": t.traffic_source,
        "cross_slot": t.cross_slot,
    }


@dataclass(frozen=True)
class WhitelistReadbackResult:
    """Complete read-back output bound to one published catalog version."""

    layer_id: str
    publication_id: str | None
    catalog_version: int
    config_hash: str
    entries: tuple[WhitelistReadbackEntry, ...]
    adjudication: TrafficSourceAdjudication

    def to_dict(self) -> dict[str, object]:
        return {
            "layer_id": self.layer_id,
            "publication_id": self.publication_id,
            "catalog_version": self.catalog_version,
            "config_hash": self.config_hash,
            "readback": [e.to_dict() for e in self.entries],
            "adjudication": self.adjudication.to_dict(),
        }
