"""Deterministic cross-slot traffic-source adjudication and whitelist read-back.

The engine never mutates the committed slot snapshot.  For every whitelist reader
it first resolves the *natural* FNV slot owner (the traffic source that fixed
slot segments have already promised), then applies the winning whitelist
directive as an overlay and records the *actual* exposure attribution.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from typing import Mapping, Sequence

from ebook_ab_breaker.core.ebook_wal import canonical_config_hash
from ebook_ab_breaker.reader_fnv_assigner.contracts import (
    REASON_BREAKER_TRIPPED_TO_CONTROL,
    REASON_CROSS_SLOT_WHITELIST_REDIRECT,
    REASON_MUTEX_SLOT_MATCH,
    REASON_UNALLOCATED_SLOT,
    REASON_WHITELIST_DIRECT_TARGET,
    ReaderAssignmentDecision,
    ReaderAssignmentRequest,
)
from ebook_ab_breaker.reader_fnv_assigner.fnv_bucketer import (
    compute_salted_slot,
    assign_reader_from_snapshot,
)
from ebook_ab_breaker.shelf_mutex_slots.contracts import (
    SlotAllocationSnapshot,
    SlotInterval,
)
from ebook_ab_breaker.shelf_mutex_slots.mutex_allocator import RULE_TYPE_WEIGHTS

from .contracts import (
    SOURCE_KIND_CROSS_SLOT_COMMITTED,
    SOURCE_KIND_CROSS_SLOT_UNALLOCATED_POOL,
    SOURCE_KIND_NO_NATURAL_OWNER,
    SOURCE_KIND_SELF_TARGET,
    CrossSlotTransferRecord,
    TrafficSourceAdjudication,
    TargetingPublicationError,
    WhitelistDirective,
    WhitelistReadbackEntry,
    WhitelistReadbackResult,
    ERR_TRAFFIC_SOURCE_QUOTA_EXCEEDED,
)


def _variant_at_slot(interval: SlotInterval, slot_index: int) -> tuple[str, bool]:
    for vr in interval.variant_ranges:
        if vr.slot_start <= slot_index < vr.slot_end:
            return vr.variant_id, vr.is_control
    return interval.control_variant_id, True


def _unallocated_range_for_slot(
    unallocated_ranges: Sequence[tuple[int, int]], slot_index: int
) -> tuple[int, int] | None:
    for start, end in unallocated_ranges:
        if start <= slot_index < end:
            return (start, end)
    return None


def winning_directive_for_reader(
    reader_id: str,
    directives: Sequence[WhitelistDirective],
) -> WhitelistDirective | None:
    """Elect the unique winning directive for a roster reader by the fixed total order."""
    candidates = [
        d
        for d in directives
        if d.enabled and reader_id in d.reader_ids
    ]
    if not candidates:
        return None
    return sorted(
        candidates,
        key=lambda d: (
            -int(d.priority_score),
            -RULE_TYPE_WEIGHTS.get(d.rule_type, 0),
            d.directive_id,
        ),
    )[0]


def _slot_layout_digest(snapshot: SlotAllocationSnapshot) -> str:
    return canonical_config_hash(
        [
            (
                iv.experiment_id,
                iv.layer_id,
                iv.slot_start,
                iv.slot_end,
                iv.control_variant_id,
                bool(iv.is_tripped_to_control),
                [(vr.variant_id, vr.slot_start, vr.slot_end, bool(vr.is_control)) for vr in iv.variant_ranges],
            )
            for iv in sorted(snapshot.intervals, key=lambda i: (i.slot_start, i.slot_end))
        ]
    )


def adjudicate_whitelist(
    snapshot: SlotAllocationSnapshot,
    directives: Sequence[WhitelistDirective],
    *,
    publication_id: str | None = None,
    reader_segments: Mapping[str, str] | None = None,
    reader_overrides: Sequence[str] | None = None,
) -> WhitelistReadbackResult:
    """Resolve every whitelist reader's natural source and actual routed exposure."""
    reader_segments = reader_segments or {}

    # Build the ordered roster: explicit reader_overrides (ad-hoc read-back) or the
    # union of directive rosters.  Duplicate readers are evaluated once and the
    # per-reader winning directive decides the overlay.
    if reader_overrides is not None:
        roster = tuple(dict.fromkeys(reader_overrides))
    else:
        roster = tuple(
            dict.fromkeys(
                reader_id
                for directive in directives
                if directive.enabled
                for reader_id in directive.reader_ids
            )
        )

    target_intervals = {iv.experiment_id: iv for iv in snapshot.intervals}
    entries: list[WhitelistReadbackEntry] = []
    transfers: list[CrossSlotTransferRecord] = []
    breakdown: Counter[str] = Counter()
    per_directive_cross_counts: dict[str, int] = {}

    for reader_id in roster:
        digest, slot_index = compute_salted_slot(
            reader_id=reader_id,
            layer_id=snapshot.layer_id,
            hash_salt=snapshot.hash_salt,
            total_slots=snapshot.total_slots,
        )

        # Natural baseline under the snapshot with no audience rule applied.
        natural_req = ReaderAssignmentRequest(
            reader_id=reader_id,
            layer_id=snapshot.layer_id,
            audience_segment="__natural_baseline__",
        )
        natural_decision = assign_reader_from_snapshot(natural_req, snapshot)
        source_exp = natural_decision.experiment_id
        source_variant = natural_decision.variant_id
        source_range: tuple[int, int] | None = None
        natural_iv = next((iv for iv in snapshot.intervals if iv.experiment_id == source_exp), None)
        if natural_iv is not None:
            source_range = (natural_iv.slot_start, natural_iv.slot_end)
        else:
            source_range = _unallocated_range_for_slot(snapshot.unallocated_ranges, slot_index)

        directive = winning_directive_for_reader(reader_id, directives)

        if directive is None:
            # No whitelist overlay for this reader: actual == natural slot assignment.
            source_kind = (
                SOURCE_KIND_SELF_TARGET
                if source_exp is not None and natural_decision.routing_reason == REASON_MUTEX_SLOT_MATCH
                else SOURCE_KIND_CROSS_SLOT_UNALLOCATED_POOL
            )
            if natural_decision.routing_reason == REASON_UNALLOCATED_SLOT:
                source_kind = SOURCE_KIND_CROSS_SLOT_UNALLOCATED_POOL
            entry = WhitelistReadbackEntry(
                reader_id=reader_id,
                audience_segment=reader_segments.get(reader_id, "general"),
                fnv64_digest=digest,
                slot_index=slot_index,
                source_kind=source_kind,
                source_experiment_id=source_exp,
                source_variant_id=source_variant,
                source_slot_range=source_range,
                actual_experiment_id=natural_decision.experiment_id,
                actual_variant_id=natural_decision.variant_id,
                is_control=natural_decision.is_control,
                routing_reason=natural_decision.routing_reason,
                traffic_source=source_exp or "unallocated_pool",
                cross_slot=False,
                catalog_version=snapshot.catalog_version,
                config_hash=snapshot.config_hash,
                publication_id=publication_id,
                decision=natural_decision,
            )
            breakdown[source_exp or "unallocated_pool"] += 1
            entries.append(entry)
            continue

        target_iv = target_intervals[directive.experiment_id]
        segment = reader_segments.get(reader_id, directive.audience_segment)

        # Classify the traffic source before applying the overlay.
        if source_exp is None or natural_decision.routing_reason == REASON_UNALLOCATED_SLOT:
            source_kind = SOURCE_KIND_CROSS_SLOT_UNALLOCATED_POOL
            traffic_source_key = "unallocated_pool"
            cross_slot = True
        elif source_exp == directive.experiment_id:
            source_kind = SOURCE_KIND_SELF_TARGET
            traffic_source_key = f"segment:{source_exp}"
            cross_slot = False
        else:
            source_kind = SOURCE_KIND_CROSS_SLOT_COMMITTED
            traffic_source_key = f"segment:{source_exp}"
            cross_slot = True
            per_directive_cross_counts[directive.directive_id] = (
                per_directive_cross_counts.get(directive.directive_id, 0) + 1
            )

        # Optional borrow budget protects the fixed-segment commitment accounting.
        if (
            directive.max_source_redirects is not None
            and per_directive_cross_counts[directive.directive_id] > directive.max_source_redirects
        ):
            raise TargetingPublicationError(
                ERR_TRAFFIC_SOURCE_QUOTA_EXCEEDED,
                (
                    f"Directive '{directive.directive_id}' cross-slot redirects exceed "
                    f"max_source_redirects={directive.max_source_redirects}"
                ),
            )

        # Breaker priority (SPEC 1.2): a tripped TARGET forces control even for the
        # whitelist overlay; source attribution is still recorded for the ledger.
        if target_iv.is_tripped_to_control:
            actual_exp = target_iv.experiment_id
            actual_variant = target_iv.control_variant_id
            is_control = True
            reason = REASON_BREAKER_TRIPPED_TO_CONTROL
        elif directive.target_variant_id is not None:
            actual_variant = directive.target_variant_id
            is_control = target_iv.control_variant_id == actual_variant
            reason = REASON_CROSS_SLOT_WHITELIST_REDIRECT if cross_slot else REASON_WHITELIST_DIRECT_TARGET
            actual_exp = directive.experiment_id
        else:
            actual_exp = directive.experiment_id
            actual_variant = target_iv.control_variant_id
            is_control = True
            reason = REASON_CROSS_SLOT_WHITELIST_REDIRECT if cross_slot else REASON_WHITELIST_DIRECT_TARGET

        decision = ReaderAssignmentDecision(
            reader_id=reader_id,
            layer_id=snapshot.layer_id,
            audience_segment=segment,
            slot_index=slot_index,
            fnv64_digest=digest,
            experiment_id=actual_exp,
            variant_id=actual_variant,
            is_control=is_control,
            routing_reason=reason,
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
            source_experiment_id=source_exp,
            source_variant_id=source_variant,
            cross_slot=cross_slot,
            directive_id=directive.directive_id,
            publication_id=publication_id,
            traffic_source=traffic_source_key,
        )
        entry = WhitelistReadbackEntry(
            reader_id=reader_id,
            directive_id=directive.directive_id,
            rule_id=directive.effective_rule_id(),
            audience_segment=segment,
            fnv64_digest=digest,
            slot_index=slot_index,
            source_kind=source_kind,
            source_experiment_id=source_exp,
            source_variant_id=source_variant,
            source_slot_range=source_range,
            actual_experiment_id=actual_exp,
            actual_variant_id=actual_variant,
            is_control=is_control,
            routing_reason=reason,
            traffic_source=traffic_source_key,
            cross_slot=cross_slot,
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
            publication_id=publication_id,
            decision=decision,
        )
        transfer = CrossSlotTransferRecord(
            publication_id=publication_id or "",
            directive_id=directive.directive_id,
            reader_id=reader_id,
            slot_index=slot_index,
            source_kind=source_kind,
            source_experiment_id=source_exp,
            source_variant_id=source_variant,
            source_slot_range=source_range,
            target_experiment_id=directive.experiment_id,
            target_variant_id=actual_variant,
            routing_reason=reason,
            traffic_source=traffic_source_key,
            cross_slot=cross_slot,
        )
        transfers.append(transfer)
        breakdown[traffic_source_key] += 1
        entries.append(entry)

    cross_count = sum(1 for e in entries if e.cross_slot)
    self_target_count = sum(1 for e in entries if e.source_kind == SOURCE_KIND_SELF_TARGET and e.directive_id)
    unallocated_count = sum(1 for e in entries if e.source_kind == SOURCE_KIND_CROSS_SLOT_UNALLOCATED_POOL)

    if breakdown:
        primary_source = sorted(breakdown.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
    else:
        primary_source = None

    adjudication = TrafficSourceAdjudication(
        layer_id=snapshot.layer_id,
        publication_id=publication_id,
        policy=directives[0].traffic_source_policy if directives else "natural_owner",
        total_whitelist_readers=len(roster),
        cross_slot_redirect_count=cross_count,
        self_target_count=self_target_count,
        unallocated_source_count=unallocated_count,
        source_breakdown=dict(breakdown),
        primary_source=primary_source,
        committed_slot_sum=snapshot.conserved_slot_sum or sum(iv.slot_count for iv in snapshot.intervals),
        slot_layout_digest=_slot_layout_digest(snapshot),
        promised_exposure_preserved=True,
        transfers=tuple(transfers),
    )
    return WhitelistReadbackResult(
        layer_id=snapshot.layer_id,
        publication_id=publication_id,
        catalog_version=snapshot.catalog_version,
        config_hash=snapshot.config_hash,
        entries=tuple(entries),
        adjudication=adjudication,
    )


def reattribute_outcomes(
    outcomes: Sequence[object],
    decisions_by_reader: Mapping[str, ReaderAssignmentDecision],
) -> tuple[object, ...]:
    """Rewrite borrow-outcome attribution to the ACTUAL routed experiment/variant.

    Outcomes for whitelist readers are moved from their natural slot owner (the
    upstream logging attribution) to the experiment the reader was actually
    exposed to under the published targeting version.  Records without a read-back
    decision keep their original attribution.
    """
    from ebook_ab_breaker.dropout_burn_monitor.contracts import BorrowOutcomeRecord

    reattributed: list[BorrowOutcomeRecord] = []
    for record in outcomes:
        decision = decisions_by_reader.get(getattr(record, "reader_id", ""))
        if (
            decision is not None
            and decision.experiment_id is not None
            and decision.variant_id is not None
            and (
                record.experiment_id != decision.experiment_id
                or record.variant_id != decision.variant_id
                or bool(record.is_control) != bool(decision.is_control)
            )
        ):
            reattributed.append(
                replace(
                    record,
                    experiment_id=decision.experiment_id,
                    variant_id=decision.variant_id,
                    is_control=decision.is_control,
                )
            )
        else:
            reattributed.append(record)
    return tuple(reattributed)


# Descriptive function aliases.
adjudicate_cross_slot_traffic = adjudicate_whitelist
resolve_whitelist_readback = adjudicate_whitelist
adjudicate_cross_slot = adjudicate_whitelist
