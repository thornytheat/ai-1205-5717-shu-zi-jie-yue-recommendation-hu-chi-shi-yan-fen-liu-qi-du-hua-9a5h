"""Experiment registry merge and targeting-rule target validation.

A publication fails atomically when any arbitrated rule or whitelist directive
points at an experiment that is offline/decommissioned, unknown to the layer
snapshot, or at a recommendation group (variant) that does not exist on the
target experiment.  Validation is pure and runs before any catalog write so the
previous active version is retained untouched.
"""

from __future__ import annotations

from typing import Iterable, Sequence

from ebook_ab_breaker.shelf_mutex_slots.contracts import (
    SlotAllocationSnapshot,
    TargetingRule,
)

from .contracts import (
    ERR_INVALID_RECOMMENDATION_GROUP,
    ERR_RULE_TARGET_EXPERIMENT_OFFLINE,
    ERR_RULE_TARGET_EXPERIMENT_UNKNOWN,
    REGISTRY_STATUS_OFFLINE,
    ExperimentRegistration,
    TargetValidationViolation,
    WhitelistDirective,
)


class ExperimentRegistryView:
    """Merged read-only view of persisted registry rows and request-provided entries."""

    def __init__(self, entries: Iterable[ExperimentRegistration]) -> None:
        self._entries: dict[tuple[str, str], ExperimentRegistration] = {}
        for entry in entries:
            layer = entry.layer_id or ""
            self._entries[(layer, entry.experiment_id)] = entry
            # Also index without layer so callers may omit layer on entries.
            self._entries.setdefault(("", entry.experiment_id), entry)

    def get(self, experiment_id: str, layer_id: str) -> ExperimentRegistration | None:
        return self._entries.get((layer_id, experiment_id)) or self._entries.get(("", experiment_id))

    def status_of(self, experiment_id: str, layer_id: str) -> str | None:
        entry = self.get(experiment_id, layer_id)
        return entry.status if entry is not None else None

    def groups_of(self, experiment_id: str, layer_id: str) -> tuple[str, ...]:
        entry = self.get(experiment_id, layer_id)
        return entry.recommendation_groups if entry is not None else ()

    def all_entries(self) -> tuple[ExperimentRegistration, ...]:
        seen: set[str] = set()
        out: list[ExperimentRegistration] = []
        for entry in self._entries.values():
            if entry.experiment_id in seen:
                continue
            seen.add(entry.experiment_id)
            out.append(entry)
        return tuple(sorted(out, key=lambda e: e.experiment_id))


def _interval_variant_ids(snapshot: SlotAllocationSnapshot, experiment_id: str) -> tuple[str, ...]:
    iv = next((item for item in snapshot.intervals if item.experiment_id == experiment_id), None)
    if iv is None:
        return ()
    return tuple(vr.variant_id for vr in iv.variant_ranges) or (iv.control_variant_id,)


def validate_targets(
    snapshot: SlotAllocationSnapshot,
    rules: Sequence[TargetingRule],
    directives: Sequence[WhitelistDirective],
    registry: ExperimentRegistryView,
) -> tuple[TargetValidationViolation, ...]:
    """Validate every rule/directive target; return deterministic-sorted violations."""
    violations: list[TargetValidationViolation] = []

    def check_target(
        *,
        ref: str,
        kind: str,
        experiment_id: str,
        variant_id: str | None,
        layer_id: str,
    ) -> None:
        status = registry.status_of(experiment_id, layer_id)
        if status == REGISTRY_STATUS_OFFLINE:
            violations.append(
                TargetValidationViolation(
                    rule_ref=ref,
                    rule_kind=kind,
                    experiment_id=experiment_id,
                    code=ERR_RULE_TARGET_EXPERIMENT_OFFLINE,
                    message=(
                        f"Target experiment '{experiment_id}' is offline/decommissioned "
                        f"(registry status={status}); publication rejected"
                    ),
                    target_variant_id=variant_id,
                )
            )
            # Offline targets are reported first-class; still check group below only
            # when the experiment exists in the snapshot to avoid duplicate noise.
        interval_variants = _interval_variant_ids(snapshot, experiment_id)
        if not interval_variants:
            violations.append(
                TargetValidationViolation(
                    rule_ref=ref,
                    rule_kind=kind,
                    experiment_id=experiment_id,
                    code=ERR_RULE_TARGET_EXPERIMENT_UNKNOWN,
                    message=(
                        f"Target experiment '{experiment_id}' has no committed slot segment "
                        f"in layer '{layer_id}'; rule cannot be routed"
                    ),
                    target_variant_id=variant_id,
                )
            )
            return

        valid_groups = set(interval_variants)
        registry_groups = registry.groups_of(experiment_id, layer_id)
        if registry_groups:
            valid_groups |= set(registry_groups)
        if variant_id is not None and variant_id not in valid_groups:
            violations.append(
                TargetValidationViolation(
                    rule_ref=ref,
                    rule_kind=kind,
                    experiment_id=experiment_id,
                    code=ERR_INVALID_RECOMMENDATION_GROUP,
                    message=(
                        f"Invalid recommendation group/variant '{variant_id}' for experiment "
                        f"'{experiment_id}'; valid groups={sorted(valid_groups)}"
                    ),
                    target_variant_id=variant_id,
                )
            )

    for rule in sorted(rules, key=lambda r: (r.rule_id, r.experiment_id)):
        check_target(
            ref=rule.rule_id,
            kind="targeting_rule",
            experiment_id=rule.experiment_id,
            variant_id=rule.target_variant_id if rule.action == "force_variant" else None,
            layer_id=rule.layer_id or snapshot.layer_id,
        )

    for directive in sorted(directives, key=lambda d: (d.directive_id, d.experiment_id)):
        if not directive.enabled:
            continue
        check_target(
            ref=directive.directive_id,
            kind="whitelist_directive",
            experiment_id=directive.experiment_id,
            variant_id=directive.target_variant_id,
            layer_id=directive.layer_id or snapshot.layer_id,
        )
        if not directive.reader_ids:
            # Empty rosters are structurally useless for a whitelist publication; the
            # parser/service rejects them via ERR_WHITELIST_READER_EMPTY before commit.
            pass

    # Deterministic ordering: error code severity then reference id.
    code_rank = {
        ERR_RULE_TARGET_EXPERIMENT_OFFLINE: 0,
        ERR_RULE_TARGET_EXPERIMENT_UNKNOWN: 1,
        ERR_INVALID_RECOMMENDATION_GROUP: 2,
    }
    violations.sort(key=lambda v: (code_rank.get(v.code, 9), v.rule_ref, v.target_variant_id or ""))
    return tuple(violations)
