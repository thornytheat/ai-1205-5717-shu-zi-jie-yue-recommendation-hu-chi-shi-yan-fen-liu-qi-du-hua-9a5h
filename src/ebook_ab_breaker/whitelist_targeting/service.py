"""Public facade for cross-slot whitelist targeting publication and read-back.

Thread-safety model
-------------------
A single reentrant lock linearizes publication/revocation against active-view
loads and single-reader assignment.  Every committed publication is one atomic
SQLite WAL transaction covering the snapshot, catalog head, idempotency ledger
and registry upserts.  Validation/adjudication run before the transaction, so a
rejected publication never advances the catalog version or replaces the active
snapshot.  Retrying a publication with the same ``publication_id`` and request
fingerprint after a process restart replays the stored result without bumping the
version again.
"""

from __future__ import annotations

import json
import threading
import uuid
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, Mapping, Sequence

from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey, canonical_config_hash, resolve_writable_dir
from ebook_ab_breaker.dropout_burn_monitor import DropoutBurnMonitorService
from ebook_ab_breaker.ebook_ab_audit import EbookAbAuditService
from ebook_ab_breaker.ebook_exp_catalog import (
    CatalogError,
    EbookExpCatalogService,
    ERR_PUBLICATION_NOT_FOUND,
)
from ebook_ab_breaker.reader_fnv_assigner import ReaderFnvAssignerService, ReaderAssignmentRequest
from ebook_ab_breaker.shelf_mutex_slots.contracts import (
    SlotAllocationSnapshot,
    TargetingRule,
)
from ebook_ab_breaker.shelf_mutex_slots.mutex_allocator import allocate_mutex_layer

from .adjudicator import adjudicate_whitelist, reattribute_outcomes
from .contracts import (
    ERR_ACTIVE_TARGETING_MISSING,
    ERR_PUBLICATION_ID_CONFLICT,
    ERR_TARGETING_VERSION_ATTRIBUTION_MISMATCH,
    ExperimentRegistration,
    TargetingPublicationError,
    TargetingPublishRequest,
    WhitelistDirective,
    WhitelistReadbackResult,
)
from .parsing import parse_publish_request, request_to_json_ready
from .registry import ExperimentRegistryView, validate_targets


@dataclass(frozen=True)
class TargetingPublishResult:
    """Outcome of a targeting publication (new commit or idempotent replay)."""

    publication_id: str
    layer_id: str
    catalog_version: int
    config_hash: str
    idempotent_replay: bool
    snapshot: SlotAllocationSnapshot
    readback: WhitelistReadbackResult
    catalog_record: Any = None
    invalidation_event: Any = None
    publication_record: Any = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "publication_id": self.publication_id,
            "layer_id": self.layer_id,
            "catalog_version": self.catalog_version,
            "config_hash": self.config_hash,
            "idempotent_replay": self.idempotent_replay,
            "snapshot": asdict(self.snapshot),
            "readback": self.readback.to_dict(),
            "catalog_record": asdict(self.catalog_record) if self.catalog_record is not None else None,
            "invalidation_event": asdict(self.invalidation_event) if self.invalidation_event is not None else None,
            "publication_record": asdict(self.publication_record) if self.publication_record is not None else None,
        }


class WhitelistTargetingService:
    """Publishes cross-slot whitelist targeting and reads back actual attribution."""

    def __init__(
        self,
        state_dir: str | Path | None = None,
        *,
        catalog_service: EbookExpCatalogService | None = None,
        audit_service: EbookAbAuditService | None = None,
        assigner_service: ReaderFnvAssignerService | None = None,
        monitor_service: DropoutBurnMonitorService | None = None,
        slots_service: Any | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._owns_catalog = catalog_service is None
        self._slots = slots_service
        if catalog_service is not None:
            self._catalog = catalog_service
            self._audit = audit_service
            self._assigner = assigner_service or ReaderFnvAssignerService()
            self._monitor = monitor_service or DropoutBurnMonitorService()
        else:
            state_path = Path(state_dir) if state_dir is not None else resolve_writable_dir(None)
            state_path.mkdir(parents=True, exist_ok=True)
            self._catalog = EbookExpCatalogService(state_path / "ebook_catalog.db")
            self._audit = audit_service or EbookAbAuditService(state_path / "ebook_ab_audit.db")
            self._assigner = assigner_service or ReaderFnvAssignerService()
            self._monitor = monitor_service or DropoutBurnMonitorService()

    # ------------------------------------------------------------------ utils

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def close(self) -> None:
        if self._owns_catalog:
            self._catalog.close()
            if self._audit is not None:
                self._audit.close()

    def get_publication(self, publication_id: str):
        return self._catalog.get_targeting_publication(publication_id)

    def list_registry(self, layer_id: str):
        return self._catalog.list_experiment_registry(layer_id)

    def register_experiments(self, registrations: Sequence[ExperimentRegistration]) -> None:
        """Persist experiment online/offline status and valid recommendation groups."""
        with self._lock:
            rows = [
                (
                    entry.layer_id or "shelf_home_rec_v1",
                    entry.experiment_id,
                    entry.status,
                    tuple(entry.recommendation_groups),
                    entry.description,
                )
                for entry in registrations
            ]
            self._catalog.upsert_experiment_registry(rows)

    def _directives_from_payload(self, payload_json: str, layer_id: str) -> tuple[WhitelistDirective, ...]:
        payload = json.loads(payload_json)
        parsed = parse_publish_request(payload, default_layer=layer_id)
        return parsed.directives

    def _load_view_locked(
        self,
        layer_id: str,
        publication_id: str | None = None,
    ) -> tuple[Any, SlotAllocationSnapshot, tuple[WhitelistDirective, ...], str]:
        """Load the publication ledger row, its immutable snapshot and directives."""
        if publication_id is not None:
            pub = self._catalog.get_targeting_publication(publication_id)
            if pub is None:
                raise CatalogError(
                    ERR_PUBLICATION_NOT_FOUND,
                    f"Targeting publication '{publication_id}' not found",
                )
            snapshot = self._catalog.fetch_snapshot_version(pub.layer_id, pub.catalog_version)
            if snapshot is None:  # pragma: no cover - ledger/snapshot tx atomic
                raise CatalogError(
                    ERR_PUBLICATION_NOT_FOUND,
                    f"Snapshot v{pub.catalog_version} for publication '{publication_id}' missing",
                )
            directives = self._directives_from_payload(pub.request_payload_json, pub.layer_id)
            return pub, snapshot, directives, pub.publication_id

        pub = self._catalog.get_active_targeting_publication(layer_id)
        if pub is None:
            raise TargetingPublicationError(
                ERR_ACTIVE_TARGETING_MISSING,
                f"Layer '{layer_id}' has no committed targeting publication; publish one first",
            )
        snapshot = self._catalog.fetch_snapshot_version(pub.layer_id, pub.catalog_version)
        if snapshot is None:  # pragma: no cover - ledger/snapshot tx atomic
            raise TargetingPublicationError(
                ERR_ACTIVE_TARGETING_MISSING,
                f"Active targeting snapshot v{pub.catalog_version} for layer '{layer_id}' missing",
            )
        directives = self._directives_from_payload(pub.request_payload_json, layer_id)
        return pub, snapshot, directives, pub.publication_id

    # ------------------------------------------------------------- publishing

    def publish_targeting(
        self,
        request: TargetingPublishRequest | Mapping[str, Any] | dict[str, Any],
    ) -> TargetingPublishResult:
        """Validate, adjudicate and atomically publish a targeting plan.

        Repeated calls with the same ``publication_id`` + identical routing
        fingerprint replay the original commit (same catalog version) even after a
        process restart.  Invalid targets raise before any write and leave the
        previous active version in place.
        """
        parsed = request if isinstance(request, TargetingPublishRequest) else parse_publish_request(request)

        with self._lock:
            request_hash = canonical_config_hash(parsed.routing_fingerprint())
            publication_id = parsed.publication_id or (
                f"pub_{parsed.layer_id}_{uuid.uuid4().hex[:16]}"
            )

            # --- Idempotent replay (survives restart via SQLite ledger) --------
            existing = self._catalog.get_targeting_publication(publication_id)
            if existing is not None:
                if existing.request_hash != request_hash:
                    raise TargetingPublicationError(
                        ERR_PUBLICATION_ID_CONFLICT,
                        (
                            f"publication_id '{publication_id}' was already committed with a "
                            "different request payload; reuse a new publication_id for a new plan"
                        ),
                    )
                snapshot = self._catalog.fetch_snapshot_version(
                    existing.layer_id, existing.catalog_version
                )
                if snapshot is None:  # pragma: no cover - atomic commit
                    raise TargetingPublicationError(
                        ERR_ACTIVE_TARGETING_MISSING,
                        f"Committed publication '{publication_id}' snapshot is missing",
                    )
                readback = adjudicate_whitelist(
                    snapshot,
                    parsed.directives,
                    publication_id=existing.publication_id,
                )
                if existing.catalog_version == self._catalog.get_active_version(existing.layer_id):
                    self._assigner.sync_snapshot_key(snapshot)
                    if self._slots is not None:
                        self._slots.register_committed_snapshot(snapshot)
                return TargetingPublishResult(
                    publication_id=existing.publication_id,
                    layer_id=existing.layer_id,
                    catalog_version=existing.catalog_version,
                    config_hash=existing.config_hash,
                    idempotent_replay=True,
                    snapshot=snapshot,
                    readback=readback,
                    catalog_record=None,
                    invalidation_event=None,
                    publication_record=existing,
                )

            layer_id = parsed.layer_id
            prior_version = self._catalog.get_active_version(layer_id)
            next_version = prior_version + 1

            # Directive rules join the arbitrated rule set so segment-level routing
            # and conflict arbitration see the whitelist directive deterministically.
            directive_rules = tuple(
                TargetingRule(
                    rule_id=d.effective_rule_id(),
                    layer_id=d.layer_id or layer_id,
                    audience_segment=d.audience_segment,
                    experiment_id=d.experiment_id,
                    priority_score=int(d.priority_score),
                    rule_type=d.rule_type,
                    action=d.action,
                    target_variant_id=d.target_variant_id,
                )
                for d in parsed.directives
                if d.enabled
            )
            all_rules = tuple(parsed.rules) + directive_rules

            # Allocate a detached snapshot first: allocation/validation failures must
            # not touch the in-memory active pointer or the catalog head.
            snapshot = allocate_mutex_layer(
                layer_id=layer_id,
                demands=list(parsed.demands),
                rules=all_rules,
                total_slots=parsed.total_slots,
                catalog_version=next_version,
                hash_salt=parsed.hash_salt,
            )

            # Merge persisted registry with request-provided entries (request wins).
            registry_entries = list(self._catalog.list_experiment_registry(layer_id))
            merged: dict[str, ExperimentRegistration] = {
                r.experiment_id: ExperimentRegistration(
                    experiment_id=r.experiment_id,
                    status=r.status,
                    recommendation_groups=tuple(r.recommendation_groups),
                    layer_id=r.layer_id or layer_id,
                    description=r.description,
                )
                for r in registry_entries
            }
            for entry in parsed.registry:
                merged[entry.experiment_id] = entry
            registry_view = ExperimentRegistryView(tuple(merged.values()))

            violations = validate_targets(
                snapshot=snapshot,
                rules=tuple(parsed.rules),
                directives=parsed.directives,
                registry=registry_view,
            )
            if violations:
                first = violations[0]
                raise TargetingPublicationError(
                    first.code,
                    f"Target validation failed for publication '{publication_id}': {first.message}",
                    violations=violations,
                )

            # Deterministic cross-slot source adjudication + read-back (also enforces
            # optional borrow quotas before anything is persisted).
            readback = adjudicate_whitelist(
                snapshot,
                parsed.directives,
                publication_id=publication_id,
            )

            payload_json = json.dumps(
                request_to_json_ready(parsed),
                ensure_ascii=False,
                sort_keys=True,
            )
            registry_rows = [
                (
                    entry.layer_id or layer_id,
                    entry.experiment_id,
                    entry.status,
                    tuple(entry.recommendation_groups),
                    entry.description,
                )
                for entry in parsed.registry
            ]

            record, event = self._catalog.commit_targeting_publication(
                snapshot=snapshot,
                publication_id=publication_id,
                request_hash=request_hash,
                request_payload_json=payload_json,
                directive_ids=tuple(d.directive_id for d in parsed.directives),
                registry_rows=registry_rows,
                reason=parsed.reason,
                expected_prior_version=parsed.expected_prior_version if parsed.expected_prior_version is not None else prior_version,
            )

            # Commit succeeded: propagate the new version to audit and in-memory caches.
            if self._audit is not None:
                self._audit.record_snapshot(snapshot)
            key = CacheInvalidationKey(snapshot.catalog_version, snapshot.config_hash)
            self._assigner.sync_snapshot_key(snapshot)
            if self._slots is not None:
                self._slots.register_committed_snapshot(snapshot)
            for iv in snapshot.intervals:
                self._monitor.sync_version(iv.experiment_id, key)

            pub_record = self._catalog.get_targeting_publication(publication_id)
            return TargetingPublishResult(
                publication_id=publication_id,
                layer_id=layer_id,
                catalog_version=snapshot.catalog_version,
                config_hash=snapshot.config_hash,
                idempotent_replay=False,
                snapshot=snapshot,
                readback=readback,
                catalog_record=record,
                invalidation_event=event,
                publication_record=pub_record,
            )

    # --------------------------------------------------------------- read-back

    def readback_whitelist(
        self,
        *,
        layer_id: str | None = None,
        publication_id: str | None = None,
        reader_ids: Sequence[str] | None = None,
        reader_segments: Mapping[str, str] | None = None,
        directives: Sequence[WhitelistDirective] | None = None,
        snapshot: SlotAllocationSnapshot | None = None,
    ) -> WhitelistReadbackResult:
        """Read back the actual experiment/variant each whitelist reader enters.

        Uses the committed active publication (or an explicit publication id).
        ``reader_ids`` performs an ad-hoc roster read against the published plan.
        """
        with self._lock:
            if snapshot is not None:
                return adjudicate_whitelist(
                    snapshot,
                    tuple(directives or ()),
                    publication_id=publication_id,
                    reader_segments=reader_segments,
                    reader_overrides=tuple(reader_ids) if reader_ids is not None else None,
                )

            if layer_id is None:
                raise TargetingPublicationError(
                    ERR_ACTIVE_TARGETING_MISSING,
                    "readback_whitelist requires layer_id, publication_id or snapshot",
                )
            _pub, snap, plan_directives, pid = self._load_view_locked(layer_id, publication_id)
            effective_directives = tuple(directives) if directives is not None else plan_directives
            return adjudicate_whitelist(
                snap,
                effective_directives,
                publication_id=pid,
                reader_segments=reader_segments,
                reader_overrides=tuple(reader_ids) if reader_ids is not None else None,
            )

    def assign_active_reader(
        self,
        reader_id: str,
        layer_id: str = "shelf_home_rec_v1",
        audience_segment: str = "general",
    ):
        """Assign one reader against the CURRENTLY published targeting version.

        Requests that acquire the lock after a revoke/new publish observe the new
        plan; the returned decision always carries the exact version key used.
        """
        with self._lock:
            pub, snapshot, directives, pid = self._load_view_locked(layer_id)
            if any(reader_id in d.reader_ids for d in directives if d.enabled):
                result = adjudicate_whitelist(
                    snapshot,
                    directives,
                    publication_id=pid,
                    reader_overrides=[reader_id],
                )
                entry = next((e for e in result.entries if e.reader_id == reader_id), None)
                if entry is not None and entry.decision is not None:
                    return entry.decision
            request = ReaderAssignmentRequest(
                reader_id=reader_id,
                layer_id=layer_id,
                audience_segment=audience_segment,
            )
            return self._assigner.assign_reader(request, snapshot)

    # ----------------------------------------------------------------- revoke

    def revoke_targeting(
        self,
        layer_id: str,
        *,
        directive_id: str | None = None,
        publication_id: str | None = None,
        reason: str = "targeting_revoke",
    ) -> TargetingPublishResult:
        """Publish a new version with one directive (or all whitelist directives) removed.

        The slot layout is re-derived from the stored base plan with the directive
        omitted; fixed intervals stay deterministic and the new version is the
        only active one.  Passing an explicit ``publication_id`` makes the revoke
        retry idempotent across restarts.
        """
        with self._lock:
            pub, _snapshot, directives, source_pid = self._load_view_locked(layer_id)
            stored = json.loads(pub.request_payload_json)
            parsed = parse_publish_request(stored, default_layer=layer_id)
            remaining = tuple(
                d for d in parsed.directives if directive_id is None or d.directive_id != directive_id
            )
            revoke_pid = publication_id or (
                f"revoke:{layer_id}:{directive_id or 'all'}:v{pub.catalog_version + 1}"
            )
            revoke_request = replace(
                parsed,
                directives=remaining,
                publication_id=revoke_pid,
                reason=reason,
                expected_prior_version=pub.catalog_version,
            )
            return self.publish_targeting(revoke_request)

    # --------------------------------------------- same-version dropout attribution

    def attribute_dropout(
        self,
        borrow_outcomes: Sequence[Any],
        *,
        layer_id: str | None = None,
        publication_id: str | None = None,
        reader_ids: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Read back whitelist attribution, re-attribute outcomes and evaluate CUPED.

        Assignment/read-back and the dropout monitor are pinned to the SAME
        ``(catalog_version, config_hash)`` key; outcome records are moved to the
        reader's actual routed experiment/variant before monitoring so dropout
        metrics follow real exposure attribution.
        """
        from ebook_ab_breaker.pipeline import parse_borrow_outcomes

        with self._lock:
            if isinstance(borrow_outcomes, Sequence) and borrow_outcomes and isinstance(borrow_outcomes[0], Mapping):
                outcomes = parse_borrow_outcomes(list(borrow_outcomes))
            else:
                outcomes = tuple(borrow_outcomes)

            readback = self.readback_whitelist(
                layer_id=layer_id,
                publication_id=publication_id,
                reader_ids=reader_ids,
            )
            key = CacheInvalidationKey(readback.catalog_version, readback.config_hash)
            decisions_by_reader = {
                entry.reader_id: entry.decision
                for entry in readback.entries
                if entry.decision is not None
            }

            reattributed = reattribute_outcomes(outcomes, decisions_by_reader)
            moved_reader_ids = sorted(
                {
                    rec.reader_id
                    for original, rec in zip(outcomes, reattributed)
                    if original is not rec and getattr(original, "experiment_id", None) != rec.experiment_id
                }
            )

            experiments = sorted({rec.experiment_id for rec in reattributed if rec.experiment_id})
            reports: dict[str, Any] = {}
            for exp_id in experiments:
                exp_records = [r for r in reattributed if r.experiment_id == exp_id]
                report = self._monitor.evaluate_experiment(
                    experiment_id=exp_id,
                    records=exp_records,
                    key=key,
                    expected_key=key,
                )
                if report.catalog_version != key.catalog_version or report.config_hash != key.config_hash:
                    raise TargetingPublicationError(
                        ERR_TARGETING_VERSION_ATTRIBUTION_MISMATCH,
                        (
                            f"Dropout report for '{exp_id}' uses "
                            f"v{report.catalog_version}:{report.config_hash[:12]} != routing key "
                            f"v{key.catalog_version}:{key.config_hash[:12]}"
                        ),
                    )
                reports[exp_id] = asdict(report)

            attribution_map = {
                reader_id: {
                    "actual_experiment_id": d.experiment_id,
                    "actual_variant_id": d.variant_id,
                    "is_control": d.is_control,
                    "routing_reason": d.routing_reason,
                    "source_experiment_id": d.source_experiment_id,
                    "source_variant_id": d.source_variant_id,
                    "cross_slot": d.cross_slot,
                    "traffic_source": d.traffic_source,
                    "catalog_version": d.catalog_version,
                    "config_hash": d.config_hash,
                }
                for reader_id, d in sorted(decisions_by_reader.items())
            }

            return {
                "layer_id": readback.layer_id,
                "publication_id": readback.publication_id,
                "version_key": {"catalog_version": key.catalog_version, "config_hash": key.config_hash},
                "readback": readback.to_dict(),
                "attribution_map": attribution_map,
                "reattributed_reader_ids": moved_reader_ids,
                "dropout_reports": reports,
            }

    # ------------------------------------------------- descriptive method aliases

    def publish(self, request: TargetingPublishRequest | Mapping[str, Any] | dict[str, Any]):
        """Alias for :meth:`publish_targeting`."""
        return self.publish_targeting(request)

    def publish_whitelist(self, request: TargetingPublishRequest | Mapping[str, Any] | dict[str, Any]):
        """Alias for :meth:`publish_targeting`."""
        return self.publish_targeting(request)

    def publish_cross_slot(self, request: TargetingPublishRequest | Mapping[str, Any] | dict[str, Any]):
        """Alias for :meth:`publish_targeting`."""
        return self.publish_targeting(request)

    def read_back(self, **kwargs: Any) -> WhitelistReadbackResult:
        """Alias for :meth:`readback_whitelist`."""
        return self.readback_whitelist(**kwargs)

    def whitelist_readback(self, **kwargs: Any) -> WhitelistReadbackResult:
        """Alias for :meth:`readback_whitelist`."""
        return self.readback_whitelist(**kwargs)

    def revoke(self, layer_id: str, **kwargs: Any) -> TargetingPublishResult:
        """Alias for :meth:`revoke_targeting`."""
        return self.revoke_targeting(layer_id, **kwargs)

    def evaluate_attribution(self, borrow_outcomes: Sequence[Any], **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`attribute_dropout`."""
        return self.attribute_dropout(borrow_outcomes, **kwargs)


# Descriptive alias matching the cross-slot domain vocabulary.
CrossSlotTargetingService = WhitelistTargetingService
TargetingPublishService = WhitelistTargetingService
TargetingService = WhitelistTargetingService
WhitelistCrossSlotService = WhitelistTargetingService
CrossSlotWhitelistService = WhitelistTargetingService
