"""Public service facade for versioned catalog commits and cache invalidation."""

from __future__ import annotations

from pathlib import Path
from typing import Sequence

from ebook_ab_breaker.core.ebook_wal import CacheInvalidationKey, utc_now_iso
from ebook_ab_breaker.shelf_mutex_slots.contracts import SlotAllocationSnapshot

from .catalog_wal import CatalogWalStore, validate_invalidation_dag
from .contracts import (
    ERR_CATALOG_LAYER_MISSING,
    CatalogError,
    CatalogInvalidationEvent,
    CatalogVersionRecord,
    ExperimentRegistryRecord,
    TargetingPublicationRecord,
)

DEFAULT_INVALIDATION_DAG: dict[str, tuple[str, ...]] = {
    "ebook_exp_catalog": ("shelf_mutex_slots", "dropoff_trip_switch"),
    "dropoff_trip_switch": ("shelf_mutex_slots", "reader_fnv_assigner", "dropout_burn_monitor"),
    "shelf_mutex_slots": ("reader_fnv_assigner",),
    "reader_fnv_assigner": ("dropout_burn_monitor",),
    "dropout_burn_monitor": (),
}


class EbookExpCatalogService:
    """Commits versioned slot snapshots and emits DAG-validated invalidation events."""

    def __init__(
        self,
        db_path: str | Path,
        invalidation_dag: dict[str, tuple[str, ...]] | None = None,
    ) -> None:
        self._store = CatalogWalStore(db_path)
        self._dag = invalidation_dag or DEFAULT_INVALIDATION_DAG
        self._topo_order = validate_invalidation_dag(self._dag)

    @property
    def resolved_db_path(self) -> Path:
        return self._store.resolved_db_path

    @property
    def invalidation_order(self) -> tuple[str, ...]:
        return self._topo_order

    def get_active_version(self, layer_id: str) -> int:
        return self._store.get_active_version(layer_id)

    def get_active_key(self, layer_id: str) -> CacheInvalidationKey:
        snap = self._store.fetch_active_snapshot(layer_id)
        if snap is None:
            raise CatalogError(ERR_CATALOG_LAYER_MISSING, f"Layer '{layer_id}' has no committed snapshot")
        return CacheInvalidationKey(catalog_version=snap.catalog_version, config_hash=snap.config_hash)

    def get_active_snapshot(self, layer_id: str) -> SlotAllocationSnapshot:
        snap = self._store.fetch_active_snapshot(layer_id)
        if snap is None:
            raise CatalogError(ERR_CATALOG_LAYER_MISSING, f"Layer '{layer_id}' has no committed snapshot")
        return snap

    def publish_snapshot(
        self,
        snapshot: SlotAllocationSnapshot,
        reason: str = "slot_allocation_commit",
        expected_prior_version: int | None = None,
    ) -> tuple[CatalogVersionRecord, CatalogInvalidationEvent]:
        """Persist snapshot to WAL and emit cache invalidation event for downstream modules."""
        prior_snap = self._store.fetch_active_snapshot(snapshot.layer_id)
        prev_version = prior_snap.catalog_version if prior_snap is not None else 0
        prev_hash = prior_snap.config_hash if prior_snap is not None else "0" * 64

        record = self._store.commit_snapshot(
            snapshot=snapshot,
            reason=reason,
            expected_prior_version=expected_prior_version,
        )
        affected = tuple(m for m in self._topo_order if m != "ebook_exp_catalog")
        event = CatalogInvalidationEvent(
            layer_id=snapshot.layer_id,
            previous_version=prev_version,
            previous_config_hash=prev_hash,
            new_version=snapshot.catalog_version,
            new_config_hash=snapshot.config_hash,
            affected_modules=affected,
            reason=reason,
            emitted_at_utc=utc_now_iso(),
        )
        return record, event

    def list_versions(self, layer_id: str) -> tuple[CatalogVersionRecord, ...]:
        return self._store.list_history(layer_id)

    def fetch_snapshot_version(self, layer_id: str, catalog_version: int) -> SlotAllocationSnapshot | None:
        """Fetch an exact committed snapshot version (idempotent replay support)."""
        return self._store.fetch_snapshot_version(layer_id, catalog_version)

    def get_targeting_publication(self, publication_id: str) -> TargetingPublicationRecord | None:
        """Return an idempotent targeting publication ledger row by publication id."""
        return self._store.get_targeting_publication(publication_id)

    def get_active_targeting_publication(self, layer_id: str) -> TargetingPublicationRecord | None:
        """Return the publication bound to the layer's current catalog head version."""
        return self._store.get_active_targeting_publication(layer_id)

    def list_experiment_registry(self, layer_id: str) -> tuple[ExperimentRegistryRecord, ...]:
        """List persisted experiment online/offline status and recommendation groups."""
        return self._store.list_experiment_registry(layer_id)

    def upsert_experiment_registry(
        self,
        registry_rows: Sequence[tuple[str, str, str, tuple[str, ...] | list[str], str]],
    ) -> None:
        """Persist experiment registry status/group upserts atomically."""
        self._store.upsert_experiment_registry(registry_rows)

    def commit_targeting_publication(
        self,
        snapshot: SlotAllocationSnapshot,
        *,
        publication_id: str,
        request_hash: str,
        request_payload_json: str,
        directive_ids: tuple[str, ...] | list[str],
        registry_rows: Sequence[tuple[str, str, str, tuple[str, ...] | list[str], str]],
        reason: str = "targeting_publication",
        expected_prior_version: int | None = None,
    ) -> tuple[CatalogVersionRecord, CatalogInvalidationEvent]:
        """Atomically commit a targeting publication and build its invalidation event."""
        prior_snap = self._store.fetch_active_snapshot(snapshot.layer_id)
        prev_version = prior_snap.catalog_version if prior_snap is not None else 0
        prev_hash = prior_snap.config_hash if prior_snap is not None else "0" * 64

        record = self._store.commit_targeting_publication(
            snapshot=snapshot,
            publication_id=publication_id,
            request_hash=request_hash,
            request_payload_json=request_payload_json,
            directive_ids=directive_ids,
            registry_rows=registry_rows,
            reason=reason,
            expected_prior_version=expected_prior_version,
        )
        affected = tuple(m for m in self._topo_order if m != "ebook_exp_catalog")
        event = CatalogInvalidationEvent(
            layer_id=snapshot.layer_id,
            previous_version=prev_version,
            previous_config_hash=prev_hash,
            new_version=snapshot.catalog_version,
            new_config_hash=snapshot.config_hash,
            affected_modules=affected,
            reason=reason,
            emitted_at_utc=utc_now_iso(),
        )
        return record, event

    def close(self) -> None:
        self._store.close()
