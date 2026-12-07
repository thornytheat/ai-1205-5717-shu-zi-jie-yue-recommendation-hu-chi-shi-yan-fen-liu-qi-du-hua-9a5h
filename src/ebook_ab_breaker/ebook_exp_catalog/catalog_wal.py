"""SQLite WAL catalog persistence, snapshot serialization, and DAG cycle checks."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Mapping, Sequence

from ebook_ab_breaker.core.ebook_wal import (
    TransactionWalGuard,
    open_wal_connection,
    utc_now_iso,
)
from ebook_ab_breaker.shelf_mutex_slots.contracts import (
    RuleConflictRecord,
    SlotAllocationSnapshot,
    SlotInterval,
    TargetingRule,
    VariantSlotRange,
)

from .contracts import (
    ERR_INVALIDATION_DAG_CYCLE,
    ERR_STALE_CATALOG_VERSION,
    CatalogError,
    CatalogVersionRecord,
    ExperimentRegistryRecord,
    TargetingPublicationRecord,
)


def validate_invalidation_dag(edges: Mapping[str, Sequence[str]]) -> tuple[str, ...]:
    """Verify cache-invalidation dependency graph is acyclic and return topological order."""
    visiting: set[str] = set()
    visited: set[str] = set()
    order: list[str] = []

    def dfs(node: str) -> None:
        if node in visiting:
            raise CatalogError(ERR_INVALIDATION_DAG_CYCLE, f"Cycle detected involving module '{node}'")
        if node in visited:
            return
        visiting.add(node)
        for nxt in sorted(edges.get(node, ())):
            dfs(nxt)
        visiting.remove(node)
        visited.add(node)
        order.append(node)

    for root in sorted(edges.keys()):
        if root not in visited:
            dfs(root)
    order.reverse()
    return tuple(order)


def serialize_snapshot(snapshot: SlotAllocationSnapshot) -> str:
    """Serialize a SlotAllocationSnapshot into canonical JSON text."""
    payload = {
        "layer_id": snapshot.layer_id,
        "total_slots": snapshot.total_slots,
        "catalog_version": snapshot.catalog_version,
        "config_hash": snapshot.config_hash,
        "hash_salt": snapshot.hash_salt,
        "conserved_slot_sum": snapshot.conserved_slot_sum,
        "unallocated_ranges": [list(pair) for pair in snapshot.unallocated_ranges],
        "intervals": [
            {
                "experiment_id": iv.experiment_id,
                "layer_id": iv.layer_id,
                "slot_start": iv.slot_start,
                "slot_end": iv.slot_end,
                "control_variant_id": iv.control_variant_id,
                "is_tripped_to_control": iv.is_tripped_to_control,
                "variant_ranges": [
                    {
                        "variant_id": vr.variant_id,
                        "slot_start": vr.slot_start,
                        "slot_end": vr.slot_end,
                        "is_control": vr.is_control,
                    }
                    for vr in iv.variant_ranges
                ],
            }
            for iv in snapshot.intervals
        ],
        "resolved_rules": [
            {
                "rule_id": r.rule_id,
                "layer_id": r.layer_id,
                "audience_segment": r.audience_segment,
                "experiment_id": r.experiment_id,
                "priority_score": r.priority_score,
                "rule_type": r.rule_type,
                "action": r.action,
                "target_variant_id": r.target_variant_id,
            }
            for r in snapshot.resolved_rules
        ],
        "rule_conflicts": [
            {
                "layer_id": c.layer_id,
                "audience_segment": c.audience_segment,
                "winning_rule_id": c.winning_rule_id,
                "winning_experiment_id": c.winning_experiment_id,
                "losing_rule_ids": list(c.losing_rule_ids),
                "reason": c.reason,
            }
            for c in snapshot.rule_conflicts
        ],
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True)


def deserialize_snapshot(raw_json: str) -> SlotAllocationSnapshot:
    """Reconstruct an immutable SlotAllocationSnapshot from JSON text."""
    data = json.loads(raw_json)
    intervals = tuple(
        SlotInterval(
            experiment_id=iv["experiment_id"],
            layer_id=iv["layer_id"],
            slot_start=int(iv["slot_start"]),
            slot_end=int(iv["slot_end"]),
            control_variant_id=iv["control_variant_id"],
            is_tripped_to_control=bool(iv["is_tripped_to_control"]),
            variant_ranges=tuple(
                VariantSlotRange(
                    variant_id=vr["variant_id"],
                    slot_start=int(vr["slot_start"]),
                    slot_end=int(vr["slot_end"]),
                    is_control=bool(vr["is_control"]),
                )
                for vr in iv["variant_ranges"]
            ),
        )
        for iv in data["intervals"]
    )
    resolved_rules = tuple(
        TargetingRule(
            rule_id=r["rule_id"],
            layer_id=r["layer_id"],
            audience_segment=r["audience_segment"],
            experiment_id=r["experiment_id"],
            priority_score=int(r["priority_score"]),
            rule_type=r["rule_type"],
            action=r["action"],
            target_variant_id=r.get("target_variant_id"),
        )
        for r in data.get("resolved_rules", [])
    )
    rule_conflicts = tuple(
        RuleConflictRecord(
            layer_id=c["layer_id"],
            audience_segment=c["audience_segment"],
            winning_rule_id=c["winning_rule_id"],
            winning_experiment_id=c["winning_experiment_id"],
            losing_rule_ids=tuple(c["losing_rule_ids"]),
            reason=c["reason"],
        )
        for c in data.get("rule_conflicts", [])
    )
    unallocated = tuple((int(p[0]), int(p[1])) for p in data.get("unallocated_ranges", []))
    return SlotAllocationSnapshot(
        layer_id=data["layer_id"],
        total_slots=int(data["total_slots"]),
        catalog_version=int(data["catalog_version"]),
        config_hash=data["config_hash"],
        hash_salt=data["hash_salt"],
        intervals=intervals,
        unallocated_ranges=unallocated,
        resolved_rules=resolved_rules,
        rule_conflicts=rule_conflicts,
        conserved_slot_sum=int(data["conserved_slot_sum"]),
    )


class CatalogWalStore:
    """SQLite WAL backing store for versioned booklist experiment snapshots."""

    def __init__(self, db_path: str | Path) -> None:
        self._conn, self.resolved_db_path = open_wal_connection(db_path)
        self._init_schema()

    def _init_schema(self) -> None:
        with TransactionWalGuard(self._conn):
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS catalog_snapshots (
                    layer_id TEXT NOT NULL,
                    catalog_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    tripped_json TEXT NOT NULL,
                    snapshot_json TEXT NOT NULL,
                    committed_at_utc TEXT NOT NULL,
                    PRIMARY KEY (layer_id, catalog_version)
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS catalog_head (
                    layer_id TEXT PRIMARY KEY,
                    active_version INTEGER NOT NULL,
                    active_config_hash TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS targeting_publications (
                    publication_id TEXT PRIMARY KEY,
                    layer_id TEXT NOT NULL,
                    catalog_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    request_hash TEXT NOT NULL,
                    request_payload_json TEXT NOT NULL,
                    directive_ids_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS experiment_registry (
                    layer_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    recommendation_groups_json TEXT NOT NULL,
                    description TEXT NOT NULL DEFAULT '',
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (layer_id, experiment_id)
                );
                """
            )

    def get_active_version(self, layer_id: str) -> int:
        row = self._conn.execute(
            "SELECT active_version FROM catalog_head WHERE layer_id = ?",
            (layer_id,),
        ).fetchone()
        return int(row["active_version"]) if row is not None else 0

    def commit_snapshot(
        self,
        snapshot: SlotAllocationSnapshot,
        reason: str,
        expected_prior_version: int | None = None,
    ) -> CatalogVersionRecord:
        """Persist a new snapshot atomically with optimistic version checking."""
        now_utc = utc_now_iso()
        tripped = tuple(sorted(iv.experiment_id for iv in snapshot.intervals if iv.is_tripped_to_control))
        snap_json = serialize_snapshot(snapshot)
        tripped_json = json.dumps(list(tripped))

        with TransactionWalGuard(self._conn):
            row = self._conn.execute(
                "SELECT active_version FROM catalog_head WHERE layer_id = ?",
                (snapshot.layer_id,),
            ).fetchone()
            current_version = int(row["active_version"]) if row is not None else 0

            if expected_prior_version is not None and expected_prior_version != current_version:
                raise CatalogError(
                    ERR_STALE_CATALOG_VERSION,
                    f"Expected version {expected_prior_version}, active version is {current_version}",
                )
            if snapshot.catalog_version <= current_version:
                raise CatalogError(
                    ERR_STALE_CATALOG_VERSION,
                    f"Incoming catalog_version {snapshot.catalog_version} <= current {current_version}",
                )

            self._conn.execute(
                """
                INSERT INTO catalog_snapshots (
                    layer_id, catalog_version, config_hash, reason, tripped_json, snapshot_json, committed_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snapshot.layer_id,
                    snapshot.catalog_version,
                    snapshot.config_hash,
                    reason,
                    tripped_json,
                    snap_json,
                    now_utc,
                ),
            )
            self._conn.execute(
                """
                INSERT INTO catalog_head (layer_id, active_version, active_config_hash, updated_at_utc)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(layer_id) DO UPDATE SET
                    active_version = excluded.active_version,
                    active_config_hash = excluded.active_config_hash,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (snapshot.layer_id, snapshot.catalog_version, snapshot.config_hash, now_utc),
            )

        return CatalogVersionRecord(
            layer_id=snapshot.layer_id,
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
            reason=reason,
            tripped_experiments=tripped,
            committed_at_utc=now_utc,
        )

    def fetch_active_snapshot(self, layer_id: str) -> SlotAllocationSnapshot | None:
        row = self._conn.execute(
            """
            SELECT s.snapshot_json
            FROM catalog_head h
            JOIN catalog_snapshots s
              ON h.layer_id = s.layer_id AND h.active_version = s.catalog_version
            WHERE h.layer_id = ?
            """,
            (layer_id,),
        ).fetchone()
        if row is None:
            return None
        return deserialize_snapshot(str(row["snapshot_json"]))

    def fetch_snapshot_version(self, layer_id: str, catalog_version: int) -> SlotAllocationSnapshot | None:
        """Fetch a specific committed snapshot version (used by idempotent replay)."""
        row = self._conn.execute(
            "SELECT snapshot_json FROM catalog_snapshots WHERE layer_id = ? AND catalog_version = ?",
            (layer_id, catalog_version),
        ).fetchone()
        if row is None:
            return None
        return deserialize_snapshot(str(row["snapshot_json"]))

    def get_targeting_publication(self, publication_id: str) -> TargetingPublicationRecord | None:
        row = self._conn.execute(
            "SELECT * FROM targeting_publications WHERE publication_id = ?",
            (publication_id,),
        ).fetchone()
        return self._row_to_publication(row) if row is not None else None

    def get_active_targeting_publication(self, layer_id: str) -> TargetingPublicationRecord | None:
        """Return the publication ledger row bound to the current catalog head version."""
        row = self._conn.execute(
            """
            SELECT p.*
            FROM targeting_publications p
            JOIN catalog_head h
              ON h.layer_id = p.layer_id AND h.active_version = p.catalog_version
            WHERE p.layer_id = ?
            ORDER BY p.catalog_version DESC
            LIMIT 1
            """,
            (layer_id,),
        ).fetchone()
        return self._row_to_publication(row) if row is not None else None

    def list_experiment_registry(self, layer_id: str) -> tuple[ExperimentRegistryRecord, ...]:
        rows = self._conn.execute(
            "SELECT * FROM experiment_registry WHERE layer_id = ? ORDER BY experiment_id ASC",
            (layer_id,),
        ).fetchall()
        return tuple(
            ExperimentRegistryRecord(
                layer_id=str(r["layer_id"]),
                experiment_id=str(r["experiment_id"]),
                status=str(r["status"]),
                recommendation_groups=tuple(json.loads(str(r["recommendation_groups_json"]))),
                description=str(r["description"]),
                updated_at_utc=str(r["updated_at_utc"]),
            )
            for r in rows
        )

    def upsert_experiment_registry(
        self,
        registry_rows: Sequence[tuple[str, str, str, Sequence[str], str]],
    ) -> None:
        """Upsert experiment registry status/group rows in one transaction."""
        now_utc = utc_now_iso()
        with TransactionWalGuard(self._conn):
            for layer_id, exp_id, status, groups, description in registry_rows:
                self._conn.execute(
                    """
                    INSERT INTO experiment_registry (
                        layer_id, experiment_id, status, recommendation_groups_json, description, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(layer_id, experiment_id) DO UPDATE SET
                        status = excluded.status,
                        recommendation_groups_json = excluded.recommendation_groups_json,
                        description = excluded.description,
                        updated_at_utc = excluded.updated_at_utc
                    """,
                    (
                        layer_id,
                        exp_id,
                        status,
                        json.dumps(list(groups), ensure_ascii=False),
                        description,
                        now_utc,
                    ),
                )

    @staticmethod
    def _row_to_publication(row: sqlite3.Row) -> TargetingPublicationRecord:
        return TargetingPublicationRecord(
            publication_id=str(row["publication_id"]),
            layer_id=str(row["layer_id"]),
            catalog_version=int(row["catalog_version"]),
            config_hash=str(row["config_hash"]),
            request_hash=str(row["request_hash"]),
            request_payload_json=str(row["request_payload_json"]),
            directive_ids=tuple(json.loads(str(row["directive_ids_json"]))),
            status=str(row["status"]),
            created_at_utc=str(row["created_at_utc"]),
        )

    def commit_targeting_publication(
        self,
        snapshot: SlotAllocationSnapshot,
        *,
        publication_id: str,
        request_hash: str,
        request_payload_json: str,
        directive_ids: Sequence[str],
        registry_rows: Sequence[tuple[str, str, str, Sequence[str], str]],
        reason: str,
        expected_prior_version: int | None = None,
    ) -> CatalogVersionRecord:
        """Atomically commit snapshot + head + idempotent publication + registry upserts.

        The whole targeting publication becomes visible in a single WAL transaction,
        so a validation failure before this call leaves the previous version untouched
        and a crash mid-commit cannot leave a ledger row without a snapshot.
        """
        now_utc = utc_now_iso()
        tripped = tuple(sorted(iv.experiment_id for iv in snapshot.intervals if iv.is_tripped_to_control))
        snap_json = serialize_snapshot(snapshot)

        with TransactionWalGuard(self._conn):
            row = self._conn.execute(
                "SELECT active_version FROM catalog_head WHERE layer_id = ?",
                (snapshot.layer_id,),
            ).fetchone()
            current_version = int(row["active_version"]) if row is not None else 0

            if expected_prior_version is not None and expected_prior_version != current_version:
                raise CatalogError(
                    ERR_STALE_CATALOG_VERSION,
                    f"Expected version {expected_prior_version}, active version is {current_version}",
                )
            if snapshot.catalog_version <= current_version:
                raise CatalogError(
                    ERR_STALE_CATALOG_VERSION,
                    f"Incoming catalog_version {snapshot.catalog_version} <= current {current_version}",
                )
            existing_pub = self._conn.execute(
                "SELECT publication_id FROM targeting_publications WHERE publication_id = ?",
                (publication_id,),
            ).fetchone()
            if existing_pub is not None:
                raise CatalogError(
                    ERR_STALE_CATALOG_VERSION,
                    f"Publication id {publication_id} already committed; retry must replay it",
                )

            self._conn.execute(
                """
                INSERT INTO catalog_snapshots (
                    layer_id, catalog_version, config_hash, reason, tripped_json, snapshot_json, committed_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snapshot.layer_id,
                    snapshot.catalog_version,
                    snapshot.config_hash,
                    reason,
                    json.dumps(list(tripped)),
                    snap_json,
                    now_utc,
                ),
            )
            self._conn.execute(
                """
                INSERT INTO catalog_head (layer_id, active_version, active_config_hash, updated_at_utc)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(layer_id) DO UPDATE SET
                    active_version = excluded.active_version,
                    active_config_hash = excluded.active_config_hash,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (snapshot.layer_id, snapshot.catalog_version, snapshot.config_hash, now_utc),
            )
            self._conn.execute(
                """
                INSERT INTO targeting_publications (
                    publication_id, layer_id, catalog_version, config_hash, request_hash,
                    request_payload_json, directive_ids_json, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'committed', ?)
                """,
                (
                    publication_id,
                    snapshot.layer_id,
                    snapshot.catalog_version,
                    snapshot.config_hash,
                    request_hash,
                    request_payload_json,
                    json.dumps(list(directive_ids), ensure_ascii=False),
                    now_utc,
                ),
            )
            for layer_id, exp_id, status, groups, description in registry_rows:
                self._conn.execute(
                    """
                    INSERT INTO experiment_registry (
                        layer_id, experiment_id, status, recommendation_groups_json, description, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(layer_id, experiment_id) DO UPDATE SET
                        status = excluded.status,
                        recommendation_groups_json = excluded.recommendation_groups_json,
                        description = excluded.description,
                        updated_at_utc = excluded.updated_at_utc
                    """,
                    (
                        layer_id,
                        exp_id,
                        status,
                        json.dumps(list(groups), ensure_ascii=False),
                        description,
                        now_utc,
                    ),
                )

        return CatalogVersionRecord(
            layer_id=snapshot.layer_id,
            catalog_version=snapshot.catalog_version,
            config_hash=snapshot.config_hash,
            reason=reason,
            tripped_experiments=tripped,
            committed_at_utc=now_utc,
        )

    def list_history(self, layer_id: str) -> tuple[CatalogVersionRecord, ...]:
        rows = self._conn.execute(
            """
            SELECT layer_id, catalog_version, config_hash, reason, tripped_json, committed_at_utc
            FROM catalog_snapshots
            WHERE layer_id = ?
            ORDER BY catalog_version ASC
            """,
            (layer_id,),
        ).fetchall()
        return tuple(
            CatalogVersionRecord(
                layer_id=str(r["layer_id"]),
                catalog_version=int(r["catalog_version"]),
                config_hash=str(r["config_hash"]),
                reason=str(r["reason"]),
                tripped_experiments=tuple(json.loads(str(r["tripped_json"]))),
                committed_at_utc=str(r["committed_at_utc"]),
            )
            for r in rows
        )

    def close(self) -> None:
        self._conn.close()
