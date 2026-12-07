"""Data contracts and error codes for the versioned experiment catalog."""

from __future__ import annotations

from dataclasses import dataclass

ERR_STALE_CATALOG_VERSION = "ERR_STALE_CATALOG_VERSION"
ERR_CATALOG_LAYER_MISSING = "ERR_CATALOG_LAYER_MISSING"
ERR_INVALIDATION_DAG_CYCLE = "ERR_INVALIDATION_DAG_CYCLE"
ERR_PUBLICATION_NOT_FOUND = "ERR_PUBLICATION_NOT_FOUND"


class CatalogError(ValueError):
    """Domain error raised on optimistic version conflict or corrupt catalog state."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class CatalogVersionRecord:
    """Immutable metadata row representing one committed catalog snapshot."""

    layer_id: str
    catalog_version: int
    config_hash: str
    reason: str
    tripped_experiments: tuple[str, ...]
    committed_at_utc: str


@dataclass(frozen=True)
class CatalogInvalidationEvent:
    """Propagated invalidation signal emitted on catalog or breaker state transitions."""

    layer_id: str
    previous_version: int
    previous_config_hash: str
    new_version: int
    new_config_hash: str
    affected_modules: tuple[str, ...]
    reason: str
    emitted_at_utc: str


@dataclass(frozen=True)
class ExperimentRegistryRecord:
    """Platform registration status and valid recommendation groups for one experiment."""

    layer_id: str
    experiment_id: str
    status: str
    recommendation_groups: tuple[str, ...]
    description: str
    updated_at_utc: str


@dataclass(frozen=True)
class TargetingPublicationRecord:
    """Idempotent targeting publication ledger row.

    A retried publication with the same ``publication_id`` and request hash returns
    this record instead of allocating another catalog version.
    """

    publication_id: str
    layer_id: str
    catalog_version: int
    config_hash: str
    request_hash: str
    request_payload_json: str
    directive_ids: tuple[str, ...]
    status: str
    created_at_utc: str
