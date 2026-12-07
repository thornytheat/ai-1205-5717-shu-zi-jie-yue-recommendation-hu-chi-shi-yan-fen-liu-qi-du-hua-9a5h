"""JSON/dict parsing for targeting publication requests (stdlib only)."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ebook_ab_breaker.shelf_mutex_slots.contracts import (
    ExperimentDemand,
    TargetingRule,
    VariantWeight,
)

from .contracts import (
    REGISTRY_STATUS_ACTIVE,
    ExperimentRegistration,
    TargetingPublishRequest,
    WhitelistDirective,
)

DEFAULT_LAYER_ID = "shelf_home_rec_v1"
DEFAULT_HASH_SALT = "ebook_shelf_salt_v1"
DEFAULT_TOTAL_SLOTS = 10000


def parse_demands(raw_demands: Sequence[Mapping[str, Any]], default_layer: str) -> list[ExperimentDemand]:
    demands: list[ExperimentDemand] = []
    for item in raw_demands:
        variants = tuple(
            VariantWeight(
                variant_id=str(v["variant_id"]),
                weight=float(v["weight"]),
                is_control=bool(v.get("is_control", False)),
            )
            for v in item["variants"]
        )
        pinned = item.get("pinned_range")
        pinned_tuple = (int(pinned[0]), int(pinned[1])) if pinned is not None else None
        demands.append(
            ExperimentDemand(
                experiment_id=str(item["experiment_id"]),
                layer_id=str(item.get("layer_id", default_layer)),
                traffic_ratio=float(item["traffic_ratio"]),
                variants=variants,
                pinned_range=pinned_tuple,
                is_tripped_to_control=bool(item.get("is_tripped_to_control", False)),
                description=str(item.get("description", "")),
            )
        )
    return demands


def parse_rules(raw_rules: Sequence[Mapping[str, Any]], default_layer: str) -> list[TargetingRule]:
    return [
        TargetingRule(
            rule_id=str(r["rule_id"]),
            layer_id=str(r.get("layer_id", default_layer)),
            audience_segment=str(r["audience_segment"]),
            experiment_id=str(r["experiment_id"]),
            priority_score=int(r["priority_score"]),
            rule_type=str(r.get("rule_type", "standard_ab")),
            action=str(r.get("action", "route_experiment")),
            target_variant_id=r.get("target_variant_id"),
        )
        for r in raw_rules
    ]


def parse_directives(raw_directives: Sequence[Mapping[str, Any]], default_layer: str) -> list[WhitelistDirective]:
    directives: list[WhitelistDirective] = []
    for d in raw_directives:
        reader_ids = tuple(str(rid) for rid in d.get("reader_ids", ()))
        max_redirects = d.get("max_source_redirects")
        directives.append(
            WhitelistDirective(
                directive_id=str(d["directive_id"]),
                experiment_id=str(d["experiment_id"]),
                reader_ids=reader_ids,
                target_variant_id=d.get("target_variant_id"),
                rule_id=d.get("rule_id"),
                layer_id=str(d.get("layer_id", default_layer)),
                audience_segment=str(d.get("audience_segment", "curation_whitelist")),
                priority_score=int(d.get("priority_score", 200)),
                rule_type=str(d.get("rule_type", "curation_whitelist")),
                action=str(d.get("action", "force_variant")),
                traffic_source_policy=str(d.get("traffic_source_policy", "natural_owner")),
                max_source_redirects=int(max_redirects) if max_redirects is not None else None,
                enabled=bool(d.get("enabled", True)),
                description=str(d.get("description", "")),
            )
        )
    return directives


def parse_registry(raw_registry: Sequence[Mapping[str, Any]], default_layer: str) -> list[ExperimentRegistration]:
    entries: list[ExperimentRegistration] = []
    for e in raw_registry:
        groups = tuple(str(g) for g in e.get("recommendation_groups", e.get("variant_ids", ())))
        entries.append(
            ExperimentRegistration(
                experiment_id=str(e["experiment_id"]),
                status=str(e.get("status", REGISTRY_STATUS_ACTIVE)),
                recommendation_groups=groups,
                layer_id=str(e.get("layer_id", default_layer)),
                description=str(e.get("description", "")),
            )
        )
    return entries


def parse_publish_request(body: Mapping[str, Any], default_layer: str = DEFAULT_LAYER_ID) -> TargetingPublishRequest:
    """Parse an HTTP/CLI/JSON targeting publication body into a typed request."""
    layer_id = str(body.get("layer_id", default_layer))
    publication_id = body.get("publication_id") or body.get("idempotency_key") or body.get("publish_id")
    publication_id = str(publication_id) if publication_id else None

    directives = parse_directives(body.get("targeting_directives", body.get("whitelist_directives", ())), layer_id)

    # A convenience shorthand: a single whitelist block with reader_ids and target.
    if not directives and body.get("whitelist"):
        wl = body["whitelist"]
        if isinstance(wl, Mapping):
            directives = parse_directives((wl,), layer_id)

    return TargetingPublishRequest(
        layer_id=layer_id,
        publication_id=publication_id,
        total_slots=int(body.get("total_slots", DEFAULT_TOTAL_SLOTS)),
        hash_salt=str(body.get("hash_salt", DEFAULT_HASH_SALT)),
        reason=str(body.get("reason", "targeting_publication")),
        demands=tuple(parse_demands(body.get("experiments", ()), layer_id)),
        rules=tuple(parse_rules(body.get("targeting_rules", ()), layer_id)),
        directives=tuple(directives),
        registry=tuple(parse_registry(body.get("experiment_registry", body.get("registry", ())), layer_id)),
        expected_prior_version=(
            int(body["expected_prior_version"]) if body.get("expected_prior_version") is not None else None
        ),
    )


def request_to_json_ready(request: TargetingPublishRequest) -> dict[str, Any]:
    """Serialize a parsed request back to a JSON-safe dict for the ledger."""
    return {
        "layer_id": request.layer_id,
        "publication_id": request.publication_id,
        "total_slots": request.total_slots,
        "hash_salt": request.hash_salt,
        "reason": request.reason,
        "expected_prior_version": request.expected_prior_version,
        "experiments": [
            {
                "experiment_id": d.experiment_id,
                "layer_id": d.layer_id,
                "traffic_ratio": d.traffic_ratio,
                "pinned_range": list(d.pinned_range) if d.pinned_range is not None else None,
                "is_tripped_to_control": d.is_tripped_to_control,
                "description": d.description,
                "variants": [
                    {"variant_id": v.variant_id, "weight": v.weight, "is_control": v.is_control}
                    for v in d.variants
                ],
            }
            for d in request.demands
        ],
        "targeting_rules": [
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
            for r in request.rules
        ],
        "targeting_directives": [
            {
                "directive_id": d.directive_id,
                "rule_id": d.rule_id,
                "layer_id": d.layer_id,
                "audience_segment": d.audience_segment,
                "experiment_id": d.experiment_id,
                "target_variant_id": d.target_variant_id,
                "reader_ids": list(d.reader_ids),
                "priority_score": d.priority_score,
                "rule_type": d.rule_type,
                "action": d.action,
                "traffic_source_policy": d.traffic_source_policy,
                "max_source_redirects": d.max_source_redirects,
                "enabled": d.enabled,
                "description": d.description,
            }
            for d in request.directives
        ],
        "experiment_registry": [
            {
                "experiment_id": e.experiment_id,
                "layer_id": e.layer_id,
                "status": e.status,
                "recommendation_groups": list(e.recommendation_groups),
                "description": e.description,
            }
            for e in request.registry
        ],
    }
