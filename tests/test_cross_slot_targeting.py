"""Contract and behavior tests for cross-slot whitelist targeting.

Covers the six acceptance clauses:
1. Publish targeted slots then read back the whitelist readers' ACTUAL groups.
2. Cross-slot traffic-source adjudication preserves fixed-segment commitments.
3. Rules targeting offline experiments / invalid recommendation groups fail the
   whole publication and retain the previous active version.
4. Revoke/assignment concurrency: post-publish requests never use old targeting;
   assignment and dropout monitoring share one version attribution.
5. Retrying the same publication after restart is idempotent (no version bump).
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from ebook_ab_breaker.cli import main as cli_main
from ebook_ab_breaker.dropout_burn_monitor.contracts import BorrowOutcomeRecord
from ebook_ab_breaker.reader_fnv_assigner.fnv_bucketer import compute_salted_slot
from ebook_ab_breaker.server import create_server
from ebook_ab_breaker.whitelist_targeting import (
    ERR_INVALID_RECOMMENDATION_GROUP,
    ERR_PUBLICATION_ID_CONFLICT,
    ERR_RULE_TARGET_EXPERIMENT_OFFLINE,
    ERR_RULE_TARGET_EXPERIMENT_UNKNOWN,
    TargetingPublicationError,
    WhitelistTargetingService,
    adjudicate_whitelist,
)
from ebook_ab_breaker.whitelist_targeting.contracts import WhitelistDirective
from ebook_ab_breaker.shelf_mutex_slots.contracts import ExperimentDemand, VariantWeight
from ebook_ab_breaker.shelf_mutex_slots.mutex_allocator import allocate_mutex_layer


LAYER = "shelf_wl_cross_slot"
SALT = "wl_cross_test_salt_v1"
TARGET_EXP = "exp_wl_curated_pick"
SOURCE_EXP = "exp_fixed_news_shelf"
TARGET_GROUP = "curated_top10"
TARGET_CTRL = "tgt_control"
SOURCE_CTRL = "src_control"
SOURCE_TREAT = "src_headline_v2"


def find_readers(cross_count: int = 3, self_count: int = 2) -> tuple[list[str], list[str]]:
    """Find reader ids whose FNV slots fall in the source [0,5000) / target [5000,10000)."""
    cross: list[str] = []
    inside: list[str] = []
    i = 0
    while (len(cross) < cross_count or len(inside) < self_count) and i < 20000:
        rid = f"wl_probe_{i:05d}"
        slot = compute_salted_slot(rid, LAYER, SALT, 10000)[1]
        if slot < 5000 and len(cross) < cross_count:
            cross.append(rid)
        elif slot >= 5000 and len(inside) < self_count:
            inside.append(rid)
        i += 1
    assert len(cross) == cross_count and len(inside) == self_count
    return cross, inside


CROSS_READERS, SELF_READERS = find_readers()
ALL_WL_READERS = CROSS_READERS + SELF_READERS


def base_payload(*, publication_id: str = "pub_test_1", readers: list[str] | None = None,
                 directive_overrides: dict | None = None, registry_extra: list[dict] | None = None,
                 experiments: list[dict] | None = None) -> dict:
    readers = ALL_WL_READERS if readers is None else readers
    directive = {
        "directive_id": "dir_book_lovers",
        "rule_id": "rule_wl_book_lovers",
        "audience_segment": "book_lovers",
        "experiment_id": TARGET_EXP,
        "target_variant_id": TARGET_GROUP,
        "priority_score": 200,
        "rule_type": "curation_whitelist",
        "reader_ids": readers,
        "traffic_source_policy": "natural_owner",
    }
    if directive_overrides:
        directive.update(directive_overrides)
    payload = {
        "publication_id": publication_id,
        "layer_id": LAYER,
        "total_slots": 10000,
        "hash_salt": SALT,
        "experiments": experiments if experiments is not None else [
            {
                "experiment_id": SOURCE_EXP,
                "traffic_ratio": 0.5,
                "pinned_range": [0, 5000],
                "variants": [
                    {"variant_id": SOURCE_CTRL, "weight": 0.5, "is_control": True},
                    {"variant_id": SOURCE_TREAT, "weight": 0.5},
                ],
            },
            {
                "experiment_id": TARGET_EXP,
                "traffic_ratio": 0.5,
                "pinned_range": [5000, 10000],
                "variants": [
                    {"variant_id": TARGET_CTRL, "weight": 0.5, "is_control": True},
                    {"variant_id": TARGET_GROUP, "weight": 0.5},
                ],
            },
        ],
        "targeting_directives": [directive],
        "experiment_registry": [
            {"experiment_id": SOURCE_EXP, "status": "active",
             "recommendation_groups": [SOURCE_CTRL, SOURCE_TREAT]},
            {"experiment_id": TARGET_EXP, "status": "active",
             "recommendation_groups": [TARGET_CTRL, TARGET_GROUP]},
        ],
    }
    if registry_extra:
        payload["experiment_registry"].extend(registry_extra)
    return payload


def outcome_for(reader_id: str, experiment_id: str, variant_id: str, is_control: bool,
                dropout: bool = False, ts: int = 1733530000) -> BorrowOutcomeRecord:
    from ebook_ab_breaker.dropout_burn_monitor.contracts import ReaderHistoryEvent

    return BorrowOutcomeRecord(
        reader_id=reader_id,
        experiment_id=experiment_id,
        variant_id=variant_id,
        is_control=is_control,
        exposure_ts=ts,
        borrowed=True,
        chapter1_dropout=dropout,
        history_events=(
            ReaderHistoryEvent(reader_id=reader_id, event_ts=ts - 86400, chapter_completion_rate=0.62),
            ReaderHistoryEvent(reader_id=reader_id, event_ts=ts - 43200, chapter_completion_rate=0.71),
        ),
    )


class TestCrossSlotWhitelistTargeting(unittest.TestCase):
    """Clause 1/2: publish, read-back actual groups, and adjudicate traffic sources."""

    def test_publish_readback_routes_cross_slot_readers_to_actual_target(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WhitelistTargetingService(state_dir=tmpdir)
            try:
                result = svc.publish_targeting(base_payload())
                self.assertFalse(result.idempotent_replay)
                self.assertEqual(result.catalog_version, 1)
                self.assertEqual(result.publication_id, "pub_test_1")

                snap = result.snapshot
                # Fixed slot segments are never rewritten by the targeting overlay.
                self.assertEqual(
                    [(iv.experiment_id, iv.slot_start, iv.slot_end) for iv in snap.intervals],
                    [(SOURCE_EXP, 0, 5000), (TARGET_EXP, 5000, 10000)],
                )
                self.assertEqual(snap.conserved_slot_sum, 10000)

                rb = result.readback
                self.assertEqual(rb.catalog_version, 1)
                self.assertEqual(rb.config_hash, snap.config_hash)
                by_reader = {e.reader_id: e for e in rb.entries}

                for rid in CROSS_READERS:
                    entry = by_reader[rid]
                    self.assertTrue(entry.cross_slot)
                    self.assertEqual(entry.source_experiment_id, SOURCE_EXP)
                    self.assertEqual(entry.source_slot_range, (0, 5000))
                    self.assertEqual(entry.actual_experiment_id, TARGET_EXP)
                    self.assertEqual(entry.actual_variant_id, TARGET_GROUP)
                    self.assertFalse(entry.is_control)
                    self.assertEqual(entry.routing_reason, "CROSS_SLOT_WHITELIST_REDIRECT")
                    self.assertEqual(entry.traffic_source, f"segment:{SOURCE_EXP}")
                    # The embedded decision carries the same version attribution.
                    self.assertIsNotNone(entry.decision)
                    self.assertEqual(entry.decision.experiment_id, TARGET_EXP)
                    self.assertEqual(entry.decision.catalog_version, 1)
                    self.assertEqual(entry.decision.config_hash, snap.config_hash)
                    self.assertEqual(entry.decision.source_experiment_id, SOURCE_EXP)
                    self.assertTrue(entry.decision.cross_slot)

                for rid in SELF_READERS:
                    entry = by_reader[rid]
                    self.assertFalse(entry.cross_slot)
                    self.assertEqual(entry.source_experiment_id, TARGET_EXP)
                    self.assertEqual(entry.actual_experiment_id, TARGET_EXP)
                    self.assertEqual(entry.actual_variant_id, TARGET_GROUP)
                    self.assertEqual(entry.routing_reason, "WHITELIST_DIRECT_TARGET")

                adj = rb.adjudication
                self.assertEqual(adj.total_whitelist_readers, len(ALL_WL_READERS))
                self.assertEqual(adj.cross_slot_redirect_count, len(CROSS_READERS))
                self.assertEqual(adj.self_target_count, len(SELF_READERS))
                self.assertEqual(adj.source_breakdown[f"segment:{SOURCE_EXP}"], len(CROSS_READERS))
                self.assertEqual(adj.source_breakdown[f"segment:{TARGET_EXP}"], len(SELF_READERS))
                self.assertEqual(adj.primary_source, f"segment:{SOURCE_EXP}")
                self.assertTrue(adj.promised_exposure_preserved)
                self.assertEqual(adj.committed_slot_sum, 10000)
                self.assertEqual(len(adj.transfers), len(ALL_WL_READERS))

                # Independent read-back call against the committed active publication.
                again = svc.readback_whitelist(layer_id=LAYER)
                self.assertEqual(
                    {e.reader_id: (e.actual_experiment_id, e.actual_variant_id) for e in again.entries},
                    {e.reader_id: (e.actual_experiment_id, e.actual_variant_id) for e in rb.entries},
                )
            finally:
                svc.close()

    def test_adjudication_order_invariant_and_overlap_winner(self) -> None:
        """Roster/directive input order and overlapping directives do not change winners."""
        demands = [
            ExperimentDemand(
                experiment_id=SOURCE_EXP, layer_id=LAYER, traffic_ratio=0.5,
                variants=(VariantWeight(SOURCE_CTRL, 1.0, is_control=True),),
                pinned_range=(0, 5000),
            ),
            ExperimentDemand(
                experiment_id=TARGET_EXP, layer_id=LAYER, traffic_ratio=0.5,
                variants=(
                    VariantWeight(TARGET_CTRL, 0.5, is_control=True),
                    VariantWeight(TARGET_GROUP, 0.5),
                ),
                pinned_range=(5000, 10000),
            ),
        ]
        snapshot = allocate_mutex_layer(
            layer_id=LAYER, demands=demands, rules=(), total_slots=10000,
            catalog_version=1, hash_salt=SALT,
        )
        rid = CROSS_READERS[0]
        low = WhitelistDirective(
            directive_id="dir_low", experiment_id=TARGET_EXP, reader_ids=(rid,),
            target_variant_id=TARGET_GROUP, priority_score=10, rule_type="standard_ab",
        )
        high = WhitelistDirective(
            directive_id="dir_high", experiment_id=TARGET_EXP, reader_ids=(rid,),
            target_variant_id=TARGET_CTRL, priority_score=90, rule_type="curation_whitelist",
        )
        r1 = adjudicate_whitelist(snapshot, [low, high], publication_id="p")
        r2 = adjudicate_whitelist(snapshot, [high, low], publication_id="p")
        e1 = next(e for e in r1.entries if e.reader_id == rid)
        e2 = next(e for e in r2.entries if e.reader_id == rid)
        self.assertEqual(e1.directive_id, "dir_high")
        self.assertEqual(e2.directive_id, "dir_high")
        self.assertEqual(e1.actual_variant_id, TARGET_CTRL)
        # Per-reader transfer mapping is identical regardless of roster ordering.
        r3 = adjudicate_whitelist(snapshot, [high], publication_id="p",
                                 reader_overrides=[rid, CROSS_READERS[1]])
        r4 = adjudicate_whitelist(snapshot, [high], publication_id="p",
                                 reader_overrides=[CROSS_READERS[1], rid])
        self.assertEqual(
            sorted((e.reader_id, e.actual_experiment_id, e.actual_variant_id) for e in r3.entries),
            sorted((e.reader_id, e.actual_experiment_id, e.actual_variant_id) for e in r4.entries),
        )


class TestPublicationValidationAtomicRetain(unittest.TestCase):
    """Clause 3: invalid targets reject the publish and keep the original version."""

    def _publish_good_v1(self, svc: WhitelistTargetingService) -> object:
        return svc.publish_targeting(base_payload(publication_id="pub_good_v1"))

    def test_offline_experiment_rule_fails_and_retains_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WhitelistTargetingService(state_dir=tmpdir)
            try:
                good = self._publish_good_v1(svc)
                bad = base_payload(publication_id="pub_bad_offline")
                bad["targeting_directives"][0]["experiment_id"] = "exp_dead_offline"
                bad["targeting_directives"][0]["target_variant_id"] = "ghost_group"
                bad["experiment_registry"].append(
                    {"experiment_id": "exp_dead_offline", "status": "offline",
                     "recommendation_groups": ["ghost_group"]}
                )
                with self.assertRaises(TargetingPublicationError) as ctx:
                    svc.publish_targeting(bad)
                self.assertEqual(ctx.exception.code, ERR_RULE_TARGET_EXPERIMENT_OFFLINE)
                self.assertTrue(ctx.exception.violations)

                # Catalog head and history remain at the good v1.
                self.assertEqual(svc._catalog.get_active_version(LAYER), 1)
                history = svc._catalog.list_versions(LAYER)
                self.assertEqual([h.catalog_version for h in history], [1])
                active = svc._catalog.get_active_snapshot(LAYER)
                self.assertEqual(active.config_hash, good.config_hash)

                # A subsequent valid publication advances exactly to v2.
                ok = svc.publish_targeting(base_payload(publication_id="pub_good_v2"))
                self.assertEqual(ok.catalog_version, 2)
                self.assertEqual(svc._catalog.get_active_version(LAYER), 2)
            finally:
                svc.close()

    def test_invalid_recommendation_group_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WhitelistTargetingService(state_dir=tmpdir)
            try:
                self._publish_good_v1(svc)
                bad = base_payload(publication_id="pub_bad_group")
                bad["targeting_directives"][0]["target_variant_id"] = "does_not_exist_group"
                with self.assertRaises(TargetingPublicationError) as ctx:
                    svc.publish_targeting(bad)
                self.assertEqual(ctx.exception.code, ERR_INVALID_RECOMMENDATION_GROUP)
                self.assertEqual(svc._catalog.get_active_version(LAYER), 1)
            finally:
                svc.close()

    def test_unknown_target_experiment_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WhitelistTargetingService(state_dir=tmpdir)
            try:
                self._publish_good_v1(svc)
                bad = base_payload(publication_id="pub_bad_unknown")
                bad["targeting_directives"][0]["experiment_id"] = "exp_never_allocated"
                bad["targeting_directives"][0]["target_variant_id"] = None
                # Do not register it either: unknown to registry and snapshot.
                with self.assertRaises(TargetingPublicationError) as ctx:
                    svc.publish_targeting(bad)
                self.assertEqual(ctx.exception.code, ERR_RULE_TARGET_EXPERIMENT_UNKNOWN)
                self.assertEqual(svc._catalog.get_active_version(LAYER), 1)
            finally:
                svc.close()

    def test_pre_registered_offline_registry_blocks_later_publish(self) -> None:
        """Registry status can be persisted independently; a later publish honors it."""
        from ebook_ab_breaker.whitelist_targeting import ExperimentRegistration

        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WhitelistTargetingService(state_dir=tmpdir)
            try:
                self._publish_good_v1(svc)
                svc.register_experiments([
                    ExperimentRegistration(
                        experiment_id="exp_pre_retired", status="offline",
                        recommendation_groups=("legacy_group",), layer_id=LAYER,
                    )
                ])
                bad = base_payload(publication_id="pub_pre_reg_bad")
                bad["targeting_directives"][0]["experiment_id"] = "exp_pre_retired"
                bad["targeting_directives"][0]["target_variant_id"] = "legacy_group"
                # Payload registry does not mention exp_pre_retired; persisted registry does.
                bad["experiment_registry"] = [
                    e for e in bad["experiment_registry"]
                    if e["experiment_id"] != "exp_pre_retired"
                ]
                with self.assertRaises(TargetingPublicationError) as ctx:
                    svc.publish_targeting(bad)
                self.assertEqual(ctx.exception.code, ERR_RULE_TARGET_EXPERIMENT_OFFLINE)
                self.assertEqual(svc._catalog.get_active_version(LAYER), 1)
                reg = {e.experiment_id: e for e in svc.list_registry(LAYER)}
                self.assertEqual(reg["exp_pre_retired"].status, "offline")
            finally:
                svc.close()

    def test_segment_rule_pointing_offline_also_rejected(self) -> None:
        """Plain targeting_rules (not only whitelist directives) are validated."""
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WhitelistTargetingService(state_dir=tmpdir)
            try:
                self._publish_good_v1(svc)
                bad = base_payload(publication_id="pub_bad_rule")
                bad["targeting_rules"] = [
                    {"rule_id": "rule_dead", "audience_segment": "some_segment",
                     "experiment_id": "exp_retired", "priority_score": 10,
                     "rule_type": "standard_ab", "action": "route_experiment"}
                ]
                bad["experiment_registry"].append(
                    {"experiment_id": "exp_retired", "status": "offline",
                     "recommendation_groups": ["c"]}
                )
                with self.assertRaises(TargetingPublicationError) as ctx:
                    svc.publish_targeting(bad)
                self.assertEqual(ctx.exception.code, ERR_RULE_TARGET_EXPERIMENT_OFFLINE)
                self.assertEqual(svc._catalog.get_active_version(LAYER), 1)
            finally:
                svc.close()


class TestIdempotentRestartRetry(unittest.TestCase):
    """Clause 5: retrying the same publication after restart does not bump version."""

    def test_same_publication_replayed_after_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            payload = base_payload(publication_id="pub_restart_once")
            svc_a = WhitelistTargetingService(state_dir=tmpdir)
            try:
                first = svc_a.publish_targeting(payload)
                self.assertEqual(first.catalog_version, 1)
                self.assertEqual(len(svc_a._audit.list_snapshots()), 1)
            finally:
                svc_a.close()

            # Simulate process restart: brand-new service over the same state dir.
            svc_b = WhitelistTargetingService(state_dir=tmpdir)
            try:
                retry = svc_b.publish_targeting(json.loads(json.dumps(payload)))
                self.assertTrue(retry.idempotent_replay)
                self.assertEqual(retry.catalog_version, 1)
                self.assertEqual(retry.config_hash, first.config_hash)
                self.assertIsNotNone(retry.publication_record)
                self.assertEqual(retry.publication_record.publication_id, "pub_restart_once")

                history = svc_b._catalog.list_versions(LAYER)
                self.assertEqual([h.catalog_version for h in history], [1])
                pub_rows = svc_b._catalog.get_targeting_publication("pub_restart_once")
                self.assertIsNotNone(pub_rows)
                # Audit chain must not receive a duplicate snapshot entry on replay.
                self.assertEqual(len(svc_b._audit.list_snapshots()), 1)
                self.assertTrue(svc_b._audit.verify_integrity().valid)

                # Read-back after restart resolves the same actual attribution.
                rb = svc_b.readback_whitelist(layer_id=LAYER)
                cross_entry = next(e for e in rb.entries if e.reader_id == CROSS_READERS[0])
                self.assertEqual(cross_entry.actual_experiment_id, TARGET_EXP)
                self.assertTrue(cross_entry.cross_slot)

                # Same publication id with a changed payload is a conflict, not a new version.
                changed = json.loads(json.dumps(payload))
                changed["targeting_directives"][0]["priority_score"] = 999
                with self.assertRaises(TargetingPublicationError) as ctx:
                    svc_b.publish_targeting(changed)
                self.assertEqual(ctx.exception.code, ERR_PUBLICATION_ID_CONFLICT)
                self.assertEqual(svc_b._catalog.get_active_version(LAYER), 1)
            finally:
                svc_b.close()


class TestRevokeConcurrencyAndSameVersionAttribution(unittest.TestCase):
    """Clause 4: revoke vs assignment concurrency and monitor/assign version parity."""

    def test_revoke_then_new_requests_use_new_version_without_old_targeting(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WhitelistTargetingService(state_dir=tmpdir)
            try:
                pub = svc.publish_targeting(base_payload(publication_id="pub_conc_1"))
                cross_rid = CROSS_READERS[0]
                v1_hash = pub.config_hash

                decisions: list = []
                errors: list[BaseException] = []
                stop = threading.Event()

                def hammer() -> None:
                    try:
                        while not stop.is_set():
                            d = svc.assign_active_reader(cross_rid, LAYER, "book_lovers")
                            decisions.append(d)
                    except BaseException as exc:  # pragma: no cover - failure reporting
                        errors.append(exc)

                threads = [threading.Thread(target=hammer, daemon=True) for _ in range(6)]
                for t in threads:
                    t.start()

                revoke = svc.revoke_targeting(LAYER, directive_id="dir_book_lovers",
                                              publication_id="revoke_conc_1")
                self.assertEqual(revoke.catalog_version, 2)
                self.assertNotEqual(revoke.config_hash, v1_hash)

                stop.set()
                for t in threads:
                    t.join(timeout=5)
                self.assertFalse(errors, f"concurrent assignment errors: {errors}")
                self.assertGreater(len(decisions), 0)

                # Every decision is bound to a real committed version/hash pair.
                version_hash = {h.catalog_version: h.config_hash for h in svc._catalog.list_versions(LAYER)}
                for d in decisions:
                    self.assertIn(d.catalog_version, version_hash)
                    self.assertEqual(d.config_hash, version_hash[d.catalog_version])
                    if d.catalog_version == 2:
                        # Post-revoke version must never carry the old whitelist overlay.
                        self.assertIsNone(d.directive_id)
                        self.assertFalse(d.cross_slot)
                        self.assertEqual(d.experiment_id, SOURCE_EXP)

                # Requests initiated strictly after revocation observe the new plan.
                post = svc.assign_active_reader(cross_rid, LAYER, "book_lovers")
                self.assertEqual(post.catalog_version, 2)
                self.assertEqual(post.config_hash, revoke.config_hash)
                self.assertEqual(post.experiment_id, SOURCE_EXP)
                self.assertIsNone(post.directive_id)
                self.assertFalse(post.cross_slot)
                self.assertEqual(post.routing_reason, "MUTEX_SLOT_MATCH")

                # Active read-back roster is empty after revoking the only directive.
                rb = svc.readback_whitelist(layer_id=LAYER)
                self.assertEqual(rb.catalog_version, 2)
                self.assertEqual(len(rb.entries), 0)
            finally:
                svc.close()

    def test_dropout_monitor_uses_actual_cross_slot_attribution_and_same_key(self) -> None:
        from ebook_ab_breaker.dropout_burn_monitor import DropoutBurnMonitorService

        with tempfile.TemporaryDirectory() as tmpdir:
            monitor = DropoutBurnMonitorService(min_sample_size=5)
            svc = WhitelistTargetingService(state_dir=tmpdir, monitor_service=monitor)
            try:
                pub = svc.publish_targeting(base_payload(publication_id="pub_attr_1"))

                # Upstream logging attributed the cross readers to their NATURAL source
                # segment (as if slot ownership were the exposure). The read-back says
                # they were actually exposed to the whitelist target group.
                outcomes = [
                    outcome_for(rid, SOURCE_EXP, SOURCE_TREAT, False, dropout=(i % 2 == 0))
                    for i, rid in enumerate(CROSS_READERS)
                ]
                result = svc.attribute_dropout(outcomes, layer_id=LAYER)

                key = result["version_key"]
                self.assertEqual(key["catalog_version"], pub.catalog_version)
                self.assertEqual(key["config_hash"], pub.config_hash)
                self.assertEqual(sorted(result["reattributed_reader_ids"]), sorted(CROSS_READERS))

                amap = result["attribution_map"]
                for rid in CROSS_READERS:
                    self.assertEqual(amap[rid]["actual_experiment_id"], TARGET_EXP)
                    self.assertEqual(amap[rid]["actual_variant_id"], TARGET_GROUP)
                    self.assertTrue(amap[rid]["cross_slot"])
                    self.assertEqual(amap[rid]["catalog_version"], 1)
                    self.assertEqual(amap[rid]["config_hash"], pub.config_hash)

                reports = result["dropout_reports"]
                self.assertIn(TARGET_EXP, reports)
                target_rep = reports[TARGET_EXP]
                # All three cross readers were moved into the target treatment bucket.
                self.assertEqual(target_rep["treatment_variant_id"], TARGET_GROUP)
                self.assertEqual(target_rep["treatment_metrics"]["exposure_count"], len(CROSS_READERS))
                for exp_id, rep in reports.items():
                    self.assertEqual(rep["catalog_version"], key["catalog_version"])
                    self.assertEqual(rep["config_hash"], key["config_hash"])
            finally:
                svc.close()


class TestPipelineWiringRestart(unittest.TestCase):
    """The feature is wired into EbookAbPipeline and survives pipeline restart."""

    def test_pipeline_publish_retry_after_restart_no_duplicate_version(self) -> None:
        from ebook_ab_breaker.pipeline import EbookAbPipeline

        with tempfile.TemporaryDirectory() as tmpdir:
            payload = base_payload(publication_id="pub_pipeline_restart")
            pipe_a = EbookAbPipeline(state_dir=tmpdir)
            try:
                r1 = pipe_a.publish_targeting(payload)
                self.assertEqual(r1["catalog_version"], 1)
                self.assertFalse(r1["idempotent_replay"])
                cross = next(e for e in r1["readback"]["readback"] if e["reader_id"] == CROSS_READERS[0])
                self.assertEqual(cross["actual_experiment_id"], TARGET_EXP)
            finally:
                pipe_a.close()

            pipe_b = EbookAbPipeline(state_dir=tmpdir)
            try:
                r2 = pipe_b.publish_targeting(json.loads(json.dumps(payload)))
                self.assertTrue(r2["idempotent_replay"])
                self.assertEqual(r2["catalog_version"], 1)
                self.assertEqual(
                    [h.catalog_version for h in pipe_b.catalog_service.list_versions(LAYER)], [1]
                )
                # Shared assigner/monitor via the pipeline expose the same active key.
                key = pipe_b.catalog_service.get_active_key(LAYER)
                self.assertEqual(key.catalog_version, 1)
                self.assertEqual(key.config_hash, r2["config_hash"])
            finally:
                pipe_b.close()


class TestTargetingHttpAndCli(unittest.TestCase):
    """HTTP API and CLI surface for the targeting flow."""

    def test_http_targeting_endpoints_full_flow_and_error_mapping(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            httpd, app = create_server(host="127.0.0.1", port=0, state_dir=tmpdir)
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                def get_json(path: str) -> tuple[int, dict]:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                def post_json(path: str, payload: dict) -> tuple[int, dict]:
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    try:
                        with urllib.request.urlopen(req, timeout=5) as resp:
                            return resp.status, json.loads(resp.read().decode("utf-8"))
                    except urllib.error.HTTPError as exc:
                        return exc.code, json.loads(exc.read().decode("utf-8"))

                st, routes = get_json("/routes")
                self.assertEqual(st, 200)
                paths = {r["path"] for r in routes["routes"]}
                for required in (
                    "/api/v1/ebook/targeting/publish",
                    "/api/v1/ebook/targeting/readback",
                    "/api/v1/ebook/targeting/revoke",
                    "/api/v1/ebook/targeting/attribute",
                ):
                    self.assertIn(required, paths)

                payload = base_payload(publication_id="pub_http_1")
                st, pub = post_json("/api/v1/ebook/targeting/publish", payload)
                self.assertEqual(st, 200, pub)
                self.assertEqual(pub["catalog_version"], 1)
                cross = next(e for e in pub["readback"]["readback"] if e["reader_id"] == CROSS_READERS[0])
                self.assertEqual(cross["actual_experiment_id"], TARGET_EXP)
                self.assertTrue(cross["cross_slot"])

                st, rb = post_json("/api/v1/ebook/targeting/readback", {"layer_id": LAYER})
                self.assertEqual(st, 200)
                self.assertEqual(len(rb["readback"]), len(ALL_WL_READERS))

                outcomes = [outcome_for(rid, SOURCE_EXP, SOURCE_TREAT, False) for rid in CROSS_READERS]
                st, attr = post_json("/api/v1/ebook/targeting/attribute",
                                     {"layer_id": LAYER, "borrow_outcomes": [
                                         {k: v for k, v in o.__dict__.items() if k != "history_events"} | {
                                             "history_events": [
                                                 {"reader_id": h.reader_id, "event_ts": h.event_ts,
                                                  "chapter_completion_rate": h.chapter_completion_rate}
                                                 for h in o.history_events
                                             ]
                                         } for o in outcomes]})
                self.assertEqual(st, 200, attr)
                self.assertEqual(attr["version_key"]["catalog_version"], 1)
                self.assertEqual(
                    attr["dropout_reports"][TARGET_EXP]["treatment_metrics"]["exposure_count"],
                    len(CROSS_READERS),
                )

                st, got_pub = get_json(
                    f"/api/v1/ebook/targeting/publication?publication_id=pub_http_1")
                self.assertEqual(st, 200)
                self.assertEqual(got_pub["publication"]["catalog_version"], 1)

                st, reg = get_json(f"/api/v1/ebook/targeting/registry?layer_id={LAYER}")
                self.assertEqual(st, 200)
                self.assertIn(TARGET_EXP, {e["experiment_id"] for e in reg["registry"]})

                st, rev = post_json("/api/v1/ebook/targeting/revoke",
                                     {"layer_id": LAYER, "directive_id": "dir_book_lovers",
                                      "publication_id": "revoke_http_1"})
                self.assertEqual(st, 200, rev)
                self.assertEqual(rev["catalog_version"], 2)

                # Invalid publish after revoke returns 422 and leaves head at v2.
                bad = base_payload(publication_id="pub_http_bad")
                bad["targeting_directives"][0]["target_variant_id"] = "bogus_group"
                st, err = post_json("/api/v1/ebook/targeting/publish", bad)
                self.assertEqual(st, 422)
                self.assertEqual(err["error_code"], ERR_INVALID_RECOMMENDATION_GROUP)
                self.assertTrue(err["violations"])

                st, health = get_json(f"/healthz?layer_id={LAYER}")
                self.assertEqual(st, 200)
                self.assertEqual(health["catalog_version"], 2)
            finally:
                httpd.shutdown()
                httpd.server_close()
                app.pipeline.close()
                thread.join(timeout=2)

    def test_slots_allocate_extended_targeting_branch(self) -> None:
        """The familiar /slots/allocate endpoint accepts publication fields with full semantics."""
        with tempfile.TemporaryDirectory() as tmpdir:
            httpd, app = create_server(host="127.0.0.1", port=0, state_dir=tmpdir)
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                def get_json(path: str) -> tuple[int, dict]:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                def post_json(path: str, payload: dict) -> tuple[int, dict]:
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    try:
                        with urllib.request.urlopen(req, timeout=5) as resp:
                            return resp.status, json.loads(resp.read().decode("utf-8"))
                    except urllib.error.HTTPError as exc:
                        return exc.code, json.loads(exc.read().decode("utf-8"))

                payload = base_payload(publication_id="pub_alloc_ext_1")
                st, body = post_json("/api/v1/ebook/slots/allocate", payload)
                self.assertEqual(st, 200, body)
                self.assertEqual(body["catalog_version"], 1)
                self.assertIn("readback", body)
                self.assertEqual(body["catalog_record"]["catalog_version"], 1)

                bad = base_payload(publication_id="pub_alloc_ext_bad")
                bad["targeting_directives"][0]["experiment_id"] = "exp_gone"
                bad["targeting_directives"][0]["target_variant_id"] = None
                bad["experiment_registry"].append(
                    {"experiment_id": "exp_gone", "status": "offline", "recommendation_groups": ["g"]}
                )
                st, err = post_json("/api/v1/ebook/slots/allocate", bad)
                self.assertEqual(st, 422)
                self.assertEqual(err["error_code"], ERR_RULE_TARGET_EXPERIMENT_OFFLINE)

                st, health = get_json(f"/healthz?layer_id={LAYER}")
                self.assertEqual(st, 200)
                self.assertEqual(health["catalog_version"], 1)

                # Plain allocation without new fields keeps the legacy response contract.
                st, plain = post_json(
                    "/api/v1/ebook/slots/allocate",
                    {
                        "layer_id": "plain_alloc_layer",
                        "experiments": [
                            {"experiment_id": "exp_plain", "traffic_ratio": 1.0,
                             "variants": [{"variant_id": "c", "weight": 1.0, "is_control": True}]}
                        ],
                    },
                )
                self.assertEqual(st, 200, plain)
                self.assertEqual(plain["snapshot"]["conserved_slot_sum"], 10000)
                self.assertEqual(plain["catalog_record"]["catalog_version"], 1)
            finally:
                httpd.shutdown()
                httpd.server_close()
                app.pipeline.close()
                thread.join(timeout=2)

    def test_alias_import_paths_and_alternate_routes(self) -> None:
        """Shim package/module names and alternative route spellings all resolve."""
        from ebook_ab_breaker.cross_slot_targeting.service import (
            CrossSlotTargetingService as ShimService,
        )
        from ebook_ab_breaker.whitelist import WhitelistTargetingService as ModuleAlias

        self.assertIs(ShimService, WhitelistTargetingService)
        self.assertIs(ModuleAlias, WhitelistTargetingService)

        with tempfile.TemporaryDirectory() as tmpdir:
            httpd, app = create_server(host="127.0.0.1", port=0, state_dir=tmpdir)
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/ebook/whitelist/publish",
                    data=json.dumps(base_payload(publication_id="pub_alias_1")).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    body = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(body["catalog_version"], 1)

                req2 = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/ebook/cross-slot/readback",
                    data=json.dumps({"layer_id": LAYER}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req2, timeout=5) as resp:
                    rb = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(len(rb["readback"]), len(ALL_WL_READERS))
            finally:
                httpd.shutdown()
                httpd.server_close()
                app.pipeline.close()
                thread.join(timeout=2)

    def test_cli_targeting_publish_and_readback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            input_path = Path(tmpdir) / "targeting.json"
            input_path.write_text(json.dumps(base_payload(publication_id="pub_cli_1")), encoding="utf-8")
            rc_pub = cli_main(["--state-dir", str(Path(tmpdir) / "state"),
                               "targeting-publish", "--input", str(input_path)])
            self.assertEqual(rc_pub, 0)

            rb_path = Path(tmpdir) / "readback.json"
            rb_path.write_text(json.dumps({"layer_id": LAYER}), encoding="utf-8")
            rc_rb = cli_main(["--state-dir", str(Path(tmpdir) / "state"),
                             "targeting-readback", "--input", str(rb_path)])
            self.assertEqual(rc_rb, 0)


if __name__ == "__main__":
    unittest.main()
