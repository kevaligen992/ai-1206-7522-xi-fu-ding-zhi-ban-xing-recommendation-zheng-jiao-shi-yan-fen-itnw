"""Unit tests for the cut-off scale-up decision subsystem."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path

from tailor_fit_ab.scaleup_decision.contracts import (
    DECISION_GUARDRAIL_BLOCKED,
    DECISION_HOLD,
    DECISION_SCALE_UP,
    EVIDENCE_ALTERATION,
    EVIDENCE_CLOSED_CLEAN,
    EVIDENCE_PENDING,
    EVIDENCE_WITHDRAWN,
    REASON_ALTERATION_RATE_BREACH,
    REASON_EVIDENCE_MISSING,
    REASON_HIGH_PENDING_RATIO,
    REASON_MIN_CLOSED_VOLUME,
    ScaleupDecisionRequest,
    ScaleupGuardrailConfig,
    ScaleupValidationError,
)
from tailor_fit_ab.scaleup_decision.service import ScaleupDecisionService
from tailor_fit_ab.suit_exp_registry.contracts import TransitionCommand
from tailor_fit_ab.suit_exp_registry.service import SuitExpRegistry
from tailor_fit_ab.suit_wal_store import (
    AlterationStateConflictError,
    ExperimentNotActiveError,
    SuitWalStore,
    compute_scaleup_evidence_digest,
)


def _seed_store(db_path: Path) -> SuitWalStore:
    store = SuitWalStore(db_path)
    store.seed_experiments(
        [
            {
                "exp_id": "EXP_SAVILE_ARMHOLE_V2",
                "layer_id": "layer_shoulder_pad",
                "exclusivity_domain": "dom_upper_block_core",
                "pattern_block": "BLK_HIGH_ARMHOLE_SLIM",
                "priority_rank": 90,
                "guardrail_cap": 0.085,
            },
            {
                "exp_id": "EXP_DROP_WAIST_TAPER_V3",
                "layer_id": "layer_drop_taper",
                "exclusivity_domain": "dom_torso_drop_layer",
                "pattern_block": "BLK_DROP_SUPPRESSION",
                "priority_rank": 80,
                "guardrail_cap": 0.09,
            },
        ],
        config_hash="seed-hash-scaleup",
    )
    return store


class TestAlterationEvidenceIngestion(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.store = _seed_store(Path(self.tmp_dir.name) / "scaleup.sqlite3")
        self.service = ScaleupDecisionService(
            self.store,
            config=ScaleupGuardrailConfig(),
        )

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def test_retry_same_order_does_not_double_count_alteration(self) -> None:
        first = self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-1", "ALTERATION", detail="sleeve"
        )
        self.assertEqual(first.event_type, EVIDENCE_ALTERATION)
        self.assertEqual(first.retry_count, 0)
        self.assertEqual(first.ingest_action, "CREATED")

        retry = self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-1", "ALTERATION", detail="sleeve_retransmit"
        )
        self.assertEqual(retry.ingest_action, "RETRY_DEDUPED")
        self.assertEqual(retry.retry_count, 1)
        # Still a single evidence row for the order.
        events = self.service.list_alteration_events("EXP_SAVILE_ARMHOLE_V2")
        self.assertEqual(len(events), 1)
        alterations = [e for e in events if e.event_type == EVIDENCE_ALTERATION]
        self.assertEqual(len(alterations), 1)

    def test_pending_to_alteration_state_transition(self) -> None:
        self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-2", "PENDING", detail="in_tailor_queue"
        )
        moved = self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-2", "ALTERATION", detail="fit_failure"
        )
        self.assertEqual(moved.event_type, EVIDENCE_ALTERATION)
        self.assertEqual(moved.ingest_action, "STATE_TRANSITION")
        self.assertEqual(moved.retry_count, 1)
        events = self.service.list_alteration_events("EXP_SAVILE_ARMHOLE_V2")
        self.assertEqual(len(events), 1)

    def test_aliases_normalize_to_canonical_states(self) -> None:
        rec_a = self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-3", "REWORK"
        )
        rec_b = self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-4", "FIT_SUCCESS"
        )
        self.assertEqual(rec_a.event_type, EVIDENCE_ALTERATION)
        self.assertEqual(rec_b.event_type, EVIDENCE_CLOSED_CLEAN)
        with self.assertRaises(ScaleupValidationError):
            self.service.ingest_alteration_event(
                "EXP_SAVILE_ARMHOLE_V2", "ORD-5", "UNKNOWN_STATE"
            )

    def test_report_after_withdrawal_is_rejected(self) -> None:
        self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-6", "ALTERATION"
        )
        withdrawn = self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-6", "WITHDRAWAL", detail="corrected_record"
        )
        self.assertEqual(withdrawn.event_type, EVIDENCE_WITHDRAWN)
        with self.assertRaises(AlterationStateConflictError):
            self.service.ingest_alteration_event(
                "EXP_SAVILE_ARMHOLE_V2", "ORD-6", "ALTERATION", detail="late_reopen"
            )
        # Withdrawal retries stay idempotent and never reopen the evidence.
        again = self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-6", "WITHDRAWAL", detail="duplicate_withdraw"
        )
        self.assertEqual(again.ingest_action, "WITHDRAWAL_RETRY_DEDUPED")
        self.assertEqual(again.event_type, EVIDENCE_WITHDRAWN)

    def test_withdrawal_can_create_row_directly(self) -> None:
        rec = self.service.ingest_alteration_event(
            "EXP_SAVILE_ARMHOLE_V2", "ORD-7", "WITHDRAWAL"
        )
        self.assertEqual(rec.event_type, EVIDENCE_WITHDRAWN)
        self.assertEqual(rec.ingest_action, "CREATED_WITHDRAWN")


class TestScaleUpVerdict(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.store = _seed_store(Path(self.tmp_dir.name) / "verdict.sqlite3")
        self.service = ScaleupDecisionService(
            self.store,
            config=ScaleupGuardrailConfig(
                min_closed_orders=30,
                max_pending_ratio=0.15,
                max_closed_alteration_rate=0.085,
                scale_up_step=10,
            ),
        )
        self.exp_id = "EXP_SAVILE_ARMHOLE_V2"

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def _ingest_mix(
        self,
        clean: int,
        alterations: int,
        pending: int,
        prefix: str = "V",
    ) -> None:
        seq = 0
        for _ in range(clean):
            seq += 1
            self.service.ingest_alteration_event(
                self.exp_id, f"ORD-{prefix}-{seq:03d}", "CLOSED_CLEAN"
            )
        for _ in range(alterations):
            seq += 1
            self.service.ingest_alteration_event(
                self.exp_id, f"ORD-{prefix}-{seq:03d}", "ALTERATION"
            )
        for _ in range(pending):
            seq += 1
            self.service.ingest_alteration_event(
                self.exp_id, f"ORD-{prefix}-{seq:03d}", "PENDING"
            )

    def test_no_evidence_holds_with_missing_reason(self) -> None:
        decision = self.service.decide_scale_up(
            ScaleupDecisionRequest(
                exp_id=self.exp_id,
                cutoff_utc="2026-12-08T12:00:00Z",
                current_trial_quota=20,
            )
        )
        self.assertEqual(decision.decision_code, DECISION_HOLD)
        self.assertIn(REASON_EVIDENCE_MISSING, decision.reasons)
        self.assertFalse(decision.can_scale_up)
        self.assertEqual(decision.recommended_trial_quota, 20)

    def test_insufficient_closed_volume_and_pending_ratio_hold(self) -> None:
        self._ingest_mix(clean=4, alterations=0, pending=6)
        decision = self.service.decide_scale_up(
            ScaleupDecisionRequest(
                exp_id=self.exp_id,
                cutoff_utc="2026-12-08T12:00:00Z",
                current_trial_quota=25,
            )
        )
        self.assertEqual(decision.decision_code, DECISION_HOLD)
        self.assertIn(REASON_MIN_CLOSED_VOLUME, decision.reasons)
        self.assertIn(REASON_HIGH_PENDING_RATIO, decision.reasons)
        self.assertNotIn(REASON_ALTERATION_RATE_BREACH, decision.reasons)
        self.assertEqual(decision.closed_orders, 4)
        self.assertEqual(decision.pending_orders, 6)
        self.assertAlmostEqual(decision.pending_ratio, 0.6)

    def test_healthy_evidence_approves_scale_up_with_frozen_snapshot(self) -> None:
        self._ingest_mix(clean=31, alterations=2, pending=2)
        decision = self.service.decide_scale_up(
            ScaleupDecisionRequest(
                exp_id=self.exp_id,
                cutoff_utc="2026-12-08T12:00:00Z",
                current_trial_quota=40,
            )
        )
        self.assertEqual(decision.decision_code, DECISION_SCALE_UP)
        self.assertTrue(decision.can_scale_up)
        self.assertEqual(decision.recommended_trial_quota, 50)
        self.assertEqual(decision.closed_orders, 33)
        self.assertEqual(decision.alteration_orders, 2)
        self.assertEqual(decision.pending_orders, 2)
        self.assertAlmostEqual(decision.closed_alteration_rate, 2 / 33)
        # Frozen experiment version and order evidence must be readable back.
        self.assertEqual(decision.experiment_rev_no, 1)
        self.assertEqual(decision.experiment_status, "ACTIVE")
        self.assertEqual(decision.config_hash, "seed-hash-scaleup")
        self.assertEqual(decision.active_block, "BLK_HIGH_ARMHOLE_SLIM")
        self.assertEqual(len(decision.evidence_orders), 35)
        self.assertTrue(decision.evidence_digest)
        statuses = {ref.evidence_status for ref in decision.evidence_orders}
        self.assertEqual(
            statuses, {EVIDENCE_PENDING, EVIDENCE_CLOSED_CLEAN, EVIDENCE_ALTERATION}
        )

    def test_alteration_rate_breach_blocks_even_with_enough_volume(self) -> None:
        self._ingest_mix(clean=28, alterations=4, pending=0)
        decision = self.service.decide_scale_up(
            ScaleupDecisionRequest(
                exp_id=self.exp_id,
                cutoff_utc="2026-12-08T12:00:00Z",
                current_trial_quota=40,
            )
        )
        self.assertEqual(decision.decision_code, DECISION_GUARDRAIL_BLOCKED)
        self.assertIn(REASON_ALTERATION_RATE_BREACH, decision.reasons)
        self.assertEqual(decision.recommended_trial_quota, 40)
        self.assertFalse(decision.can_scale_up)

    def test_unknown_experiment_rejected(self) -> None:
        with self.assertRaises(ScaleupValidationError):
            self.service.decide_scale_up(
                ScaleupDecisionRequest(
                    exp_id="EXP_MISSING",
                    cutoff_utc="2026-12-08T12:00:00Z",
                    current_trial_quota=10,
                )
            )

    def test_evidence_digest_is_order_invariant(self) -> None:
        refs_a = [
            {"order_id": "ORD-1", "evidence_status": EVIDENCE_ALTERATION, "event_id": 1},
            {"order_id": "ORD-2", "evidence_status": EVIDENCE_PENDING, "event_id": 2},
        ]
        refs_b = list(reversed(refs_a))
        self.assertEqual(
            self.service.digest_evidence_refs(refs_a),
            self.service.digest_evidence_refs(refs_b),
        )
        self.assertEqual(
            compute_scaleup_evidence_digest(
                [("ORD-1", EVIDENCE_ALTERATION, "1"), ("ORD-2", EVIDENCE_PENDING, "2")]
            ),
            compute_scaleup_evidence_digest(
                [("ORD-2", EVIDENCE_PENDING, "2"), ("ORD-1", EVIDENCE_ALTERATION, "1")]
            ),
        )


class TestLateWithdrawalInvalidation(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.store = _seed_store(Path(self.tmp_dir.name) / "withdraw.sqlite3")
        self.service = ScaleupDecisionService(self.store)
        self.exp_id = "EXP_SAVILE_ARMHOLE_V2"
        for seq in range(1, 34):
            state = "ALTERATION" if seq in (5, 12) else "CLOSED_CLEAN"
            self.service.ingest_alteration_event(
                self.exp_id, f"ORD-W-{seq:03d}", state
            )
        self.decision = self.service.decide_scale_up(
            ScaleupDecisionRequest(
                exp_id=self.exp_id,
                cutoff_utc="2026-12-08T12:00:00Z",
                current_trial_quota=30,
            )
        )
        self.assertTrue(self.decision.can_scale_up)

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def test_late_withdrawal_retracts_citing_decisions(self) -> None:
        receipt = self.service.ingest_alteration_event(
            self.exp_id, "ORD-W-012", "WITHDRAWAL", detail="record_corrected"
        )
        self.assertIn(self.decision.decision_id, receipt.invalidated_decision_ids)

        readback = self.service.read_decision(self.decision.decision_id)
        self.assertFalse(readback.reusable)
        self.assertFalse(readback.can_scale_up)
        self.assertEqual(readback.invalidation_trigger, "LATE_WITHDRAWAL")
        self.assertEqual(readback.invalidation_detail, "record_corrected")
        drift = [w for w in readback.readback_warnings if w.startswith("EVIDENCE_STATE_DRIFT")]
        self.assertTrue(drift)
        self.assertIn("ORD-W-012", drift[0])
        self.assertEqual(len(readback.invalidation_logs), 1)
        self.assertEqual(
            readback.invalidation_logs[0]["trigger"], "LATE_WITHDRAWAL"
        )
        # The frozen snapshot still shows the original order evidence.
        snapshot_order = next(
            ref for ref in readback.evidence_orders if ref.order_id == "ORD-W-012"
        )
        self.assertEqual(snapshot_order.evidence_status, EVIDENCE_ALTERATION)
        # The live evidence row, however, is now withdrawn.
        live = self.store.get_alteration_event(self.exp_id, "ORD-W-012")
        self.assertEqual(live["event_type"], EVIDENCE_WITHDRAWN)

    def test_withdrawal_for_unrelated_order_keeps_decision_reusable(self) -> None:
        self.service.ingest_alteration_event(
            self.exp_id, "ORD-W-999", "WITHDRAWAL", detail="never_part_of_snapshot"
        )
        readback = self.service.read_decision(self.decision.decision_id)
        self.assertTrue(readback.reusable)
        self.assertEqual(readback.invalidation_trigger, "")

    def test_decision_on_other_experiment_unaffected(self) -> None:
        other_id = "EXP_DROP_WAIST_TAPER_V3"
        for seq in range(1, 33):
            self.service.ingest_alteration_event(
                other_id, f"ORD-O-{seq:03d}", "CLOSED_CLEAN"
            )
        other_decision = self.service.decide_scale_up(
            ScaleupDecisionRequest(
                exp_id=other_id,
                cutoff_utc="2026-12-08T12:00:00Z",
                current_trial_quota=15,
            )
        )
        self.service.ingest_alteration_event(
            self.exp_id, "ORD-W-005", "WITHDRAWAL"
        )
        self.assertTrue(
            self.service.read_decision(other_decision.decision_id).reusable
        )
        self.assertFalse(
            self.service.read_decision(self.decision.decision_id).reusable
        )


class TestRollbackConcurrency(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.store = _seed_store(Path(self.tmp_dir.name) / "rollback.sqlite3")
        self.registry = SuitExpRegistry(store=self.store)
        self.service = ScaleupDecisionService(self.store)
        self.exp_id = "EXP_SAVILE_ARMHOLE_V2"
        for seq in range(1, 33):
            self.service.ingest_alteration_event(
                self.exp_id, f"ORD-R-{seq:03d}", "CLOSED_CLEAN"
            )

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def test_rolled_back_version_cannot_obtain_decision(self) -> None:
        self.registry.transition(
            TransitionCommand(
                exp_id=self.exp_id,
                action="ROLLBACK",
                expected_rev=1,
                reason="pattern_pulled",
            )
        )
        with self.assertRaises(ExperimentNotActiveError):
            self.service.decide_scale_up(
                ScaleupDecisionRequest(
                    exp_id=self.exp_id,
                    cutoff_utc="2026-12-08T12:00:00Z",
                    current_trial_quota=40,
                )
            )

    def test_rollback_and_trip_batch_invalidate_existing_decisions_in_same_txn(self) -> None:
        decision = self.service.decide_scale_up(
            ScaleupDecisionRequest(
                exp_id=self.exp_id,
                cutoff_utc="2026-12-08T12:00:00Z",
                current_trial_quota=40,
            )
        )
        trip_receipt = self.registry.transition(
            TransitionCommand(
                exp_id=self.exp_id,
                action="TRIP",
                expected_rev=1,
                reason="breaker_trip",
            )
        )
        self.assertEqual(
            trip_receipt.invalidated_scaleup_decisions, (decision.decision_id,)
        )
        readback = self.service.read_decision(decision.decision_id)
        self.assertFalse(readback.reusable)
        self.assertEqual(readback.invalidation_trigger, "EXPERIMENT_BREAKER_TRIP")
        warnings = [w for w in readback.readback_warnings if "NOT_ACTIVE" in w]
        self.assertTrue(warnings)

        # After rollback a fresh decision is impossible even with new evidence.
        rollback_receipt = self.registry.transition(
            TransitionCommand(
                exp_id=self.exp_id,
                action="ROLLBACK",
                expected_rev=2,
                reason="full_pull",
            )
        )
        self.assertEqual(rollback_receipt.invalidated_scaleup_decisions, ())
        with self.assertRaises(ExperimentNotActiveError):
            self.service.decide_scale_up(
                ScaleupDecisionRequest(
                    exp_id=self.exp_id,
                    cutoff_utc="2026-12-09T12:00:00Z",
                    current_trial_quota=40,
                )
            )

    def test_concurrent_rollback_and_evaluation_never_leaves_usable_decision(self) -> None:
        barrier = threading.Barrier(2)
        errors: list[Exception] = []

        def evaluate() -> None:
            barrier.wait()
            try:
                self.service.decide_scale_up(
                    ScaleupDecisionRequest(
                        exp_id=self.exp_id,
                        cutoff_utc="2026-12-08T12:00:00Z",
                        current_trial_quota=40,
                    )
                )
            except ExperimentNotActiveError as exc:
                errors.append(exc)

        def rollback() -> None:
            barrier.wait()
            self.registry.transition(
                TransitionCommand(
                    exp_id=self.exp_id,
                    action="ROLLBACK",
                    expected_rev=1,
                    reason="concurrent_pull",
                )
            )

        t_eval = threading.Thread(target=evaluate)
        t_roll = threading.Thread(target=rollback)
        t_eval.start()
        t_roll.start()
        t_eval.join(timeout=10)
        t_roll.join(timeout=10)

        # Invariant under every serialization order: no reusable decision survives
        # for the rolled-back experiment version.
        remaining = self.store.list_scaleup_decisions(self.exp_id)
        reusable = [d for d in remaining if d["reusable"]]
        self.assertEqual(reusable, [])
        # If evaluation lost the race it must have surfaced the active-status error.
        if remaining:
            self.assertEqual(len(errors), 0)
            self.assertFalse(remaining[0]["reusable"])
        else:
            self.assertEqual(len(errors), 1)

    def test_readback_flags_version_drift_after_guardrail_update(self) -> None:
        decision = self.service.decide_scale_up(
            ScaleupDecisionRequest(
                exp_id=self.exp_id,
                cutoff_utc="2026-12-08T12:00:00Z",
                current_trial_quota=40,
            )
        )
        self.registry.transition(
            TransitionCommand(
                exp_id=self.exp_id,
                action="UPDATE_GUARDRAIL",
                expected_rev=1,
                guardrail_cap=0.06,
                reason="tighten",
            )
        )
        readback = self.service.read_decision(decision.decision_id)
        # Guardrail update does not retract the decision, but readback exposes drift.
        self.assertTrue(readback.reusable)
        joined = "|".join(readback.readback_warnings)
        self.assertIn("EXPERIMENT_REV_DRIFT", joined)
        self.assertIn("EXPERIMENT_CONFIG_HASH_DRIFT", joined)
        # Frozen snapshot keeps the original revision for audit clarity.
        self.assertEqual(readback.experiment_rev_no, 1)


class TestGuardrailConfigValidation(unittest.TestCase):
    def test_invalid_config_rejected(self) -> None:
        with self.assertRaises(ScaleupValidationError):
            ScaleupGuardrailConfig(min_closed_orders=0).validate()
        with self.assertRaises(ScaleupValidationError):
            ScaleupGuardrailConfig(max_pending_ratio=1.5).validate()
        with self.assertRaises(ScaleupValidationError):
            ScaleupGuardrailConfig(max_closed_alteration_rate=-0.1).validate()
        with self.assertRaises(ScaleupValidationError):
            ScaleupGuardrailConfig(scale_up_step=0).validate()

    def test_decision_round_trips_through_json_dict(self) -> None:
        tmp_dir = tempfile.TemporaryDirectory()
        try:
            store = _seed_store(Path(tmp_dir.name) / "json.sqlite3")
            service = ScaleupDecisionService(store)
            service.ingest_alteration_event(
                "EXP_SAVILE_ARMHOLE_V2", "ORD-J-001", "CLOSED_CLEAN"
            )
            decision = service.decide_scale_up(
                ScaleupDecisionRequest(
                    exp_id="EXP_SAVILE_ARMHOLE_V2",
                    cutoff_utc="2026-12-08T12:00:00Z",
                    current_trial_quota=10,
                )
            )
            encoded = json.dumps(decision.to_dict(), ensure_ascii=False)
            decoded = json.loads(encoded)
            self.assertEqual(decoded["decision_id"], decision.decision_id)
            self.assertEqual(decoded["experiment_rev_no"], 1)
            self.assertEqual(decoded["config_hash"], "seed-hash-scaleup")
            self.assertEqual(decoded["active_block"], "BLK_HIGH_ARMHOLE_SLIM")
            self.assertEqual(decoded["evidence_orders"][0]["order_id"], "ORD-J-001")
        finally:
            tmp_dir.cleanup()


if __name__ == "__main__":
    unittest.main()
