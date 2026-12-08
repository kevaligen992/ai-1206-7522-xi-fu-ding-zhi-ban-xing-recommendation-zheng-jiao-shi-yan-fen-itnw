"""End-to-end orchestrator connecting bespoke routing, matrix arbitration, breaker, and ledger."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Sequence

from tailor_fit_ab.alter_fault_breaker.contracts import (
    BreakerEvaluationRequest,
    BreakerGuardrailConfig,
)
from tailor_fit_ab.alter_fault_breaker.service import AlterFaultBreaker
from tailor_fit_ab.bespoke_ab_ledger.service import BespokeAbLedger
from tailor_fit_ab.bespoke_req_router.service import (
    BespokeRequestRouter,
    build_flight_windows,
)
from tailor_fit_ab.block_ortho_matrix.contracts import LayerCandidate
from tailor_fit_ab.block_ortho_matrix.service import (
    BlockOrthoMatrix,
    build_candidates_from_dicts,
)
from tailor_fit_ab.fit_srm_watchdog.service import (
    FitSrmWatchdog,
    build_observations_from_dicts,
)
from tailor_fit_ab.suit_exp_registry.contracts import TransitionCommand
from tailor_fit_ab.suit_exp_registry.service import SuitExpRegistry
from tailor_fit_ab.suit_wal_store import SuitWalStore
from tailor_fit_ab.tailor_ab_probe.contracts import ProbeSuiteConfig
from tailor_fit_ab.tailor_ab_probe.service import TailorAbProbe
from tailor_fit_ab.tailor_uplift_eval.service import (
    TailorUpliftEvaluator,
    cohort_from_dict,
)
from tailor_fit_ab.scaleup_decision.contracts import (
    ScaleupDecisionRequest,
    ScaleupGuardrailConfig,
)
from tailor_fit_ab.scaleup_decision.service import ScaleupDecisionService


def _default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def load_json_resource(path: str | Path) -> Any:
    raw_bytes = Path(path).read_bytes()
    text = raw_bytes.decode("utf-8-sig")
    return json.loads(text)


class TailorFitOrchestrator:
    """Coordinates all eight tailor_fit_ab subsystems over a shared WAL store."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        config_dir: str | Path | None = None,
        sample_dir: str | Path | None = None,
        export_dir: str | Path | None = None,
    ) -> None:
        root = _default_project_root()
        self.config_dir = Path(config_dir or os.environ.get("TAILOR_FIT_CONFIG_DIR") or (root / "configs"))
        self.sample_dir = Path(sample_dir or os.environ.get("TAILOR_FIT_SAMPLE_DIR") or (root / "sample_data"))
        self.export_dir = Path(export_dir or os.environ.get("TAILOR_FIT_EXPORT_DIR") or "/tmp/tailor_fit_exports")
        resolved_db = db_path or os.environ.get("TAILOR_FIT_DB_PATH") or "/tmp/tailor_fit_ab.sqlite3"

        self.policy = load_json_resource(self.config_dir / "tailor_exp_policy.json")
        self.seed_layers_doc = load_json_resource(self.config_dir / "block_layers_seed.json")

        self.store = SuitWalStore(resolved_db)
        self.router = BespokeRequestRouter(modulo=int(self.policy["bucketing"]["modulo"]))
        self.matrix = BlockOrthoMatrix()
        self.srm_watchdog = FitSrmWatchdog(
            default_alpha=float(self.policy["srm_alpha"]),
            default_eps=float(self.policy["welford_eps"]),
        )
        b_cfg = self.policy["breaker_guardrails"]
        self.breaker_config = BreakerGuardrailConfig(
            max_alteration_rate=float(b_cfg["max_alteration_rate"]),
            max_helmholtz_energy=float(b_cfg["max_helmholtz_energy"]),
            max_z_norm=float(b_cfg["max_z_norm"]),
            temperature=float(b_cfg["temperature"]),
            baseline_block=str(self.policy["baseline_block"]),
            config_hash="seed",
        )
        self.breaker = AlterFaultBreaker(default_config=self.breaker_config)
        u_cfg = self.policy["uplift_guardrails"]
        self.uplift_eval = TailorUpliftEvaluator(
            max_allowed_alter_delta=float(u_cfg["max_allowed_alteration_delta"]),
            max_ece=float(u_cfg["max_ece"]),
            min_orders_per_cohort=int(u_cfg["min_orders_per_cohort"]),
        )
        s_cfg = self.policy["scaleup_guardrails"]
        self.scaleup_config = ScaleupGuardrailConfig(
            min_closed_orders=int(s_cfg["min_closed_orders"]),
            max_pending_ratio=float(s_cfg["max_pending_ratio"]),
            max_closed_alteration_rate=float(s_cfg["max_closed_alteration_rate"]),
            scale_up_step=int(s_cfg["scale_up_step"]),
        )
        self.ledger = BespokeAbLedger(store=self.store)
        self.registry = SuitExpRegistry(
            store=self.store,
            matrix_service=self.matrix,
            breaker_service=self.breaker,
            ledger_service=self.ledger,
            baseline_block=str(self.policy["baseline_block"]),
        )
        self.scaleup_service = ScaleupDecisionService(
            store=self.store,
            config=self.scaleup_config,
        )
        self.probe = TailorAbProbe()

        self.seed_hash = self.registry.seed_catalog(self.seed_layers_doc["layers"])
        self.breaker_config = BreakerGuardrailConfig(
            max_alteration_rate=self.breaker_config.max_alteration_rate,
            max_helmholtz_energy=self.breaker_config.max_helmholtz_energy,
            max_z_norm=self.breaker_config.max_z_norm,
            temperature=self.breaker_config.temperature,
            baseline_block=self.breaker_config.baseline_block,
            config_hash=self.seed_hash,
        )

    def active_config_hash(self) -> str:
        return self.registry.current_config_hash()

    def _current_breaker_config(self) -> BreakerGuardrailConfig:
        return BreakerGuardrailConfig(
            max_alteration_rate=self.breaker_config.max_alteration_rate,
            max_helmholtz_energy=self.breaker_config.max_helmholtz_energy,
            max_z_norm=self.breaker_config.max_z_norm,
            temperature=self.breaker_config.temperature,
            baseline_block=self.breaker_config.baseline_block,
            config_hash=self.active_config_hash(),
        )

    def assign_fitting_request(
        self,
        raw_req: dict[str, Any],
        custom_layers: Sequence[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        layers = list(custom_layers) if custom_layers is not None else list(self.seed_layers_doc["layers"])
        flights = build_flight_windows(layers)
        ticket = self.router.route_request(raw_req, flights)
        cfg_hash = self.active_config_hash()

        candidates: list[LayerCandidate] = []
        for item in ticket.assignments:
            if not item.allocated:
                continue
            candidates.append(
                LayerCandidate(
                    exp_id=item.exp_id,
                    layer_id=item.layer_id,
                    exclusivity_domain=item.exclusivity_domain,
                    pattern_block=item.pattern_block,
                    priority_rank=item.priority_rank,
                    layer_weight=item.layer_weight,
                    is_orthogonal=item.is_orthogonal,
                    config_hash=cfg_hash,
                    variant=item.variant,
                )
            )
        matrix_decision = self.matrix.arbitrate(candidates, config_hash=cfg_hash)

        primary_exp = matrix_decision.selected_candidates[0].exp_id if matrix_decision.selected_candidates else "EXP_BASELINE"
        primary_block = matrix_decision.selected_candidates[0].pattern_block if matrix_decision.selected_candidates else str(self.policy["baseline_block"])

        ledger_rec = self.ledger.record_event(
            event_type="ASSIGNMENT",
            order_id=ticket.order_id,
            exp_id=primary_exp,
            block_id=primary_block,
            config_hash=cfg_hash,
            payload={
                "fitter_id": ticket.fitter_id,
                "drop_cm": ticket.measurement.drop_cm,
                "selected_exps": [c.exp_id for c in matrix_decision.selected_candidates],
            },
        )
        return {
            "config_hash": cfg_hash,
            "ticket": ticket.to_dict(),
            "arbitration": matrix_decision.to_dict(),
            "primary_exp_id": primary_exp,
            "primary_block": primary_block,
            "ledger_seq": ledger_rec.seq_no,
            "ledger_entry_hash": ledger_rec.entry_hash,
        }

    def evaluate_alteration_guard(self, payload: dict[str, Any]) -> dict[str, Any]:
        cfg = self._current_breaker_config()
        req = BreakerEvaluationRequest(
            order_id=str(payload["order_id"]),
            exp_id=str(payload["exp_id"]),
            candidate_block=str(payload["candidate_block"]),
            alteration_rate=float(payload["alteration_rate"]),
            risk_logits=tuple(float(x) for x in payload["risk_logits"]),
            telemetry_z_norm=float(payload.get("telemetry_z_norm", 0.0)),
            sample_count=int(payload.get("sample_count", 1)),
        )
        cert = self.breaker.evaluate(req, config=cfg)
        ledger_rec = self.ledger.record_event(
            event_type="BREAKER_TRIP" if cert.tripped else "BREAKER_PASS",
            order_id=cert.order_id,
            exp_id=cert.exp_id,
            block_id=cert.effective_block,
            config_hash=cfg.config_hash,
            payload=cert.to_dict(),
        )
        return {
            "certificate": cert.to_dict(),
            "ledger_seq": ledger_rec.seq_no,
            "ledger_entry_hash": ledger_rec.entry_hash,
        }

    def run_pipeline_for_request(self, raw_req: dict[str, Any]) -> dict[str, Any]:
        assigned = self.assign_fitting_request(raw_req)
        logits = raw_req.get("risk_logits", [10.5, -1.5, -2.5])
        alt_rate = float(raw_req.get("alteration_rate", 0.045))
        z_norm = float(raw_req.get("telemetry_z_norm", 0.3))
        breaker_out = self.evaluate_alteration_guard(
            {
                "order_id": assigned["ticket"]["order_id"],
                "exp_id": assigned["primary_exp_id"],
                "candidate_block": assigned["primary_block"],
                "alteration_rate": alt_rate,
                "risk_logits": logits,
                "telemetry_z_norm": z_norm,
            }
        )
        return {
            "order_id": assigned["ticket"]["order_id"],
            "config_hash": assigned["config_hash"],
            "assignment": assigned,
            "breaker": breaker_out,
            "final_block": breaker_out["certificate"]["effective_block"],
        }

    def transition_experiment(self, payload: dict[str, Any]) -> dict[str, Any]:
        cmd = TransitionCommand(
            exp_id=str(payload["exp_id"]),
            action=str(payload["action"]),
            expected_rev=int(payload["expected_rev"]),
            actor=str(payload.get("actor", "tailor_ops")),
            reason=str(payload.get("reason", "api_transition")),
            target_block=payload.get("target_block"),
            guardrail_cap=float(payload["guardrail_cap"]) if payload.get("guardrail_cap") is not None else None,
        )
        receipt = self.registry.transition(cmd)
        self.ledger.record_event(
            event_type=f"REGISTRY_{receipt.action}",
            order_id=f"SYS-{receipt.exp_id}-REV{receipt.new_rev}",
            exp_id=receipt.exp_id,
            block_id=receipt.active_block,
            config_hash=receipt.new_config_hash,
            payload=receipt.to_dict(),
        )
        receipt_dict = receipt.to_dict()
        invalidated = list(receipt.invalidated_scaleup_decisions)
        receipt_dict["invalidated_scaleup_decisions"] = invalidated
        if invalidated:
            self.ledger.record_event(
                event_type="SCALEUP_BATCH_INVALIDATION",
                order_id=f"SYS-{receipt.exp_id}-REV{receipt.new_rev}",
                exp_id=receipt.exp_id,
                block_id=receipt.active_block,
                config_hash=receipt.new_config_hash,
                payload={
                    "trigger": cmd.action.upper(),
                    "reason": cmd.reason,
                    "decision_ids": invalidated,
                },
            )
        return receipt_dict

    def ingest_alteration_evidence(self, payload: dict[str, Any]) -> dict[str, Any]:
        record = self.scaleup_service.ingest_alteration_event_from_dict(payload)
        event_type = f"ALTERATION_EVIDENCE_{record.event_type}"
        self.ledger.record_event(
            event_type=event_type,
            order_id=record.order_id,
            exp_id=record.exp_id,
            block_id=self.active_block_of(record.exp_id),
            config_hash=self.active_config_hash(),
            payload=record.to_dict(),
        )
        out = record.to_dict()
        if record.invalidated_decision_ids:
            self.ledger.record_event(
                event_type="SCALEUP_LATE_WITHDRAWAL_INVALIDATION",
                order_id=record.order_id,
                exp_id=record.exp_id,
                block_id=self.active_block_of(record.exp_id),
                config_hash=self.active_config_hash(),
                payload={
                    "trigger": "LATE_WITHDRAWAL",
                    "order_id": record.order_id,
                    "decision_ids": list(record.invalidated_decision_ids),
                },
            )
        return out

    def active_block_of(self, exp_id: str) -> str:
        experiment = self.registry.get_experiment(exp_id)
        return experiment.active_block if experiment is not None else str(self.policy["baseline_block"])

    def decide_scale_up(self, payload: dict[str, Any]) -> dict[str, Any]:
        request = ScaleupDecisionRequest(
            exp_id=str(payload["exp_id"]),
            cutoff_utc=str(payload["cutoff_utc"]),
            current_trial_quota=int(payload.get("current_trial_quota", 0)),
            config_hash=str(payload.get("config_hash") or self.active_config_hash()),
        )
        decision = self.scaleup_service.decide_scale_up(request)
        decision_dict = decision.to_dict()
        self.ledger.record_event(
            event_type="SCALEUP_DECISION",
            order_id=f"SYS-{request.exp_id}-{decision.decision_id}",
            exp_id=request.exp_id,
            block_id=decision.active_block,
            config_hash=decision.config_hash,
            payload=decision_dict,
        )
        return decision_dict

    def read_scale_up_decision(self, decision_id: str) -> dict[str, Any]:
        return self.scaleup_service.read_decision(decision_id).to_dict()

    def list_scale_up_decisions(self, exp_id: str | None = None) -> dict[str, Any]:
        decisions = self.scaleup_service.list_decisions(exp_id)
        return {
            "config_hash": self.active_config_hash(),
            "exp_id": exp_id,
            "count": len(decisions),
            "decisions": [d.to_dict() for d in decisions],
        }

    def list_alteration_evidence(self, exp_id: str) -> dict[str, Any]:
        records = self.scaleup_service.list_alteration_events(exp_id)
        return {
            "exp_id": exp_id,
            "config_hash": self.active_config_hash(),
            "count": len(records),
            "events": [r.to_dict() for r in records],
        }

    def run_uplift_analysis(
        self,
        control_dict: dict[str, Any],
        treatment_dict: dict[str, Any],
    ) -> dict[str, Any]:
        ctrl = cohort_from_dict(control_dict)
        trt = cohort_from_dict(treatment_dict)
        return self.uplift_eval.evaluate(ctrl, trt).to_dict()

    def run_demo_workflow(self) -> dict[str, Any]:
        requests = load_json_resource(self.sample_dir / "tailor_measure_requests.json")
        telemetry = load_json_resource(self.sample_dir / "alteration_telemetry_dirty.json")

        pipeline_runs = [self.run_pipeline_for_request(req) for req in requests]
        srm_ok = self.srm_watchdog.evaluate_srm(
            build_observations_from_dicts(telemetry["srm_observations"])
        )
        welford_offset = self.srm_watchdog.summarize_telemetry(
            "offset_1e5_cohort",
            telemetry["offset_alteration_series"],
            baseline_target=100000.04,
        )
        healthy_uplift = self.run_uplift_analysis(
            telemetry["uplift_cohorts"]["healthy"]["control"],
            telemetry["uplift_cohorts"]["healthy"]["treatment"],
        )
        probe_report = self.probe.run_audit(ProbeSuiteConfig(config_hash=self.active_config_hash()))
        audit = self.ledger.verify_chain(config_hash=self.active_config_hash())
        export_path = self.export_dir / "demo_ledger_snapshot.json"
        export_receipt = self.ledger.export_atomic_json(export_path, config_hash=self.active_config_hash())

        return {
            "status": "ok",
            "degraded_storage": self.store.degraded_storage,
            "config_hash": self.active_config_hash(),
            "pipeline_runs": pipeline_runs,
            "srm_check": srm_ok.to_dict(),
            "welford_offset_check": welford_offset.to_dict(),
            "healthy_uplift": healthy_uplift,
            "probe_audit": probe_report.to_dict(),
            "ledger_chain": audit.to_dict(),
            "export_receipt": export_receipt.to_dict(),
        }

    def run_scaleup_workflow(self) -> dict[str, Any]:
        """Exercise the cut-off scale-up workflow: idempotency, late withdrawal, hold and rollback."""
        doc = load_json_resource(self.sample_dir / "scaleup_cutoff_cases.json")
        scenarios = doc["scaleup_cutoff_scenarios"]

        healthy = scenarios["healthy_expansion"]
        healthy_ingest = [
            self.ingest_alteration_evidence(
                {
                    "exp_id": healthy["exp_id"],
                    "order_id": evt["order_id"],
                    "event_type": evt["event_type"],
                    "detail": evt["detail"],
                    "cutoff_utc": healthy["cutoff_utc"],
                }
            )
            for evt in healthy["alteration_events"]
        ]
        # Re-transmitted callback for the same order must not double-count the alteration.
        retry_receipt = self.ingest_alteration_evidence(
            {
                "exp_id": healthy["exp_id"],
                **healthy["retry_duplicate"],
                "cutoff_utc": healthy["cutoff_utc"],
            }
        )
        first_decision = self.decide_scale_up(healthy)

        # A late withdrawal lands after the cut-off decision was issued.
        withdrawal_receipt = self.ingest_alteration_evidence(
            {
                "exp_id": healthy["exp_id"],
                **healthy["late_withdrawal"],
                "cutoff_utc": healthy["cutoff_utc"],
            }
        )
        readback_after_withdrawal = self.read_scale_up_decision(
            first_decision["decision_id"]
        )

        hold_case = scenarios["pending_heavy_hold"]
        hold_ingest = [
            self.ingest_alteration_evidence(
                {
                    "exp_id": hold_case["exp_id"],
                    "order_id": evt["order_id"],
                    "event_type": evt["event_type"],
                    "detail": evt["detail"],
                    "cutoff_utc": hold_case["cutoff_utc"],
                }
            )
            for evt in hold_case["alteration_events"]
        ]
        hold_decision = self.decide_scale_up(hold_case)

        # Rolled-back experiment versions must not be able to obtain a decision.
        rollback_receipt = self.transition_experiment(
            {
                "exp_id": hold_case["exp_id"],
                "action": "ROLLBACK",
                "expected_rev": 1,
                "actor": "store_cutoff_bot",
                "reason": "pattern_version_pulled",
            }
        )

        return {
            "status": "scaleup_workflow_verified",
            "config_hash": self.active_config_hash(),
            "healthy_ingest_count": len(healthy_ingest),
            "retry_receipt": retry_receipt,
            "first_scaleup_decision": first_decision,
            "late_withdrawal_receipt": withdrawal_receipt,
            "readback_after_withdrawal": readback_after_withdrawal,
            "hold_ingest_count": len(hold_ingest),
            "hold_decision": hold_decision,
            "rollback_receipt": rollback_receipt,
            "all_decisions": self.list_scale_up_decisions(),
        }

    def run_degraded_workflow(self) -> dict[str, Any]:
        telemetry = load_json_resource(self.sample_dir / "alteration_telemetry_dirty.json")
        flights_doc = load_json_resource(self.sample_dir / "block_experiment_flights.json")

        srm_skew = self.srm_watchdog.evaluate_srm(
            build_observations_from_dicts(telemetry["srm_skewed_observations"])
        )
        zero_var = self.srm_watchdog.summarize_telemetry(
            "constant_zero_var",
            telemetry["constant_zero_var_series"],
            baseline_target=100000.05,
        )
        empty_uplift = self.run_uplift_analysis(
            telemetry["uplift_cohorts"]["empty_treatment"]["control"],
            telemetry["uplift_cohorts"]["empty_treatment"]["treatment"],
        )
        neg_uplift = self.run_uplift_analysis(
            telemetry["uplift_cohorts"]["all_negative"]["control"],
            telemetry["uplift_cohorts"]["all_negative"]["treatment"],
        )
        ood_trip = self.evaluate_alteration_guard(
            {
                "order_id": "DEGRADED-OOD-001",
                "exp_id": "EXP_NEAPOLITAN_SPALLA_V1",
                "candidate_block": "BLK_SOFT_NEAPOLITAN",
                "alteration_rate": 0.145,
                "risk_logits": [0.1, -0.05, 0.02],
                "telemetry_z_norm": 4.8,
            }
        )
        cands = build_candidates_from_dicts(
            flights_doc["unordered_candidates"],
            config_hash=self.active_config_hash(),
        )
        arb_fwd = self.matrix.arbitrate(cands, config_hash=self.active_config_hash())
        arb_rev = self.matrix.arbitrate(list(reversed(cands)), config_hash=self.active_config_hash())

        return {
            "status": "degraded_cases_verified",
            "srm_skew_alert": srm_skew.to_dict(),
            "zero_variance_telemetry": zero_var.to_dict(),
            "empty_cohort_uplift": empty_uplift,
            "all_negative_uplift": neg_uplift,
            "ood_and_rate_breaker_trip": ood_trip,
            "order_invariant_match": arb_fwd.order_invariant_digest == arb_rev.order_invariant_digest,
        }
