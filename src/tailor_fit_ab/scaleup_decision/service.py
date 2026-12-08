"""Store cut-off scale-up decision service.

Encapsulates the cut-off workflow described in the store expansion policy:

1. Alteration evidence is ingested idempotently per ``(exp_id, order_id)``;
   re-transmitted callbacks for the same order only bump ``retry_count`` and
   never count as a second alteration.
2. At cut-off the service decides whether the current evidence is sufficient
   to expand next-day trial volume, freezing the experiment version
   (rev/config hash/block) and the exact order evidence into the decision.
3. Late withdrawals atomically retract every reusable decision citing that
   order; experiment rollback / breaker trips retract every reusable decision
   of the experiment, and non-active experiment versions can never obtain a
   new decision (the check runs inside the WAL write transaction).
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Protocol, Sequence

from tailor_fit_ab.scaleup_decision.contracts import (
    DECISION_GUARDRAIL_BLOCKED,
    DECISION_HOLD,
    DECISION_SCALE_UP,
    EVIDENCE_ALTERATION,
    EVIDENCE_CLOSED_CLEAN,
    EVIDENCE_PENDING,
    EVIDENCE_WITHDRAWN,
    INVALIDATION_ROLLBACK,
    INVALIDATION_TRIP,
    REASON_ALTERATION_RATE_BREACH,
    REASON_EVIDENCE_MISSING,
    REASON_HIGH_PENDING_RATIO,
    REASON_MIN_CLOSED_VOLUME,
    AlterationEventRecord,
    EvidenceOrder,
    ScaleupDecision,
    ScaleupDecisionRequest,
    ScaleupGuardrailConfig,
    ScaleupValidationError,
)
from tailor_fit_ab.suit_wal_store import (
    AlterationStateConflictError,
    EvidenceConflictError,
    ExperimentNotActiveError,
    compute_scaleup_evidence_digest,
)

_EVENT_TYPE_ALIASES = {
    "PENDING": EVIDENCE_PENDING,
    "QUEUED": EVIDENCE_PENDING,
    "IN_TAILORING": EVIDENCE_PENDING,
    "CLOSED_CLEAN": EVIDENCE_CLOSED_CLEAN,
    "CLOSED": EVIDENCE_CLOSED_CLEAN,
    "FIT_SUCCESS": EVIDENCE_CLOSED_CLEAN,
    "NO_ALTERATION": EVIDENCE_CLOSED_CLEAN,
    "ALTERATION": EVIDENCE_ALTERATION,
    "ALTERATION_REPORT": EVIDENCE_ALTERATION,
    "REWORK": EVIDENCE_ALTERATION,
    "WITHDRAWN": EVIDENCE_WITHDRAWN,
    "WITHDRAWAL": EVIDENCE_WITHDRAWN,
    "ALTERATION_WITHDRAWN": EVIDENCE_WITHDRAWN,
}


class ScaleupBackingStore(Protocol):
    def upsert_alteration_event(
        self,
        exp_id: str,
        order_id: str,
        event_type: str,
        detail: str,
        cutoff_utc: str | None,
    ) -> dict[str, Any]: ...

    def withdraw_alteration_event_atomic(
        self,
        exp_id: str,
        order_id: str,
        detail: str,
        cutoff_utc: str | None,
    ) -> dict[str, Any]: ...

    def list_alteration_events(
        self,
        exp_id: str,
        include_withdrawn: bool = True,
    ) -> list[dict[str, Any]]: ...

    def get_alteration_event(self, exp_id: str, order_id: str) -> dict[str, Any] | None: ...

    def create_scaleup_decision_atomic(self, **kwargs: Any) -> dict[str, Any]: ...

    def get_scaleup_decision(self, decision_id: str) -> dict[str, Any] | None: ...

    def list_scaleup_decisions(self, exp_id: str | None = None) -> list[dict[str, Any]]: ...

    def invalidate_scaleup_decisions_for_experiment(
        self,
        exp_id: str,
        trigger: str,
        detail: str,
    ) -> list[str]: ...

    def count_scaleup_decisions(self, exp_id: str) -> int: ...

    def get_experiment(self, exp_id: str) -> dict[str, Any] | None: ...


def normalize_event_type(raw: str) -> str:
    key = str(raw).strip().upper()
    if key not in _EVENT_TYPE_ALIASES:
        raise ScaleupValidationError(
            f"Unsupported alteration event_type: {raw!r}; "
            f"expected one of {sorted(set(_EVENT_TYPE_ALIASES))}"
        )
    return _EVENT_TYPE_ALIASES[key]


def event_record_from_dict(raw: dict[str, Any]) -> AlterationEventRecord:
    invalidated = raw.get("invalidated_decision_ids", ())
    return AlterationEventRecord(
        event_id=int(raw["event_id"]),
        exp_id=str(raw["exp_id"]),
        order_id=str(raw["order_id"]),
        event_type=str(raw["event_type"]),
        retry_count=int(raw["retry_count"]),
        detail=str(raw["detail"]),
        cutoff_utc=raw.get("cutoff_utc"),
        recorded_utc=str(raw["recorded_utc"]),
        updated_utc=str(raw["updated_utc"]),
        ingest_action=str(raw.get("ingest_action", "CREATED")),
        invalidated_decision_ids=tuple(str(x) for x in invalidated),
    )


class ScaleupDecisionService:
    """Evaluates evidence sufficiency and manages reusable scale-up decisions."""

    def __init__(
        self,
        store: ScaleupBackingStore,
        config: ScaleupGuardrailConfig | None = None,
    ) -> None:
        self.store = store
        self.config = config or ScaleupGuardrailConfig()
        self.config.validate()

    # ------------------------------------------------------------------
    # Evidence ingestion
    # ------------------------------------------------------------------
    def ingest_alteration_event(
        self,
        exp_id: str,
        order_id: str,
        event_type: str,
        detail: str = "",
        cutoff_utc: str | None = None,
    ) -> AlterationEventRecord:
        normalized = normalize_event_type(event_type)
        if not exp_id.strip() or not order_id.strip():
            raise ScaleupValidationError("exp_id and order_id must be non-empty")
        if normalized == EVIDENCE_WITHDRAWN:
            raw = self.store.withdraw_alteration_event_atomic(
                exp_id=exp_id,
                order_id=order_id,
                detail=detail or "alteration_withdrawal",
                cutoff_utc=cutoff_utc,
            )
        else:
            raw = self.store.upsert_alteration_event(
                exp_id=exp_id,
                order_id=order_id,
                event_type=normalized,
                detail=detail or normalized.lower(),
                cutoff_utc=cutoff_utc,
            )
        return event_record_from_dict(raw)

    def ingest_alteration_event_from_dict(self, payload: dict[str, Any]) -> AlterationEventRecord:
        if not isinstance(payload, dict):
            raise ScaleupValidationError("ingestion payload must be a JSON object")
        for required in ("exp_id", "order_id", "event_type"):
            if required not in payload:
                raise ScaleupValidationError(f"Missing required field: {required}")
        return self.ingest_alteration_event(
            exp_id=str(payload["exp_id"]),
            order_id=str(payload["order_id"]),
            event_type=str(payload["event_type"]),
            detail=str(payload.get("detail", "")),
            cutoff_utc=payload.get("cutoff_utc"),
        )

    def list_alteration_events(self, exp_id: str) -> list[AlterationEventRecord]:
        return [
            event_record_from_dict(row)
            for row in self.store.list_alteration_events(exp_id, include_withdrawn=True)
        ]

    # ------------------------------------------------------------------
    # Cut-off decision
    # ------------------------------------------------------------------
    def _snapshot_evidence(self, exp_id: str) -> tuple[list[dict[str, Any]], int]:
        rows = self.store.list_alteration_events(exp_id, include_withdrawn=True)
        active_refs: list[dict[str, Any]] = []
        withdrawn_orders = 0
        for row in rows:
            event_type = str(row["event_type"])
            if event_type == EVIDENCE_WITHDRAWN:
                withdrawn_orders += 1
                continue
            active_refs.append(
                {
                    "order_id": str(row["order_id"]),
                    "evidence_status": event_type,
                    "event_id": int(row["event_id"]),
                    "retry_count": int(row["retry_count"]),
                    "snapshot_type": (
                        "PENDING" if event_type == EVIDENCE_PENDING else "CLOSED"
                    ),
                }
            )
        return active_refs, withdrawn_orders

    def _evaluate_verdict(
        self,
        total_evidence: int,
        closed_orders: int,
        pending_orders: int,
        alteration_orders: int,
        pending_ratio: float,
        closed_alteration_rate: float,
    ) -> tuple[str, list[str]]:
        reasons: list[str] = []
        if total_evidence == 0:
            reasons.append(REASON_EVIDENCE_MISSING)
            return DECISION_HOLD, reasons

        volume_ok = closed_orders >= self.config.min_closed_orders
        if not volume_ok:
            reasons.append(REASON_MIN_CLOSED_VOLUME)

        pending_ok = pending_ratio <= self.config.max_pending_ratio
        if not pending_ok:
            reasons.append(REASON_HIGH_PENDING_RATIO)

        rate_ok = closed_alteration_rate <= self.config.max_closed_alteration_rate
        if not rate_ok:
            reasons.append(REASON_ALTERATION_RATE_BREACH)

        if not rate_ok:
            return DECISION_GUARDRAIL_BLOCKED, reasons
        if volume_ok and pending_ok:
            return DECISION_SCALE_UP, reasons
        return DECISION_HOLD, reasons

    def _build_decision_id(self, exp_id: str, digest: str, cutoff_utc: str) -> str:
        seq = self.store.count_scaleup_decisions(exp_id) + 1
        safe_exp = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in exp_id)
        cutoff_hint = hashlib.sha256(cutoff_utc.encode("utf-8")).hexdigest()[:6]
        return f"SCD-{safe_exp}-{seq:04d}-{digest[:6]}{cutoff_hint}"

    @staticmethod
    def _count_evidence(refs: Sequence[dict[str, Any]]) -> dict[str, int]:
        closed_orders = sum(
            1 for r in refs if r["evidence_status"] in (EVIDENCE_CLOSED_CLEAN, EVIDENCE_ALTERATION)
        )
        alteration_orders = sum(
            1 for r in refs if r["evidence_status"] == EVIDENCE_ALTERATION
        )
        pending_orders = sum(1 for r in refs if r["evidence_status"] == EVIDENCE_PENDING)
        return {
            "total": len(refs),
            "closed": closed_orders,
            "alteration": alteration_orders,
            "pending": pending_orders,
        }

    def decide_scale_up(self, request: ScaleupDecisionRequest) -> ScaleupDecision:
        request.validate()
        experiment = self.store.get_experiment(request.exp_id)
        if experiment is None:
            raise ScaleupValidationError(
                f"Experiment not registered: {request.exp_id}"
            )

        refs, withdrawn_orders = self._snapshot_evidence(request.exp_id)
        digest_tuples = [
            (str(r["order_id"]), str(r["evidence_status"]), str(r["event_id"])) for r in refs
        ]
        evidence_digest = compute_scaleup_evidence_digest(digest_tuples)

        counts = self._count_evidence(refs)
        closed_orders = counts["closed"]
        pending_orders = counts["pending"]
        alteration_orders = counts["alteration"]
        total_evidence = counts["total"]
        pending_ratio = (pending_orders / total_evidence) if total_evidence else 0.0
        closed_alteration_rate = (
            alteration_orders / closed_orders if closed_orders else 0.0
        )

        decision_code, reasons = self._evaluate_verdict(
            total_evidence=total_evidence,
            closed_orders=closed_orders,
            pending_orders=pending_orders,
            alteration_orders=alteration_orders,
            pending_ratio=pending_ratio,
            closed_alteration_rate=closed_alteration_rate,
        )
        recommended_quota = request.current_trial_quota
        if decision_code == DECISION_SCALE_UP:
            recommended_quota = request.current_trial_quota + self.config.scale_up_step

        decision_id = self._build_decision_id(
            request.exp_id, evidence_digest, request.cutoff_utc
        )

        try:
            persisted = self.store.create_scaleup_decision_atomic(
                decision_id=decision_id,
                exp_id=request.exp_id,
                cutoff_utc=request.cutoff_utc,
                decision_code=decision_code,
                recommended_trial_quota=recommended_quota,
                current_trial_quota=request.current_trial_quota,
                closed_orders=closed_orders,
                pending_orders=pending_orders,
                alteration_orders=alteration_orders,
                total_evidence_orders=total_evidence,
                pending_ratio=pending_ratio,
                closed_alteration_rate=closed_alteration_rate,
                reasons=reasons,
                expected_evidence_digest=evidence_digest,
                evidence_refs=refs,
            )
        except EvidenceConflictError:
            # Evidence changed between read and write (e.g. a late withdrawal):
            # rebuild the snapshot once and retry with a fresh digest.
            refs, withdrawn_orders = self._snapshot_evidence(request.exp_id)
            digest_tuples = [
                (str(r["order_id"]), str(r["evidence_status"]), str(r["event_id"]))
                for r in refs
            ]
            evidence_digest = compute_scaleup_evidence_digest(digest_tuples)
            counts = self._count_evidence(refs)
            closed_orders = counts["closed"]
            pending_orders = counts["pending"]
            alteration_orders = counts["alteration"]
            total_evidence = counts["total"]
            pending_ratio = (pending_orders / total_evidence) if total_evidence else 0.0
            closed_alteration_rate = (
                alteration_orders / closed_orders if closed_orders else 0.0
            )
            decision_code, reasons = self._evaluate_verdict(
                total_evidence=total_evidence,
                closed_orders=closed_orders,
                pending_orders=pending_orders,
                alteration_orders=alteration_orders,
                pending_ratio=pending_ratio,
                closed_alteration_rate=closed_alteration_rate,
            )
            recommended_quota = request.current_trial_quota
            if decision_code == DECISION_SCALE_UP:
                recommended_quota = request.current_trial_quota + self.config.scale_up_step
            decision_id = self._build_decision_id(
                request.exp_id, evidence_digest, request.cutoff_utc
            )
            persisted = self.store.create_scaleup_decision_atomic(
                decision_id=decision_id,
                exp_id=request.exp_id,
                cutoff_utc=request.cutoff_utc,
                decision_code=decision_code,
                recommended_trial_quota=recommended_quota,
                current_trial_quota=request.current_trial_quota,
                closed_orders=closed_orders,
                pending_orders=pending_orders,
                alteration_orders=alteration_orders,
                total_evidence_orders=total_evidence,
                pending_ratio=pending_ratio,
                closed_alteration_rate=closed_alteration_rate,
                reasons=reasons,
                expected_evidence_digest=evidence_digest,
                evidence_refs=refs,
            )

        return self._hydrate_decision(
            stored=self.store.get_scaleup_decision(decision_id),
            withdrawn_orders=withdrawn_orders,
        )

    # ------------------------------------------------------------------
    # Readback and invalidation
    # ------------------------------------------------------------------
    def _hydrate_decision(
        self,
        stored: dict[str, Any] | None,
        withdrawn_orders: int | None = None,
    ) -> ScaleupDecision:
        if stored is None:
            raise ScaleupValidationError("scale-up decision disappeared after persistence")

        exp_id = str(stored["exp_id"])
        refs: list[EvidenceOrder] = [
            EvidenceOrder(
                order_id=str(r["order_id"]),
                evidence_status=str(r["evidence_status"]),
                event_id=int(r["event_id"]),
                retry_count=int(r["retry_count"]),
                snapshot_type=str(r["snapshot_type"]),
            )
            for r in stored.get("evidence_refs", [])
        ]
        if withdrawn_orders is None:
            withdrawn_orders = sum(
                1
                for row in self.store.list_alteration_events(exp_id, include_withdrawn=True)
                if str(row["event_type"]) == EVIDENCE_WITHDRAWN
            )

        warnings = list(self._live_revalidate(stored, refs))
        return ScaleupDecision(
            decision_id=str(stored["decision_id"]),
            exp_id=exp_id,
            cutoff_utc=str(stored["cutoff_utc"]),
            decision_code=str(stored["decision_code"]),
            reusable=bool(stored["reusable"]),
            invalidation_trigger=str(stored.get("invalidation_trigger", "")),
            invalidation_detail=str(stored.get("invalidation_detail", "")),
            experiment_rev_no=int(stored["experiment_rev_no"]),
            experiment_status=str(stored["experiment_status"]),
            config_hash=str(stored["config_hash"]),
            active_block=str(stored["active_block"]),
            evidence_digest=str(stored["evidence_digest"]),
            total_evidence_orders=int(stored["total_evidence_orders"]),
            closed_orders=int(stored["closed_orders"]),
            pending_orders=int(stored["pending_orders"]),
            alteration_orders=int(stored["alteration_orders"]),
            withdrawn_orders=int(withdrawn_orders),
            pending_ratio=float(stored["pending_ratio"]),
            closed_alteration_rate=float(stored["closed_alteration_rate"]),
            recommended_trial_quota=int(stored["recommended_trial_quota"]),
            current_trial_quota=int(stored["current_trial_quota"]),
            reasons=tuple(str(x) for x in stored.get("reasons", [])),
            evidence_orders=tuple(refs),
            invalidation_logs=tuple(dict(x) for x in stored.get("invalidation_logs", [])),
            readback_warnings=tuple(warnings),
            created_utc=str(stored.get("created_utc", "")),
        )

    def _live_revalidate(
        self,
        stored: dict[str, Any],
        refs: Sequence[EvidenceOrder],
    ) -> tuple[str, ...]:
        warnings: list[str] = []
        exp_id = str(stored["exp_id"])
        experiment = self.store.get_experiment(exp_id)
        if experiment is not None:
            if int(experiment["rev_no"]) != int(stored["experiment_rev_no"]):
                warnings.append(
                    f"EXPERIMENT_REV_DRIFT:snapshot_rev={stored['experiment_rev_no']},"
                    f"live_rev={int(experiment['rev_no'])}"
                )
            if str(experiment["config_hash"]) != str(stored["config_hash"]):
                warnings.append("EXPERIMENT_CONFIG_HASH_DRIFT")
            if str(experiment["status"]) != "ACTIVE":
                warnings.append(
                    f"EXPERIMENT_NOT_ACTIVE_ANYMORE:live_status={experiment['status']}"
                )

        drift_orders: list[str] = []
        for ref in refs:
            live = self.store.get_alteration_event(exp_id, ref.order_id)
            if live is None:
                drift_orders.append(ref.order_id)
                continue
            if str(live["event_type"]) != ref.evidence_status:
                drift_orders.append(ref.order_id)
        if drift_orders:
            warnings.append(
                "EVIDENCE_STATE_DRIFT:orders=" + ",".join(sorted(drift_orders))
            )
        if bool(stored["reusable"]) and drift_orders:
            warnings.append("STORED_REUSABLE_FLAG_SUSPECT_INVALID")
        return tuple(warnings)

    def read_decision(self, decision_id: str) -> ScaleupDecision:
        stored = self.store.get_scaleup_decision(decision_id)
        if stored is None:
            raise ScaleupValidationError(f"Unknown scale-up decision: {decision_id}")
        return self._hydrate_decision(stored)

    def list_decisions(self, exp_id: str | None = None) -> list[ScaleupDecision]:
        return [
            self._hydrate_decision(stored)
            for stored in self.store.list_scaleup_decisions(exp_id)
        ]

    def invalidate_for_experiment_transition(
        self,
        exp_id: str,
        action: str,
        detail: str,
    ) -> list[str]:
        trigger = INVALIDATION_TRIP if str(action).upper() == "TRIP" else INVALIDATION_ROLLBACK
        return self.store.invalidate_scaleup_decisions_for_experiment(
            exp_id=exp_id,
            trigger=trigger,
            detail=detail or trigger.lower(),
        )

    def digest_evidence_refs(self, refs: Sequence[dict[str, Any]]) -> str:
        tuples = [
            (str(r["order_id"]), str(r["evidence_status"]), str(r["event_id"])) for r in refs
        ]
        return compute_scaleup_evidence_digest(tuples)

    def export_decision_bundle(self, decision_id: str) -> dict[str, Any]:
        decision = self.read_decision(decision_id)
        bundle = decision.to_dict()
        bundle["guardrail_config"] = self.config.to_dict()
        bundle["canonical_json"] = json.dumps(
            decision.to_dict(), sort_keys=True, ensure_ascii=False
        )
        return bundle
