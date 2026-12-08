"""Contracts for the store cut-off scale-up decision workflow.

The scale-up (``扩量``) decision is produced at the store cut-off time, when the
next-day trial quota must be locked while many alteration records are still in
the tailoring queue.  The contracts here capture:

* idempotent alteration evidence ingestion per ``(exp_id, order_id)``;
* a frozen decision snapshot that records the experiment version
  (``rev_no`` / ``config_hash`` / ``active_block``) and the exact order evidence
  it was built from;
* invalidation receipts so a late withdrawal or an experiment rollback can
  retract a previously reusable decision.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class ScaleupValidationError(ValueError):
    """Raised when scale-up requests violate the store workflow contract."""


# Ingestion lifecycle states persisted on ``alteration_events``.
EVIDENCE_PENDING = "PENDING"
EVIDENCE_CLOSED_CLEAN = "CLOSED_CLEAN"
EVIDENCE_ALTERATION = "ALTERATION"
EVIDENCE_WITHDRAWN = "WITHDRAWN"

# Closed evidence states that count toward the cut-off denominator.
CLOSED_EVIDENCE_STATES = frozenset({EVIDENCE_CLOSED_CLEAN, EVIDENCE_ALTERATION})

# Decision verdicts.
DECISION_SCALE_UP = "SCALE_UP_APPROVED"
DECISION_HOLD = "HOLD_INSUFFICIENT_EVIDENCE"
DECISION_GUARDRAIL_BLOCKED = "SCALE_UP_GUARDRAIL_BLOCKED"

# Invalidation triggers.
INVALIDATION_LATE_WITHDRAWAL = "LATE_WITHDRAWAL"
INVALIDATION_ROLLBACK = "EXPERIMENT_ROLLBACK"
INVALIDATION_TRIP = "EXPERIMENT_BREAKER_TRIP"

# Explanatory reason codes returned inside decisions / warnings.
REASON_MIN_CLOSED_VOLUME = "MIN_CLOSED_ORDER_VOLUME_NOT_MET"
REASON_HIGH_PENDING_RATIO = "PENDING_ALTERATION_RATIO_TOO_HIGH"
REASON_ALTERATION_RATE_BREACH = "CLOSED_ALTERATION_RATE_BREACH"
REASON_EVIDENCE_MISSING = "NO_EVIDENCE_AVAILABLE"
REASON_WITHDRAWN_EVIDENCE = "WITHDRAWN_EVIDENCE_EXCLUDED"
REASON_RETRY_DEDUPED = "DUPLICATE_RETRY_DEDUPED"


@dataclass(frozen=True)
class AlterationEventRecord:
    event_id: int
    exp_id: str
    order_id: str
    event_type: str
    retry_count: int
    detail: str
    cutoff_utc: str | None
    recorded_utc: str
    updated_utc: str
    ingest_action: str = "CREATED"
    invalidated_decision_ids: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "exp_id": self.exp_id,
            "order_id": self.order_id,
            "event_type": self.event_type,
            "retry_count": self.retry_count,
            "detail": self.detail,
            "cutoff_utc": self.cutoff_utc,
            "recorded_utc": self.recorded_utc,
            "updated_utc": self.updated_utc,
            "ingest_action": self.ingest_action,
            "invalidated_decision_ids": list(self.invalidated_decision_ids),
        }


@dataclass(frozen=True)
class EvidenceOrder:
    """One order-level evidence row as seen at cut-off."""

    order_id: str
    evidence_status: str  # PENDING | ALTERATION | WITHDRAWN
    event_id: int
    retry_count: int
    snapshot_type: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "evidence_status": self.evidence_status,
            "event_id": self.event_id,
            "retry_count": self.retry_count,
            "snapshot_type": self.snapshot_type,
        }


@dataclass(frozen=True)
class ScaleupGuardrailConfig:
    min_closed_orders: int = 30
    max_pending_ratio: float = 0.15
    max_closed_alteration_rate: float = 0.085
    scale_up_step: int = 10

    def validate(self) -> None:
        if self.min_closed_orders <= 0:
            raise ScaleupValidationError("min_closed_orders must be positive")
        if not (0.0 <= self.max_pending_ratio <= 1.0):
            raise ScaleupValidationError("max_pending_ratio must lie in [0, 1]")
        if not (0.0 <= self.max_closed_alteration_rate <= 1.0):
            raise ScaleupValidationError(
                "max_closed_alteration_rate must lie in [0, 1]"
            )
        if self.scale_up_step <= 0:
            raise ScaleupValidationError("scale_up_step must be positive")

    def to_dict(self) -> dict[str, Any]:
        return {
            "min_closed_orders": self.min_closed_orders,
            "max_pending_ratio": self.max_pending_ratio,
            "max_closed_alteration_rate": self.max_closed_alteration_rate,
            "scale_up_step": self.scale_up_step,
        }


@dataclass(frozen=True)
class ScaleupDecisionRequest:
    exp_id: str
    cutoff_utc: str
    current_trial_quota: int
    config_hash: str = ""

    def validate(self) -> None:
        if not self.exp_id.strip():
            raise ScaleupValidationError("exp_id must be non-empty")
        if not self.cutoff_utc.strip():
            raise ScaleupValidationError("cutoff_utc must be non-empty")
        if self.current_trial_quota < 0:
            raise ScaleupValidationError("current_trial_quota cannot be negative")


@dataclass(frozen=True)
class ScaleupDecision:
    decision_id: str
    exp_id: str
    cutoff_utc: str
    decision_code: str
    reusable: bool
    invalidation_trigger: str
    invalidation_detail: str
    experiment_rev_no: int
    experiment_status: str
    config_hash: str
    active_block: str
    evidence_digest: str
    total_evidence_orders: int
    closed_orders: int
    pending_orders: int
    alteration_orders: int
    withdrawn_orders: int
    pending_ratio: float
    closed_alteration_rate: float
    recommended_trial_quota: int
    current_trial_quota: int
    reasons: tuple[str, ...]
    evidence_orders: tuple[EvidenceOrder, ...]
    invalidation_logs: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    readback_warnings: tuple[str, ...] = field(default_factory=tuple)
    created_utc: str = ""

    @property
    def can_scale_up(self) -> bool:
        return self.decision_code == DECISION_SCALE_UP and self.reusable

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_id": self.decision_id,
            "exp_id": self.exp_id,
            "cutoff_utc": self.cutoff_utc,
            "decision_code": self.decision_code,
            "reusable": self.reusable,
            "can_scale_up": self.can_scale_up,
            "invalidation_trigger": self.invalidation_trigger,
            "invalidation_detail": self.invalidation_detail,
            "experiment_rev_no": self.experiment_rev_no,
            "experiment_status": self.experiment_status,
            "config_hash": self.config_hash,
            "active_block": self.active_block,
            "evidence_digest": self.evidence_digest,
            "total_evidence_orders": self.total_evidence_orders,
            "closed_orders": self.closed_orders,
            "pending_orders": self.pending_orders,
            "alteration_orders": self.alteration_orders,
            "withdrawn_orders": self.withdrawn_orders,
            "pending_ratio": self.pending_ratio,
            "closed_alteration_rate": self.closed_alteration_rate,
            "recommended_trial_quota": self.recommended_trial_quota,
            "current_trial_quota": self.current_trial_quota,
            "reasons": list(self.reasons),
            "evidence_orders": [item.to_dict() for item in self.evidence_orders],
            "invalidation_logs": [dict(item) for item in self.invalidation_logs],
            "readback_warnings": list(self.readback_warnings),
            "created_utc": self.created_utc,
        }
