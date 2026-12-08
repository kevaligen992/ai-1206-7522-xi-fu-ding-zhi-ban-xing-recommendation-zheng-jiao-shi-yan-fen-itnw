"""SQLite WAL storage with BEGIN IMMEDIATE optimistic locking and fallback recovery."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence


class RevisionConflictError(RuntimeError):
    """Raised when an experiment state mutation supplies a stale expected_rev."""


class StorageContractError(ValueError):
    """Raised when persisted record arguments fail validation."""


class ExperimentNotActiveError(RuntimeError):
    """Raised when a scale-up decision is requested for a non-ACTIVE experiment version."""


class EvidenceConflictError(RuntimeError):
    """Raised when evidence changes between the service read and the atomic decision transaction."""


class AlterationStateConflictError(RuntimeError):
    """Raised when an alteration report is re-delivered after the order was withdrawn."""


ALTERATION_EVENT_TYPES = frozenset(
    {"PENDING", "CLOSED_CLEAN", "ALTERATION", "WITHDRAWN"}
)
SCALEUP_ACTIVE_STATUS = "ACTIVE"


def compute_scaleup_evidence_digest(refs: Sequence[tuple[str, str, str]]) -> str:
    """SHA-256 over canonical (order_id, evidence_status, event_id) tuples sorted by order_id."""
    canonical = json.dumps(sorted(refs, key=lambda item: item[0]), sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SuitWalStore:
    """Thread-safe SQLite WAL backend for experiment states and hash-chained ledger frames."""

    def __init__(self, db_path: str | Path) -> None:
        self.requested_db_path = Path(db_path)
        self.active_db_path: Path = self.requested_db_path
        self.degraded_storage: bool = False
        self.fallback_reason: str = ""
        self._init_storage_target()
        self._bootstrap_schema()

    def _connect(self, target: Path) -> sqlite3.Connection:
        conn = sqlite3.connect(str(target), timeout=10.0, isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_storage_target(self) -> None:
        try:
            self.requested_db_path.parent.mkdir(parents=True, exist_ok=True)
            probe = self._connect(self.requested_db_path)
            probe.execute("SELECT 1;")
            probe.close()
            self.active_db_path = self.requested_db_path
        except (OSError, sqlite3.Error) as exc:
            digest = hashlib.sha256(str(self.requested_db_path).encode("utf-8")).hexdigest()[:12]
            fallback_dir = Path(tempfile.gettempdir()) / "tailor_fit_ab_fallback"
            fallback_dir.mkdir(parents=True, exist_ok=True)
            fallback_file = fallback_dir / f"suit_store_{digest}.sqlite3"
            probe = self._connect(fallback_file)
            probe.execute("SELECT 1;")
            probe.close()
            self.active_db_path = fallback_file
            self.degraded_storage = True
            self.fallback_reason = f"{type(exc).__name__}: {exc}"

    def _bootstrap_schema(self) -> None:
        conn = self._connect(self.active_db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS suit_exp_catalog (
                    exp_id TEXT PRIMARY KEY,
                    layer_id TEXT NOT NULL,
                    exclusivity_domain TEXT NOT NULL,
                    status TEXT NOT NULL,
                    rev_no INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    active_block TEXT NOT NULL,
                    guardrail_cap REAL NOT NULL,
                    updated_utc TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS suit_state_mutations (
                    mutation_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    exp_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    prev_rev INTEGER NOT NULL,
                    new_rev INTEGER NOT NULL,
                    prev_status TEXT NOT NULL,
                    new_status TEXT NOT NULL,
                    prev_config_hash TEXT NOT NULL,
                    new_config_hash TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    mutated_utc TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS suit_ledger_frames (
                    seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_type TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    exp_id TEXT NOT NULL,
                    block_id TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    recorded_utc TEXT NOT NULL,
                    prev_hash TEXT NOT NULL,
                    entry_hash TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS suit_runtime_meta (
                    meta_key TEXT PRIMARY KEY,
                    meta_value TEXT NOT NULL,
                    updated_utc TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS alteration_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    exp_id TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    retry_count INTEGER NOT NULL,
                    detail TEXT NOT NULL,
                    cutoff_utc TEXT,
                    recorded_utc TEXT NOT NULL,
                    updated_utc TEXT NOT NULL,
                    UNIQUE(exp_id, order_id)
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS scaleup_decisions (
                    decision_id TEXT PRIMARY KEY,
                    exp_id TEXT NOT NULL,
                    cutoff_utc TEXT NOT NULL,
                    decision_code TEXT NOT NULL,
                    reusable INTEGER NOT NULL,
                    invalidation_trigger TEXT NOT NULL,
                    invalidation_detail TEXT NOT NULL,
                    experiment_rev_no INTEGER NOT NULL,
                    experiment_status TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    active_block TEXT NOT NULL,
                    evidence_digest TEXT NOT NULL,
                    total_evidence_orders INTEGER NOT NULL,
                    closed_orders INTEGER NOT NULL,
                    pending_orders INTEGER NOT NULL,
                    alteration_orders INTEGER NOT NULL,
                    pending_ratio REAL NOT NULL,
                    closed_alteration_rate REAL NOT NULL,
                    recommended_trial_quota INTEGER NOT NULL,
                    current_trial_quota INTEGER NOT NULL,
                    reasons_json TEXT NOT NULL,
                    created_utc TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS scaleup_evidence_refs (
                    decision_id TEXT NOT NULL,
                    exp_id TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    evidence_status TEXT NOT NULL,
                    event_id INTEGER NOT NULL,
                    retry_count INTEGER NOT NULL,
                    snapshot_type TEXT NOT NULL,
                    PRIMARY KEY (decision_id, order_id)
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS scaleup_invalidation_log (
                    log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    decision_id TEXT NOT NULL,
                    exp_id TEXT NOT NULL,
                    trigger TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    related_order_id TEXT,
                    invalidated_utc TEXT NOT NULL
                );
                """
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def seed_experiments(self, rows: Sequence[dict[str, Any]], config_hash: str) -> None:
        now = utc_now_iso()
        conn = self._connect(self.active_db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            for item in rows:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO suit_exp_catalog (
                        exp_id, layer_id, exclusivity_domain, status, rev_no,
                        config_hash, active_block, guardrail_cap, updated_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        str(item["exp_id"]),
                        str(item["layer_id"]),
                        str(item["exclusivity_domain"]),
                        str(item.get("status", "ACTIVE")),
                        int(item.get("rev_no", 1)),
                        config_hash,
                        str(item["pattern_block"]),
                        float(item.get("guardrail_cap", 0.085)),
                        now,
                    ),
                )
            conn.execute(
                """
                INSERT OR IGNORE INTO suit_runtime_meta (meta_key, meta_value, updated_utc)
                VALUES ('global_config_hash', ?, ?);
                """,
                (config_hash, now),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def get_global_config_hash(self) -> str:
        conn = self._connect(self.active_db_path)
        try:
            row = conn.execute(
                "SELECT meta_value FROM suit_runtime_meta WHERE meta_key = 'global_config_hash';"
            ).fetchone()
            return str(row["meta_value"]) if row else "seed"
        finally:
            conn.close()

    def get_experiment(self, exp_id: str) -> dict[str, Any] | None:
        conn = self._connect(self.active_db_path)
        try:
            row = conn.execute(
                "SELECT * FROM suit_exp_catalog WHERE exp_id = ?;",
                (exp_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def list_experiments(self) -> list[dict[str, Any]]:
        conn = self._connect(self.active_db_path)
        try:
            rows = conn.execute(
                "SELECT * FROM suit_exp_catalog ORDER BY layer_id ASC, exp_id ASC;"
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def transition_experiment_atomic(
        self,
        exp_id: str,
        action: str,
        expected_rev: int,
        new_status: str,
        new_block: str,
        new_guardrail_cap: float | None,
        actor: str,
        reason: str,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        conn = self._connect(self.active_db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            row = conn.execute(
                "SELECT * FROM suit_exp_catalog WHERE exp_id = ?;",
                (exp_id,),
            ).fetchone()
            if row is None:
                raise StorageContractError(f"Unknown experiment exp_id: {exp_id}")

            current_rev = int(row["rev_no"])
            if current_rev != expected_rev:
                raise RevisionConflictError(
                    f"Stale revision for {exp_id}: expected_rev={expected_rev}, current_rev={current_rev}"
                )

            meta_row = conn.execute(
                "SELECT meta_value FROM suit_runtime_meta WHERE meta_key = 'global_config_hash';"
            ).fetchone()
            prev_global_hash = str(meta_row["meta_value"]) if meta_row else str(row["config_hash"])
            next_rev = current_rev + 1
            eff_cap = float(row["guardrail_cap"]) if new_guardrail_cap is None else float(new_guardrail_cap)

            digest_seed = json.dumps(
                {
                    "prev_hash": prev_global_hash,
                    "exp_id": exp_id,
                    "action": action,
                    "rev_no": next_rev,
                    "status": new_status,
                    "active_block": new_block,
                    "guardrail_cap": round(eff_cap, 6),
                },
                sort_keys=True,
            )
            next_global_hash = hashlib.sha256(digest_seed.encode("utf-8")).hexdigest()[:24]

            conn.execute(
                """
                UPDATE suit_exp_catalog
                SET status = ?, rev_no = ?, config_hash = ?, active_block = ?,
                    guardrail_cap = ?, updated_utc = ?
                WHERE exp_id = ?;
                """,
                (new_status, next_rev, next_global_hash, new_block, eff_cap, now, exp_id),
            )
            conn.execute(
                """
                INSERT INTO suit_state_mutations (
                    exp_id, action, prev_rev, new_rev, prev_status, new_status,
                    prev_config_hash, new_config_hash, actor, reason, mutated_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    exp_id,
                    action,
                    current_rev,
                    next_rev,
                    str(row["status"]),
                    new_status,
                    prev_global_hash,
                    next_global_hash,
                    actor,
                    reason,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO suit_runtime_meta (meta_key, meta_value, updated_utc)
                VALUES ('global_config_hash', ?, ?)
                ON CONFLICT(meta_key) DO UPDATE SET
                    meta_value = excluded.meta_value,
                    updated_utc = excluded.updated_utc;
                """,
                (next_global_hash, now),
            )
            invalidated_scaleup: list[str] = []
            if action in ("ROLLBACK", "TRIP"):
                trigger = "EXPERIMENT_BREAKER_TRIP" if action == "TRIP" else "EXPERIMENT_ROLLBACK"
                invalidated_scaleup = self._invalidate_scaleup_rows_in_txn(
                    conn,
                    exp_id=exp_id,
                    trigger=trigger,
                    detail=reason or trigger.lower(),
                    now=now,
                )
            conn.execute("COMMIT;")
            return {
                "exp_id": exp_id,
                "previous_status": str(row["status"]),
                "new_status": new_status,
                "previous_rev": current_rev,
                "new_rev": next_rev,
                "previous_config_hash": prev_global_hash,
                "new_config_hash": next_global_hash,
                "active_block": new_block,
                "guardrail_cap": eff_cap,
                "invalidated_scaleup_decisions": invalidated_scaleup,
            }
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def append_ledger_frame(
        self,
        event_type: str,
        order_id: str,
        exp_id: str,
        block_id: str,
        config_hash: str,
        payload_dict: dict[str, Any],
    ) -> dict[str, Any]:
        now = utc_now_iso()
        payload_json = json.dumps(payload_dict, sort_keys=True, ensure_ascii=False)
        conn = self._connect(self.active_db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            last = conn.execute(
                "SELECT seq_no, entry_hash FROM suit_ledger_frames ORDER BY seq_no DESC LIMIT 1;"
            ).fetchone()
            prev_hash = str(last["entry_hash"]) if last else "GENESIS_0000000000000000"
            next_seq = (int(last["seq_no"]) + 1) if last else 1

            hash_body = json.dumps(
                {
                    "seq_no": next_seq,
                    "event_type": event_type,
                    "order_id": order_id,
                    "exp_id": exp_id,
                    "block_id": block_id,
                    "config_hash": config_hash,
                    "payload_json": payload_json,
                    "recorded_utc": now,
                    "prev_hash": prev_hash,
                },
                sort_keys=True,
                ensure_ascii=False,
            )
            entry_hash = hashlib.sha256(hash_body.encode("utf-8")).hexdigest()

            conn.execute(
                """
                INSERT INTO suit_ledger_frames (
                    seq_no, event_type, order_id, exp_id, block_id,
                    config_hash, payload_json, recorded_utc, prev_hash, entry_hash
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    next_seq,
                    event_type,
                    order_id,
                    exp_id,
                    block_id,
                    config_hash,
                    payload_json,
                    now,
                    prev_hash,
                    entry_hash,
                ),
            )
            conn.execute("COMMIT;")
            return {
                "seq_no": next_seq,
                "event_type": event_type,
                "order_id": order_id,
                "exp_id": exp_id,
                "block_id": block_id,
                "config_hash": config_hash,
                "payload_json": payload_json,
                "recorded_utc": now,
                "prev_hash": prev_hash,
                "entry_hash": entry_hash,
            }
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def fetch_ledger_frames(self, limit: int = 500) -> list[dict[str, Any]]:
        conn = self._connect(self.active_db_path)
        try:
            rows = conn.execute(
                "SELECT * FROM suit_ledger_frames ORDER BY seq_no ASC LIMIT ?;",
                (int(limit),),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Alteration evidence state machine (idempotent per exp_id/order_id)
    # ------------------------------------------------------------------
    def _alteration_row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "event_id": int(row["event_id"]),
            "exp_id": str(row["exp_id"]),
            "order_id": str(row["order_id"]),
            "event_type": str(row["event_type"]),
            "retry_count": int(row["retry_count"]),
            "detail": str(row["detail"]),
            "cutoff_utc": str(row["cutoff_utc"]) if row["cutoff_utc"] is not None else None,
            "recorded_utc": str(row["recorded_utc"]),
            "updated_utc": str(row["updated_utc"]),
        }

    def upsert_alteration_event(
        self,
        exp_id: str,
        order_id: str,
        event_type: str,
        detail: str,
        cutoff_utc: str | None,
    ) -> dict[str, Any]:
        if event_type not in ALTERATION_EVENT_TYPES:
            raise StorageContractError(f"Unsupported alteration event_type: {event_type!r}")
        if not exp_id.strip() or not order_id.strip():
            raise StorageContractError("exp_id and order_id must be non-empty")
        now = utc_now_iso()
        conn = self._connect(self.active_db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            existing = conn.execute(
                "SELECT * FROM alteration_events WHERE exp_id = ? AND order_id = ?;",
                (exp_id, order_id),
            ).fetchone()
            if existing is None:
                cur = conn.execute(
                    """
                    INSERT INTO alteration_events (
                        exp_id, order_id, event_type, retry_count, detail,
                        cutoff_utc, recorded_utc, updated_utc
                    ) VALUES (?, ?, ?, 0, ?, ?, ?, ?);
                    """,
                    (exp_id, order_id, event_type, detail, cutoff_utc, now, now),
                )
                event_id = int(cur.lastrowid)
                action = "CREATED"
                retry_count = 0
            else:
                if str(existing["event_type"]) == "WITHDRAWN":
                    raise AlterationStateConflictError(
                        f"Order {order_id} of {exp_id} was withdrawn; "
                        f"a {event_type} report can no longer re-open the evidence"
                    )
                event_id = int(existing["event_id"])
                retry_count = int(existing["retry_count"])
                prior_type = str(existing["event_type"])
                if event_type == prior_type:
                    retry_count += 1
                    conn.execute(
                        """
                        UPDATE alteration_events
                        SET retry_count = ?, detail = ?, updated_utc = ?
                        WHERE event_id = ?;
                        """,
                        (retry_count, detail, now, event_id),
                    )
                    action = "RETRY_DEDUPED"
                else:
                    conn.execute(
                        """
                        UPDATE alteration_events
                        SET event_type = ?, retry_count = retry_count + 1,
                            detail = ?, cutoff_utc = COALESCE(?, cutoff_utc),
                            updated_utc = ?
                        WHERE event_id = ?;
                        """,
                        (event_type, detail, cutoff_utc, now, event_id),
                    )
                    retry_count += 1
                    action = "STATE_TRANSITION"
            conn.execute("COMMIT;")
            row = conn.execute(
                "SELECT * FROM alteration_events WHERE event_id = ?;",
                (event_id,),
            ).fetchone()
            out = self._alteration_row_to_dict(row)
            out["ingest_action"] = action
            return out
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def _invalidate_scaleup_rows_in_txn(
        self,
        conn: sqlite3.Connection,
        exp_id: str,
        trigger: str,
        detail: str,
        now: str,
        related_order_id: str | None = None,
    ) -> list[str]:
        rows = conn.execute(
            "SELECT decision_id FROM scaleup_decisions WHERE exp_id = ? AND reusable = 1;",
            (exp_id,),
        ).fetchall()
        decision_ids = [str(r["decision_id"]) for r in rows]
        if not decision_ids:
            return []
        placeholders = ",".join("?" for _ in decision_ids)
        conn.execute(
            f"""
            UPDATE scaleup_decisions
            SET reusable = 0, invalidation_trigger = ?, invalidation_detail = ?
            WHERE decision_id IN ({placeholders});
            """,
            [trigger, detail, *decision_ids],
        )
        for decision_id in decision_ids:
            conn.execute(
                """
                INSERT INTO scaleup_invalidation_log (
                    decision_id, exp_id, trigger, detail, related_order_id, invalidated_utc
                ) VALUES (?, ?, ?, ?, ?, ?);
                """,
                (decision_id, exp_id, trigger, detail, related_order_id, now),
            )
        return decision_ids

    def _invalidate_decisions_for_orders(
        self,
        conn: sqlite3.Connection,
        exp_id: str,
        order_ids: Sequence[str],
        trigger: str,
        detail: str,
        now: str,
    ) -> list[str]:
        if not order_ids:
            return []
        placeholders = ",".join("?" for _ in order_ids)
        rows = conn.execute(
            f"""
            SELECT DISTINCT decision_id FROM scaleup_evidence_refs
            WHERE exp_id = ? AND order_id IN ({placeholders});
            """,
            [exp_id, *order_ids],
        ).fetchall()
        decision_ids = [str(r["decision_id"]) for r in rows]
        if not decision_ids:
            return []
        d_placeholders = ",".join("?" for _ in decision_ids)
        conn.execute(
            f"""
            UPDATE scaleup_decisions
            SET reusable = 0, invalidation_trigger = ?, invalidation_detail = ?
            WHERE decision_id IN ({d_placeholders}) AND reusable = 1;
            """,
            [trigger, detail, *decision_ids],
        )
        for decision_id in decision_ids:
            conn.execute(
                """
                INSERT INTO scaleup_invalidation_log (
                    decision_id, exp_id, trigger, detail, related_order_id, invalidated_utc
                ) VALUES (?, ?, ?, ?, ?, ?);
                """,
                (decision_id, exp_id, trigger, detail, ",".join(order_ids), now),
            )
        return decision_ids

    def withdraw_alteration_event_atomic(
        self,
        exp_id: str,
        order_id: str,
        detail: str,
        cutoff_utc: str | None,
    ) -> dict[str, Any]:
        """Apply a (possibly late) withdrawal and invalidate every reusable decision citing it."""
        if not exp_id.strip() or not order_id.strip():
            raise StorageContractError("exp_id and order_id must be non-empty")
        now = utc_now_iso()
        conn = self._connect(self.active_db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            existing = conn.execute(
                "SELECT * FROM alteration_events WHERE exp_id = ? AND order_id = ?;",
                (exp_id, order_id),
            ).fetchone()
            if existing is None:
                cur = conn.execute(
                    """
                    INSERT INTO alteration_events (
                        exp_id, order_id, event_type, retry_count, detail,
                        cutoff_utc, recorded_utc, updated_utc
                    ) VALUES (?, ?, 'WITHDRAWN', 0, ?, ?, ?, ?);
                    """,
                    (exp_id, order_id, detail, cutoff_utc, now, now),
                )
                event_id = int(cur.lastrowid)
                action = "CREATED_WITHDRAWN"
                retry_count = 0
            else:
                event_id = int(existing["event_id"])
                prior_type = str(existing["event_type"])
                if prior_type == "WITHDRAWN":
                    retry_count = int(existing["retry_count"]) + 1
                    conn.execute(
                        """
                        UPDATE alteration_events
                        SET retry_count = ?, detail = ?, updated_utc = ?
                        WHERE event_id = ?;
                        """,
                        (retry_count, detail, now, event_id),
                    )
                    action = "WITHDRAWAL_RETRY_DEDUPED"
                else:
                    retry_count = int(existing["retry_count"])
                    conn.execute(
                        """
                        UPDATE alteration_events
                        SET event_type = 'WITHDRAWN', detail = ?,
                            cutoff_utc = COALESCE(?, cutoff_utc), updated_utc = ?
                        WHERE event_id = ?;
                        """,
                        (detail, cutoff_utc, now, event_id),
                    )
                    action = "WITHDRAWN"
            invalidated = self._invalidate_decisions_for_orders(
                conn,
                exp_id=exp_id,
                order_ids=[order_id],
                trigger="LATE_WITHDRAWAL",
                detail=detail or "late_alteration_withdrawal",
                now=now,
            )
            conn.execute("COMMIT;")
            row = conn.execute(
                "SELECT * FROM alteration_events WHERE event_id = ?;",
                (event_id,),
            ).fetchone()
            out = self._alteration_row_to_dict(row)
            out["ingest_action"] = action
            out["invalidated_decision_ids"] = invalidated
            return out
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def list_alteration_events(
        self,
        exp_id: str,
        include_withdrawn: bool = True,
    ) -> list[dict[str, Any]]:
        conn = self._connect(self.active_db_path)
        try:
            sql = "SELECT * FROM alteration_events WHERE exp_id = ?"
            params: list[Any] = [exp_id]
            if not include_withdrawn:
                sql += " AND event_type != 'WITHDRAWN'"
            sql += " ORDER BY order_id ASC;"
            rows = conn.execute(sql, params).fetchall()
            return [self._alteration_row_to_dict(r) for r in rows]
        finally:
            conn.close()

    def get_alteration_event(self, exp_id: str, order_id: str) -> dict[str, Any] | None:
        conn = self._connect(self.active_db_path)
        try:
            row = conn.execute(
                "SELECT * FROM alteration_events WHERE exp_id = ? AND order_id = ?;",
                (exp_id, order_id),
            ).fetchone()
            return self._alteration_row_to_dict(row) if row else None
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Scale-up decision persistence with in-transaction evidence re-check
    # ------------------------------------------------------------------
    def create_scaleup_decision_atomic(
        self,
        *,
        decision_id: str,
        exp_id: str,
        cutoff_utc: str,
        decision_code: str,
        recommended_trial_quota: int,
        current_trial_quota: int,
        closed_orders: int,
        pending_orders: int,
        alteration_orders: int,
        total_evidence_orders: int,
        pending_ratio: float,
        closed_alteration_rate: float,
        reasons: Sequence[str],
        expected_evidence_digest: str,
        evidence_refs: Sequence[dict[str, Any]],
    ) -> dict[str, Any]:
        now = utc_now_iso()
        conn = self._connect(self.active_db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            exp_row = conn.execute(
                "SELECT * FROM suit_exp_catalog WHERE exp_id = ?;",
                (exp_id,),
            ).fetchone()
            if exp_row is None:
                raise StorageContractError(f"Unknown experiment exp_id: {exp_id}")
            if str(exp_row["status"]) != SCALEUP_ACTIVE_STATUS:
                raise ExperimentNotActiveError(
                    f"Experiment {exp_id} is {exp_row['status']!r} (rev {int(exp_row['rev_no'])}); "
                    "rolled-back / trialled versions cannot obtain a scale-up decision"
                )

            recomputed_refs: list[tuple[str, str, str]] = []
            for ref in evidence_refs:
                recomputed_refs.append(
                    (
                        str(ref["order_id"]),
                        str(ref["evidence_status"]),
                        str(ref["event_id"]),
                    )
                )
            live_digest = compute_scaleup_evidence_digest(recomputed_refs)
            if live_digest != expected_evidence_digest:
                raise EvidenceConflictError(
                    f"Evidence digest changed during decision transaction for {exp_id}"
                )

            exp_rev = int(exp_row["rev_no"])
            exp_status = str(exp_row["status"])
            config_hash = str(exp_row["config_hash"])
            active_block = str(exp_row["active_block"])
            reasons_json = json.dumps(list(reasons), ensure_ascii=False, sort_keys=True)

            conn.execute(
                """
                INSERT INTO scaleup_decisions (
                    decision_id, exp_id, cutoff_utc, decision_code, reusable,
                    invalidation_trigger, invalidation_detail, experiment_rev_no,
                    experiment_status, config_hash, active_block, evidence_digest,
                    total_evidence_orders, closed_orders, pending_orders, alteration_orders,
                    pending_ratio, closed_alteration_rate, recommended_trial_quota,
                    current_trial_quota, reasons_json, created_utc
                ) VALUES (?, ?, ?, ?, 1, '', '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    decision_id,
                    exp_id,
                    cutoff_utc,
                    decision_code,
                    exp_rev,
                    exp_status,
                    config_hash,
                    active_block,
                    live_digest,
                    int(total_evidence_orders),
                    int(closed_orders),
                    int(pending_orders),
                    int(alteration_orders),
                    float(pending_ratio),
                    float(closed_alteration_rate),
                    int(recommended_trial_quota),
                    int(current_trial_quota),
                    reasons_json,
                    now,
                ),
            )
            for ref in evidence_refs:
                conn.execute(
                    """
                    INSERT INTO scaleup_evidence_refs (
                        decision_id, exp_id, order_id, evidence_status,
                        event_id, retry_count, snapshot_type
                    ) VALUES (?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        decision_id,
                        exp_id,
                        str(ref["order_id"]),
                        str(ref["evidence_status"]),
                        int(ref["event_id"]),
                        int(ref["retry_count"]),
                        str(ref["snapshot_type"]),
                    ),
                )
            conn.execute("COMMIT;")
            return {
                "decision_id": decision_id,
                "experiment_rev_no": exp_rev,
                "experiment_status": exp_status,
                "config_hash": config_hash,
                "active_block": active_block,
                "evidence_digest": live_digest,
                "created_utc": now,
            }
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def get_scaleup_decision(self, decision_id: str) -> dict[str, Any] | None:
        conn = self._connect(self.active_db_path)
        try:
            row = conn.execute(
                "SELECT * FROM scaleup_decisions WHERE decision_id = ?;",
                (decision_id,),
            ).fetchone()
            if row is None:
                return None
            decision = dict(row)
            decision["reusable"] = bool(decision["reusable"])
            decision["reasons"] = json.loads(str(row["reasons_json"]))
            refs = conn.execute(
                "SELECT * FROM scaleup_evidence_refs WHERE decision_id = ? ORDER BY order_id ASC;",
                (decision_id,),
            ).fetchall()
            decision["evidence_refs"] = [dict(r) for r in refs]
            logs = conn.execute(
                "SELECT * FROM scaleup_invalidation_log WHERE decision_id = ? ORDER BY log_id ASC;",
                (decision_id,),
            ).fetchall()
            decision["invalidation_logs"] = [dict(r) for r in logs]
            return decision
        finally:
            conn.close()

    def list_scaleup_decisions(self, exp_id: str | None = None) -> list[dict[str, Any]]:
        conn = self._connect(self.active_db_path)
        try:
            if exp_id is None:
                rows = conn.execute(
                    "SELECT * FROM scaleup_decisions ORDER BY created_utc ASC, decision_id ASC;"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM scaleup_decisions WHERE exp_id = ? ORDER BY created_utc ASC, decision_id ASC;",
                    (exp_id,),
                ).fetchall()
            decisions: list[dict[str, Any]] = []
            for row in rows:
                item = dict(row)
                item["reusable"] = bool(item["reusable"])
                item["reasons"] = json.loads(str(row["reasons_json"]))
                decisions.append(item)
            return decisions
        finally:
            conn.close()

    def invalidate_scaleup_decisions_for_experiment(
        self,
        exp_id: str,
        trigger: str,
        detail: str,
    ) -> list[str]:
        """Mark every reusable decision of an experiment invalid (rollback / breaker trip)."""
        now = utc_now_iso()
        conn = self._connect(self.active_db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            decision_ids = self._invalidate_scaleup_rows_in_txn(
                conn,
                exp_id=exp_id,
                trigger=trigger,
                detail=detail,
                now=now,
            )
            conn.execute("COMMIT;")
            return decision_ids
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def count_scaleup_decisions(self, exp_id: str) -> int:
        conn = self._connect(self.active_db_path)
        try:
            row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM scaleup_decisions WHERE exp_id = ?;",
                (exp_id,),
            ).fetchone()
            return int(row["cnt"])
        finally:
            conn.close()
