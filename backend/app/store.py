"""Thread-safe SQLite WAL store with atomic idempotency, cooldown enforcement, and durable outbox."""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Optional


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS workflows (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    target_service TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    state TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    shard INTEGER NOT NULL DEFAULT 0,
    next_retry_at REAL,
    last_error TEXT,
    requested_by TEXT NOT NULL,
    approved_by TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    dispatched INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id TEXT NOT NULL,
    trace_id TEXT NOT NULL,
    actor TEXT NOT NULL,
    role TEXT NOT NULL,
    action TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    detail TEXT,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS circuit_breakers (
    target_service TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    opened_at REAL,
    failure_threshold INTEGER NOT NULL DEFAULT 3,
    cooldown_seconds REAL NOT NULL DEFAULT 15.0
);
"""


class ConflictError(RuntimeError):
    """Raised when optimistic concurrency version check fails."""


class IdempotencyConflictError(ConflictError):
    """Raised when an idempotency key is reused with different payload, metadata, or actor."""


class NotFoundError(KeyError):
    """Raised when a workflow does not exist."""


class InvalidTransitionError(ValueError):
    """Raised when an invalid state machine transition or active retry cooldown is hit."""


class WorkflowStore:
    """Durable workflow state machine backed by SQLite WAL with injectable clock."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        *,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        self.db_path = str(db_path)
        self._clock = clock or time.time
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            isolation_level=None,
        )
        self.conn.row_factory = sqlite3.Row
        with self._lock:
            if self.db_path != ":memory:":
                self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=FULL")
            self.conn.execute("PRAGMA busy_timeout=5000")
            self.conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def _row_to_dict(self, row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "id": row["id"],
            "idempotency_key": row["idempotency_key"],
            "title": row["title"],
            "target_service": row["target_service"],
            "payload": json.loads(row["payload_json"]),
            "state": row["state"],
            "version": int(row["version"]),
            "attempts": int(row["attempts"]),
            "max_attempts": int(row["max_attempts"]),
            "shard": int(row["shard"]),
            "next_retry_at": row["next_retry_at"],
            "last_error": row["last_error"],
            "requested_by": row["requested_by"],
            "approved_by": row["approved_by"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _outbox_row_to_dict(self, row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "id": int(row["id"]),
            "workflow_id": row["workflow_id"],
            "event_type": row["event_type"],
            "payload": json.loads(row["payload_json"]),
            "dispatched": bool(row["dispatched"]),
            "created_at": row["created_at"],
        }

    def create_workflow(
        self,
        *,
        idempotency_key: str,
        title: str,
        target_service: str,
        payload: Dict[str, Any],
        requested_by: str,
        role: str,
        shard: int,
        max_attempts: int = 3,
    ) -> tuple[Dict[str, Any], bool]:
        """Atomically create or return an identical idempotent workflow across connections."""
        canonical_payload = json.dumps(payload, sort_keys=True, separators=(",", ":"))

        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                now = float(self._clock())
                existing = self.conn.execute(
                    "SELECT * FROM workflows WHERE idempotency_key = ?", (idempotency_key,)
                ).fetchone()
                if existing is not None:
                    existing_payload = json.dumps(
                        json.loads(existing["payload_json"]),
                        sort_keys=True,
                        separators=(",", ":"),
                    )
                    matches = (
                        existing["title"] == title
                        and existing["target_service"] == target_service
                        and existing_payload == canonical_payload
                        and int(existing["max_attempts"]) == int(max_attempts)
                        and existing["requested_by"] == requested_by
                    )
                    if not matches:
                        raise IdempotencyConflictError(
                            f"Idempotency key '{idempotency_key}' already used with different payload or actor."
                        )
                    self.conn.execute("COMMIT")
                    return self._row_to_dict(existing), False

                wf_id = f"wf-{uuid.uuid4().hex[:12]}"
                trace_id = uuid.uuid4().hex
                self.conn.execute(
                    "INSERT INTO workflows (id, idempotency_key, title, target_service, payload_json, "
                    "state, version, attempts, max_attempts, shard, requested_by, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, 'PENDING_APPROVAL', 1, 0, ?, ?, ?, ?, ?)",
                    (
                        wf_id,
                        idempotency_key,
                        title,
                        target_service,
                        canonical_payload,
                        max_attempts,
                        shard,
                        requested_by,
                        now,
                        now,
                    ),
                )
                self.conn.execute(
                    "INSERT INTO audit_events (workflow_id, trace_id, actor, role, action, from_state, to_state, detail, created_at) "
                    "VALUES (?, ?, ?, ?, 'create', NULL, 'PENDING_APPROVAL', ?, ?)",
                    (wf_id, trace_id, requested_by, role, f"shard={shard}", now),
                )
                self.conn.execute(
                    "INSERT INTO outbox (workflow_id, event_type, payload_json, dispatched, created_at) "
                    "VALUES (?, 'workflow.created', ?, 0, ?)",
                    (
                        wf_id,
                        json.dumps(
                            {
                                "title": title,
                                "target_service": target_service,
                                "state": "PENDING_APPROVAL",
                                "version": 1,
                                "actor": requested_by,
                            }
                        ),
                        now,
                    ),
                )
                row = self.conn.execute("SELECT * FROM workflows WHERE id = ?", (wf_id,)).fetchone()
                self.conn.execute("COMMIT")
            except Exception:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

            return self._row_to_dict(row), True

    def get_workflow(self, workflow_id: str) -> Dict[str, Any]:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM workflows WHERE id = ?", (workflow_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(workflow_id)
            return self._row_to_dict(row)

    def list_workflows(self, state: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            if state:
                rows = self.conn.execute(
                    "SELECT * FROM workflows WHERE state = ? ORDER BY updated_at DESC LIMIT ?",
                    (state, limit),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM workflows ORDER BY updated_at DESC LIMIT ?", (limit,)
                ).fetchall()
            return [self._row_to_dict(r) for r in rows]

    def transition_approval(
        self,
        *,
        workflow_id: str,
        expected_version: int,
        approve: bool,
        actor: str,
        role: str,
        detail: str = "",
    ) -> Dict[str, Any]:
        """Optimistic CAS approval/rejection so concurrent approvers cannot double-approve."""
        target_state = "APPROVED" if approve else "REJECTED"
        action = "approve" if approve else "reject"
        event_type = "workflow.approved" if approve else "workflow.rejected"
        trace_id = uuid.uuid4().hex

        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                now = float(self._clock())
                cur = self.conn.execute(
                    "SELECT * FROM workflows WHERE id = ?", (workflow_id,)
                ).fetchone()
                if cur is None:
                    raise NotFoundError(workflow_id)
                if cur["state"] != "PENDING_APPROVAL":
                    raise InvalidTransitionError(
                        f"Cannot {action} workflow in state {cur['state']}"
                    )
                if int(cur["version"]) != expected_version:
                    raise ConflictError(
                        f"Version mismatch: expected {expected_version}, actual {cur['version']}"
                    )

                res = self.conn.execute(
                    "UPDATE workflows SET state = ?, version = version + 1, approved_by = ?, updated_at = ? "
                    "WHERE id = ? AND version = ? AND state = 'PENDING_APPROVAL'",
                    (target_state, actor, now, workflow_id, expected_version),
                )
                if res.rowcount != 1:
                    raise ConflictError("Concurrent modification detected.")

                self.conn.execute(
                    "INSERT INTO audit_events (workflow_id, trace_id, actor, role, action, from_state, to_state, detail, created_at) "
                    "VALUES (?, ?, ?, ?, ?, 'PENDING_APPROVAL', ?, ?, ?)",
                    (workflow_id, trace_id, actor, role, action, target_state, detail, now),
                )
                self.conn.execute(
                    "INSERT INTO outbox (workflow_id, event_type, payload_json, dispatched, created_at) "
                    "VALUES (?, ?, ?, 0, ?)",
                    (
                        workflow_id,
                        event_type,
                        json.dumps(
                            {
                                "actor": actor,
                                "role": role,
                                "state": target_state,
                                "version": expected_version + 1,
                            }
                        ),
                        now,
                    ),
                )
                row = self.conn.execute("SELECT * FROM workflows WHERE id = ?", (workflow_id,)).fetchone()
                self.conn.execute("COMMIT")
            except Exception:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

            return self._row_to_dict(row)

    def _get_breaker_locked(self, target_service: str) -> Dict[str, Any]:
        row = self.conn.execute(
            "SELECT * FROM circuit_breakers WHERE target_service = ?", (target_service,)
        ).fetchone()
        if row is None:
            self.conn.execute(
                "INSERT INTO circuit_breakers (target_service, state, consecutive_failures, opened_at, failure_threshold, cooldown_seconds) "
                "VALUES (?, 'CLOSED', 0, NULL, 3, 15.0)",
                (target_service,),
            )
            return {
                "target_service": target_service,
                "state": "CLOSED",
                "consecutive_failures": 0,
                "opened_at": None,
                "failure_threshold": 3,
                "cooldown_seconds": 15.0,
            }
        return dict(row)

    def record_dispatch_attempt(
        self,
        *,
        workflow_id: str,
        actor: str,
        role: str,
        simulate_failure: bool,
        retry_delay_ms: int,
        expected_version: Optional[int] = None,
    ) -> Dict[str, Any]:
        trace_id = uuid.uuid4().hex
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                now = float(self._clock())
                cur = self.conn.execute(
                    "SELECT * FROM workflows WHERE id = ?", (workflow_id,)
                ).fetchone()
                if cur is None:
                    raise NotFoundError(workflow_id)
                if expected_version is not None and cur["version"] != expected_version:
                    raise InvalidTransitionError("Workflow changed while planning dispatch.")
                if cur["state"] not in ("APPROVED", "RETRY_SCHEDULED"):
                    raise InvalidTransitionError(
                        f"Cannot dispatch workflow in state {cur['state']}"
                    )

                if cur["state"] == "RETRY_SCHEDULED" and cur["next_retry_at"] is not None:
                    next_retry_at = float(cur["next_retry_at"])
                    if now < next_retry_at:
                        remaining_ms = round((next_retry_at - now) * 1000.0, 2)
                        raise InvalidTransitionError(
                            f"Retry cooldown active: {remaining_ms} ms remaining"
                        )

                svc = str(cur["target_service"])
                br = self._get_breaker_locked(svc)
                breaker_state = br["state"]
                if breaker_state == "OPEN":
                    opened = float(br["opened_at"] or 0.0)
                    if now < opened + float(br["cooldown_seconds"]):
                        raise InvalidTransitionError(f"Circuit breaker OPEN for {svc}")
                    breaker_state = "HALF_OPEN"

                attempts = int(cur["attempts"]) + 1
                max_attempts = int(cur["max_attempts"])
                from_state = str(cur["state"])
                next_version = int(cur["version"]) + 1

                if not simulate_failure:
                    to_state = "SUCCEEDED"
                    next_retry = None
                    last_error = None
                    self.conn.execute(
                        "UPDATE circuit_breakers SET state = 'CLOSED', consecutive_failures = 0, opened_at = NULL WHERE target_service = ?",
                        (svc,),
                    )
                    detail = f"attempt={attempts} breaker={breaker_state}->CLOSED"
                else:
                    fails = int(br["consecutive_failures"]) + 1
                    new_br_state = (
                        "OPEN"
                        if (breaker_state == "HALF_OPEN" or fails >= int(br["failure_threshold"]))
                        else "CLOSED"
                    )
                    opened_at = now if new_br_state == "OPEN" else br["opened_at"]
                    self.conn.execute(
                        "UPDATE circuit_breakers SET state = ?, consecutive_failures = ?, opened_at = ? WHERE target_service = ?",
                        (new_br_state, fails, opened_at, svc),
                    )
                    if attempts >= max_attempts:
                        to_state = "DEAD_LETTERED"
                        next_retry = None
                    else:
                        to_state = "RETRY_SCHEDULED"
                        next_retry = now + (retry_delay_ms / 1000.0)
                    last_error = f"downstream_error:{svc}:attempt_{attempts}"
                    detail = f"attempt={attempts} backoff_ms={retry_delay_ms} breaker={new_br_state}"

                self.conn.execute(
                    "UPDATE workflows SET state = ?, version = ?, attempts = ?, "
                    "next_retry_at = ?, last_error = ?, updated_at = ? WHERE id = ?",
                    (to_state, next_version, attempts, next_retry, last_error, now, workflow_id),
                )
                self.conn.execute(
                    "INSERT INTO audit_events (workflow_id, trace_id, actor, role, action, from_state, to_state, detail, created_at) "
                    "VALUES (?, ?, ?, ?, 'dispatch', ?, ?, ?, ?)",
                    (workflow_id, trace_id, actor, role, from_state, to_state, detail, now),
                )
                self.conn.execute(
                    "INSERT INTO outbox (workflow_id, event_type, payload_json, dispatched, created_at) "
                    "VALUES (?, ?, ?, 0, ?)",
                    (
                        workflow_id,
                        f"workflow.{to_state.lower()}",
                        json.dumps(
                            {
                                "attempt": attempts,
                                "state": to_state,
                                "version": next_version,
                                "actor": actor,
                                "next_retry_at": next_retry,
                            }
                        ),
                        now,
                    ),
                )
                row = self.conn.execute("SELECT * FROM workflows WHERE id = ?", (workflow_id,)).fetchone()
                self.conn.execute("COMMIT")
            except Exception:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

            return self._row_to_dict(row)

    def replay_dead_letter(self, *, workflow_id: str, actor: str, role: str) -> Dict[str, Any]:
        trace_id = uuid.uuid4().hex
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                now = float(self._clock())
                cur = self.conn.execute(
                    "SELECT * FROM workflows WHERE id = ?", (workflow_id,)
                ).fetchone()
                if cur is None:
                    raise NotFoundError(workflow_id)
                if cur["state"] != "DEAD_LETTERED":
                    raise InvalidTransitionError("Only DEAD_LETTERED workflows can be replayed.")
                next_version = int(cur["version"]) + 1
                self.conn.execute(
                    "UPDATE workflows SET state = 'APPROVED', version = ?, attempts = 0, "
                    "next_retry_at = NULL, last_error = NULL, updated_at = ? WHERE id = ?",
                    (next_version, now, workflow_id),
                )
                self.conn.execute(
                    "INSERT INTO audit_events (workflow_id, trace_id, actor, role, action, from_state, to_state, detail, created_at) "
                    "VALUES (?, ?, ?, ?, 'replay', 'DEAD_LETTERED', 'APPROVED', 'manual_dlq_replay', ?)",
                    (workflow_id, trace_id, actor, role, now),
                )
                self.conn.execute(
                    "INSERT INTO outbox (workflow_id, event_type, payload_json, dispatched, created_at) "
                    "VALUES (?, 'workflow.replayed', ?, 0, ?)",
                    (
                        workflow_id,
                        json.dumps(
                            {
                                "actor": actor,
                                "role": role,
                                "state": "APPROVED",
                                "version": next_version,
                            }
                        ),
                        now,
                    ),
                )
                row = self.conn.execute("SELECT * FROM workflows WHERE id = ?", (workflow_id,)).fetchone()
                self.conn.execute("COMMIT")
            except Exception:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            return self._row_to_dict(row)

    def list_outbox_after(self, after_id: int = 0, limit: int = 100) -> List[Dict[str, Any]]:
        """Read-only ordered outbox polling using durable monotonic event IDs."""
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM outbox WHERE id > ? ORDER BY id ASC LIMIT ?",
                (max(0, int(after_id)), max(1, min(500, int(limit)))),
            ).fetchall()
            return [self._outbox_row_to_dict(r) for r in rows]

    def list_breakers(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM circuit_breakers ORDER BY target_service"
            ).fetchall()
            return [dict(r) for r in rows]

    def list_audit(self, limit: int = 40) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM audit_events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def metrics(self) -> Dict[str, Any]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT state, COUNT(*) AS n FROM workflows GROUP BY state"
            ).fetchall()
            counts = {str(r["state"]): int(r["n"]) for r in rows}
            outbox_pending = self.conn.execute(
                "SELECT COUNT(*) AS n FROM outbox WHERE dispatched = 0"
            ).fetchone()["n"]
            total_audit = self.conn.execute(
                "SELECT COUNT(*) AS n FROM audit_events"
            ).fetchone()["n"]
            return {
                "total_workflows": sum(counts.values()),
                "by_state": counts,
                "outbox_pending": int(outbox_pending),
                "audit_events": int(total_audit),
                "circuit_breakers": self.list_breakers(),
            }
