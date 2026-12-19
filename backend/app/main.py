"""FastAPI application for RelayDesk with signed decisions and replayable workflow events."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Literal, Optional

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .planner import plan_retry
from .security import (
    generate_ephemeral_secret,
    has_permission,
    mint_decision_token,
    verify_decision_token,
)
from .store import (
    ConflictError,
    IdempotencyConflictError,
    InvalidTransitionError,
    NotFoundError,
    WorkflowStore,
)


class CreateWorkflowRequest(BaseModel):
    idempotency_key: str = Field(..., min_length=3, max_length=128, pattern=r"^[a-zA-Z0-9._:/-]+$")
    title: str = Field(..., min_length=3, max_length=160)
    target_service: str = Field(..., min_length=2, max_length=64)
    payload: Dict[str, Any] = Field(default_factory=dict)
    max_attempts: int = Field(default=3, ge=1, le=10)


class DecisionRequest(BaseModel):
    expected_version: int = Field(..., ge=1)
    approval_token: Optional[str] = Field(default=None, max_length=4096)
    detail: str = Field(default="", max_length=300)


class DispatchRequest(BaseModel):
    simulate_failure: bool = False
    base_ms: int = Field(default=100, ge=1, le=60000)
    cap_ms: int = Field(default=10000, ge=1, le=120000)


class TokenRequest(BaseModel):
    workflow_id: str
    action: Literal["approve", "reject"]
    ttl_seconds: int = Field(default=900, ge=30, le=86400)


def create_app(
    db_path: Optional[str | Path] = None,
    *,
    secret: Optional[str] = None,
    clock: Optional[Callable[[], float]] = None,
    sse_poll_interval: float = 0.25,
) -> FastAPI:
    resolved_db = db_path or os.environ.get("RELAYDESK_DB", ":memory:")
    now_fn = clock or time.time
    env_secret = secret or os.environ.get("RELAYDESK_SECRET")
    ephemeral_secret = not bool(env_secret)
    signing_secret = env_secret if env_secret else generate_ephemeral_secret()
    store = WorkflowStore(resolved_db, clock=now_fn)

    app = FastAPI(title="relaydesk (local demo)", version="1.0.0")
    app.state.store = store
    app.state.ephemeral_secret = ephemeral_secret
    app.state.clock = now_fn

    def _require_identity_and_perm(
        x_actor: Optional[str],
        x_role: Optional[str],
        permission: str,
    ) -> tuple[str, str]:
        actor = (x_actor or "").strip()
        role = (x_role or "").lower().strip()
        if not actor or not role:
            raise HTTPException(
                status_code=401,
                detail="Explicit X-Actor and X-Role headers are required for write operations.",
            )
        if len(actor) > 128 or not actor.isascii():
            raise HTTPException(status_code=400, detail="Use a short ASCII actor name.")
        if not has_permission(role, permission):
            raise HTTPException(
                status_code=403,
                detail=f"Role '{role}' lacks permission '{permission}'.",
            )
        return actor, role

    def _require_valid_decision_token(
        token: Optional[str],
        *,
        workflow_id: str,
        expected_version: int,
        expected_action: str,
        actor: str,
        role: str,
    ) -> None:
        if token is None or not token.strip():
            raise HTTPException(
                status_code=401,
                detail=f"Valid '{expected_action}' decision token is required.",
            )
        try:
            verify_decision_token(
                token,
                secret=signing_secret,
                expected_workflow_id=workflow_id,
                expected_version=expected_version,
                expected_action=expected_action,
                expected_actor=actor,
                expected_role=role,
                clock=now_fn,
            )
        except ValueError as exc:
            raise HTTPException(status_code=401, detail=str(exc))

    @app.get("/api/health")
    def health() -> Dict[str, Any]:
        return {
            "status": "ok",
            "service": "relaydesk",
            "mode": "local-demo",
            "ephemeral_secret": ephemeral_secret,
        }

    @app.get("/api/metrics")
    def metrics() -> Dict[str, Any]:
        return store.metrics()

    @app.get("/api/audit")
    def audit(limit: int = Query(default=40, ge=1, le=200)) -> List[Dict[str, Any]]:
        return store.list_audit(limit=limit)

    @app.get("/api/outbox")
    def list_outbox(
        after_id: int = Query(default=0, ge=0, le=2**63 - 1),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> Dict[str, Any]:
        events = store.list_outbox_after(after_id=after_id, limit=limit)
        next_after = events[-1]["id"] if events else after_id
        return {"events": events, "after_id": after_id, "next_after_id": next_after}

    @app.get("/api/breakers")
    def breakers() -> List[Dict[str, Any]]:
        return store.list_breakers()

    @app.get("/api/workflows")
    def list_workflows(
        state: Optional[str] = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> List[Dict[str, Any]]:
        return store.list_workflows(state=state, limit=limit)

    @app.get("/api/workflows/{workflow_id}")
    def get_workflow(workflow_id: str) -> Dict[str, Any]:
        try:
            return store.get_workflow(workflow_id)
        except NotFoundError:
            raise HTTPException(status_code=404, detail="Workflow not found.")

    @app.post("/api/workflows", status_code=201)
    def create_workflow(
        body: CreateWorkflowRequest,
        x_actor: Optional[str] = Header(default=None),
        x_role: Optional[str] = Header(default=None),
    ) -> Dict[str, Any]:
        actor, role = _require_identity_and_perm(x_actor, x_role, "workflow:create")
        plan = plan_retry(body.idempotency_key, 0, base_ms=100, cap_ms=10000, shards=8)
        try:
            wf, created = store.create_workflow(
                idempotency_key=body.idempotency_key,
                title=body.title,
                target_service=body.target_service,
                payload=body.payload,
                requested_by=actor,
                role=role,
                shard=int(plan["shard"]),
                max_attempts=body.max_attempts,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return {"workflow": wf, "created": created, "planner": plan}

    @app.post("/api/tokens")
    def issue_token(
        body: TokenRequest,
        x_actor: Optional[str] = Header(default=None),
        x_role: Optional[str] = Header(default=None),
    ) -> Dict[str, Any]:
        required_perm = f"workflow:{body.action}"
        actor, role = _require_identity_and_perm(x_actor, x_role, required_perm)
        try:
            wf = store.get_workflow(body.workflow_id)
        except NotFoundError:
            raise HTTPException(status_code=404, detail="Workflow not found.")
        token = mint_decision_token(
            wf["id"],
            int(wf["version"]),
            body.action,
            actor=actor,
            role=role,
            secret=signing_secret,
            ttl_seconds=body.ttl_seconds,
            clock=now_fn,
        )
        return {
            "workflow_id": wf["id"],
            "version": wf["version"],
            "action": body.action,
            "actor": actor,
            "role": role,
            "token": token,
        }

    @app.post("/api/workflows/{workflow_id}/approve")
    def approve_workflow(
        workflow_id: str,
        body: DecisionRequest,
        x_actor: Optional[str] = Header(default=None),
        x_role: Optional[str] = Header(default=None),
    ) -> Dict[str, Any]:
        actor, role = _require_identity_and_perm(x_actor, x_role, "workflow:approve")
        _require_valid_decision_token(
            body.approval_token,
            workflow_id=workflow_id,
            expected_version=body.expected_version,
            expected_action="approve",
            actor=actor,
            role=role,
        )
        try:
            return store.transition_approval(
                workflow_id=workflow_id,
                expected_version=body.expected_version,
                approve=True,
                actor=actor,
                role=role,
                detail=body.detail,
            )
        except NotFoundError:
            raise HTTPException(status_code=404, detail="Workflow not found.")
        except (ConflictError, InvalidTransitionError) as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.post("/api/workflows/{workflow_id}/reject")
    def reject_workflow(
        workflow_id: str,
        body: DecisionRequest,
        x_actor: Optional[str] = Header(default=None),
        x_role: Optional[str] = Header(default=None),
    ) -> Dict[str, Any]:
        actor, role = _require_identity_and_perm(x_actor, x_role, "workflow:reject")
        _require_valid_decision_token(
            body.approval_token,
            workflow_id=workflow_id,
            expected_version=body.expected_version,
            expected_action="reject",
            actor=actor,
            role=role,
        )
        try:
            return store.transition_approval(
                workflow_id=workflow_id,
                expected_version=body.expected_version,
                approve=False,
                actor=actor,
                role=role,
                detail=body.detail,
            )
        except NotFoundError:
            raise HTTPException(status_code=404, detail="Workflow not found.")
        except (ConflictError, InvalidTransitionError) as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.post("/api/workflows/{workflow_id}/dispatch")
    def dispatch_workflow(
        workflow_id: str,
        body: DispatchRequest,
        x_actor: Optional[str] = Header(default=None),
        x_role: Optional[str] = Header(default=None),
    ) -> Dict[str, Any]:
        actor, role = _require_identity_and_perm(x_actor, x_role, "workflow:dispatch")
        try:
            current = store.get_workflow(workflow_id)
        except NotFoundError:
            raise HTTPException(status_code=404, detail="Workflow not found.")

        plan = plan_retry(
            current["idempotency_key"],
            int(current["attempts"]),
            base_ms=body.base_ms,
            cap_ms=body.cap_ms,
            shards=8,
        )
        try:
            wf = store.record_dispatch_attempt(
                workflow_id=workflow_id,
                actor=actor,
                role=role,
                simulate_failure=body.simulate_failure,
                retry_delay_ms=int(plan["delay_ms"]),
                expected_version=current["version"],
            )
        except InvalidTransitionError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return {"workflow": wf, "planner": plan}

    @app.post("/api/workflows/{workflow_id}/replay")
    def replay_workflow(
        workflow_id: str,
        x_actor: Optional[str] = Header(default=None),
        x_role: Optional[str] = Header(default=None),
    ) -> Dict[str, Any]:
        actor, role = _require_identity_and_perm(x_actor, x_role, "workflow:replay")
        try:
            return store.replay_dead_letter(workflow_id=workflow_id, actor=actor, role=role)
        except NotFoundError:
            raise HTTPException(status_code=404, detail="Workflow not found.")
        except InvalidTransitionError as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.get("/api/events")
    async def sse_events(
        last_event_id: Optional[str] = Header(default=None, alias="Last-Event-ID"),
        after_id: int = Query(default=0, ge=0, le=2**63 - 1),
        once: bool = Query(default=False),
    ) -> StreamingResponse:
        cursor = after_id
        if last_event_id:
            raw = last_event_id.strip()
            if not (raw.isascii() and raw.isdecimal() and len(raw) <= 19 and int(raw) < 2**63):
                raise HTTPException(status_code=400, detail="Invalid event cursor.")
            cursor = int(raw)

        async def gen():
            nonlocal cursor
            yield f"id: {cursor}\nevent: connected\ndata: {json.dumps({'cursor': cursor})}\n\n"
            while True:
                rows = await asyncio.to_thread(store.list_outbox_after, after_id=cursor, limit=100)
                for ev in rows:
                    cursor = int(ev["id"])
                    yield (
                        f"id: {cursor}\n"
                        f"event: {ev['event_type']}\n"
                        f"data: {json.dumps(ev)}\n\n"
                    )
                if once:
                    break
                if not rows:
                    yield ": keepalive\n\n"
                await asyncio.sleep(sse_poll_interval)

        return StreamingResponse(gen(), media_type="text/event-stream")

    web_dir = Path(__file__).resolve().parents[2] / "web" / "public"
    if web_dir.is_dir():
        app.mount("/static", StaticFiles(directory=str(web_dir)), name="static")

        @app.get("/")
        def index() -> FileResponse:
            return FileResponse(str(web_dir / "index.html"))

    return app


app = create_app()
