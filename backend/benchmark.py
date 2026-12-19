"""End-to-end benchmark: 120 signed lifecycles + 50-actor barrier-synchronized approval race."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import math
import secrets
import tempfile
import threading
import time
from pathlib import Path

from fastapi.testclient import TestClient

from backend.app.main import create_app


def _pct(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(math.ceil((pct / 100.0) * len(s))) - 1))
    return round(s[idx], 3)


def run_benchmark(n_workflows: int = 120, race_threads: int = 50) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "bench.db"
        app = create_app(db_path=db, secret=secrets.token_hex(32))
        client = TestClient(app)

        latencies_ms: list[float] = []
        t0 = time.perf_counter()
        last_engine = "unknown"
        for i in range(n_workflows):
            step_t0 = time.perf_counter()
            r1 = client.post(
                "/api/workflows",
                json={
                    "idempotency_key": f"bench-key-{i}",
                    "title": f"Deploy service {i}",
                    "target_service": "billing-api",
                    "payload": {"seq": i},
                },
                headers={"X-Role": "admin", "X-Actor": "bench-admin"},
            )
            body1 = r1.json()
            wf = body1["workflow"]
            last_engine = body1["planner"]["engine"]
            tok = client.post(
                "/api/tokens",
                json={"workflow_id": wf["id"], "action": "approve"},
                headers={"X-Role": "approver", "X-Actor": "bench-lead"},
            ).json()["token"]
            r2 = client.post(
                f"/api/workflows/{wf['id']}/approve",
                json={"expected_version": wf["version"], "detail": "ok", "approval_token": tok},
                headers={"X-Role": "approver", "X-Actor": "bench-lead"},
            )
            r3 = client.post(
                f"/api/workflows/{wf['id']}/dispatch",
                json={"simulate_failure": False},
                headers={"X-Role": "admin", "X-Actor": "bench-worker"},
            )
            assert r1.status_code == 201 and r2.status_code == 200 and r3.status_code == 200
            latencies_ms.append((time.perf_counter() - step_t0) * 1000.0)
        seq_elapsed_ms = (time.perf_counter() - t0) * 1000.0

        # Create race workflow at version 1 and pre-mint 50 distinct valid approve tokens.
        race_wf = client.post(
            "/api/workflows",
            json={
                "idempotency_key": "race-single-approve",
                "title": "Prod DB migration",
                "target_service": "core-db",
                "payload": {},
            },
            headers={"X-Role": "admin", "X-Actor": "requester"},
        ).json()["workflow"]
        assert race_wf["version"] == 1

        race_tokens: list[tuple[str, str]] = []
        for idx in range(race_threads):
            actor = f"approver-{idx}"
            tok_res = client.post(
                "/api/tokens",
                json={"workflow_id": race_wf["id"], "action": "approve"},
                headers={"X-Role": "approver", "X-Actor": actor},
            )
            assert tok_res.status_code == 200 and tok_res.json()["version"] == 1
            race_tokens.append((actor, tok_res.json()["token"]))

        barrier = threading.Barrier(race_threads)

        def attempt_approve(item: tuple[str, str]) -> int:
            actor, token = item
            barrier.wait(timeout=10.0)
            res = client.post(
                f"/api/workflows/{race_wf['id']}/approve",
                json={"expected_version": 1, "detail": f"race-{actor}", "approval_token": token},
                headers={"X-Role": "approver", "X-Actor": actor},
            )
            return res.status_code

        with ThreadPoolExecutor(max_workers=race_threads) as pool:
            statuses = list(pool.map(attempt_approve, race_tokens))

        outbox_count = app.state.store.metrics()["outbox_pending"]
        assert outbox_count == 3 * n_workflows + 2
        assert len({token for _, token in race_tokens}) == race_threads
        wins = statuses.count(200)
        conflicts = statuses.count(409)
        unauthorized = statuses.count(401)
        assert wins == 1 and conflicts == race_threads - 1 and unauthorized == 0
        client.close()
        app.state.store.close()

    return {
        "workflows_completed": n_workflows,
        "full_lifecycle_elapsed_ms": round(seq_elapsed_ms, 2),
        "workflows_per_sec": round(n_workflows / (seq_elapsed_ms / 1000.0), 1),
        "lifecycle_latency_ms": {
            "p50": _pct(latencies_ms, 50),
            "p95": _pct(latencies_ms, 95),
            "p99": _pct(latencies_ms, 99),
        },
        "race_threads": race_threads,
        "race_distinct_actors": len(race_tokens),
        "race_pre_minted_version": 1,
        "race_winners_200": wins,
        "race_conflicts_409": conflicts,
        "race_unauthorized_401": unauthorized,
        "outbox_events_recorded": outbox_count,
        "engine_used": last_engine,
    }


if __name__ == "__main__":
    print(json.dumps(run_benchmark(), indent=2))
