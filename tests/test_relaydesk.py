from concurrent.futures import ThreadPoolExecutor
import os
import secrets
import tempfile
import threading
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

from backend.app.main import create_app
from backend.app.planner import plan_retry
from backend.app.security import mint_decision_token, verify_decision_token, verify_signature, sign_payload
from backend.app.store import IdempotencyConflictError, WorkflowStore


class FakeClock:
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


class TestRelayDesk(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "test.db"
        self.clock = FakeClock()
        self.secret = secrets.token_hex(32)
        self.app = create_app(db_path=self.db_path, secret=self.secret, clock=self.clock)
        self.client = TestClient(self.app)

    def tearDown(self):
        self.client.close()
        self.app.state.store.close()
        self.tmp.cleanup()

    def _mint(self, wf_id: str, action: str, actor: str = "lead", role: str = "approver") -> str:
        res = self.client.post(
            "/api/tokens",
            json={"workflow_id": wf_id, "action": action},
            headers={"X-Actor": actor, "X-Role": role},
        )
        self.assertEqual(res.status_code, 200)
        return res.json()["token"]

    def test_missing_or_empty_token_rejected_on_approve_and_reject(self):
        wf = self.client.post(
            "/api/workflows",
            json={"idempotency_key": "tok-req-1", "title": "Deploy", "target_service": "api"},
            headers={"X-Actor": "ops", "X-Role": "admin"},
        ).json()["workflow"]

        for endpoint in ("approve", "reject"):
            # Omitted token
            r1 = self.client.post(
                f"/api/workflows/{wf['id']}/{endpoint}",
                json={"expected_version": 1},
                headers={"X-Actor": "lead", "X-Role": "approver"},
            )
            self.assertEqual(r1.status_code, 401)
            # Empty string token
            r2 = self.client.post(
                f"/api/workflows/{wf['id']}/{endpoint}",
                json={"expected_version": 1, "approval_token": ""},
                headers={"X-Actor": "lead", "X-Role": "approver"},
            )
            self.assertEqual(r2.status_code, 401)
            # Whitespace token
            r3 = self.client.post(
                f"/api/workflows/{wf['id']}/{endpoint}",
                json={"expected_version": 1, "approval_token": "   "},
                headers={"X-Actor": "lead", "X-Role": "approver"},
            )
            self.assertEqual(r3.status_code, 401)

    def test_action_bound_token_prevents_cross_action_actor_role_version_workflow_reuse(self):
        tok = mint_decision_token(
            "wf-1", 2, "approve", "alice", "approver", secret=self.secret, ttl_seconds=60, clock=self.clock
        )
        claims = verify_decision_token(
            tok,
            secret=self.secret,
            expected_workflow_id="wf-1",
            expected_version=2,
            expected_action="approve",
            expected_actor="alice",
            expected_role="approver",
            clock=self.clock,
        )
        self.assertEqual(claims["action"], "approve")

        for kwargs, err_part in [
            ({"expected_action": "reject"}, "action_mismatch"),
            ({"expected_actor": "bob"}, "actor_mismatch"),
            ({"expected_role": "admin"}, "role_mismatch"),
            ({"expected_version": 1}, "version_mismatch"),
            ({"expected_workflow_id": "wf-2"}, "workflow_mismatch"),
        ]:
            params = {
                "secret": self.secret,
                "expected_workflow_id": "wf-1",
                "expected_version": 2,
                "expected_action": "approve",
                "expected_actor": "alice",
                "expected_role": "approver",
                "clock": self.clock,
            }
            params.update(kwargs)
            with self.assertRaisesRegex(ValueError, err_part):
                verify_decision_token(tok, **params)

        self.clock.advance(60.0)
        with self.assertRaisesRegex(ValueError, "token_expired"):
            verify_decision_token(
                tok,
                secret=self.secret,
                expected_workflow_id="wf-1",
                expected_version=2,
                expected_action="approve",
                expected_actor="alice",
                expected_role="approver",
                clock=self.clock,
            )

        sig = sign_payload(b"event", secret=self.secret)
        self.assertTrue(verify_signature(b"event", sig, secret=self.secret))
        self.assertFalse(verify_signature(b"tampered", sig, secret=self.secret))

    def test_cross_action_token_rejected_over_http(self):
        wf = self.client.post(
            "/api/workflows",
            json={"idempotency_key": "xact-1", "title": "Risky op", "target_service": "db"},
            headers={"X-Actor": "ops", "X-Role": "admin"},
        ).json()["workflow"]

        approve_tok = self._mint(wf["id"], "approve")
        reject_tok = self._mint(wf["id"], "reject")

        r1 = self.client.post(
            f"/api/workflows/{wf['id']}/reject",
            json={"expected_version": 1, "approval_token": approve_tok},
            headers={"X-Actor": "lead", "X-Role": "approver"},
        )
        self.assertEqual(r1.status_code, 401)
        self.assertIn("action_mismatch", r1.json()["detail"])

        r2 = self.client.post(
            f"/api/workflows/{wf['id']}/approve",
            json={"expected_version": 1, "approval_token": reject_tok},
            headers={"X-Actor": "lead", "X-Role": "approver"},
        )
        self.assertEqual(r2.status_code, 401)
        self.assertIn("action_mismatch", r2.json()["detail"])

        # Valid matching token succeeds.
        r3 = self.client.post(
            f"/api/workflows/{wf['id']}/reject",
            json={"expected_version": 1, "approval_token": reject_tok, "detail": "denied"},
            headers={"X-Actor": "lead", "X-Role": "approver"},
        )
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.json()["state"], "REJECTED")

    def test_cross_connection_atomic_idempotency_and_fresh_reader_resume(self):
        writer_db = Path(self.tmp.name) / "resume.db"
        s1 = WorkflowStore(writer_db, clock=self.clock)
        s2 = WorkflowStore(writer_db, clock=self.clock)
        try:
            def call_store(store: WorkflowStore):
                return store.create_workflow(
                    idempotency_key="xconn-1",
                    title="Atomic deploy",
                    target_service="orders",
                    payload={"rev": 1},
                    requested_by="alice",
                    role="requester",
                    shard=0,
                )

            with ThreadPoolExecutor(max_workers=2) as pool:
                r1, r2 = list(pool.map(call_store, [s1, s2]))
            self.assertEqual(r1[0]["id"], r2[0]["id"])
            self.assertEqual(sorted([r1[1], r2[1]]), [False, True])

            with self.assertRaises(IdempotencyConflictError):
                s2.create_workflow(
                    idempotency_key="xconn-1",
                    title="Atomic deploy",
                    target_service="orders",
                    payload={"rev": 2},
                    requested_by="alice",
                    role="requester",
                    shard=0,
                )

            # Produce second durable outbox event on writer, then close BOTH writers.
            s1.transition_approval(
                workflow_id=r1[0]["id"],
                expected_version=1,
                approve=True,
                actor="lead",
                role="approver",
                detail="ok",
            )
        finally:
            s1.close()
            s2.close()

        # Open a brand-new SQLite connection after writer closure and resume polling from ID 1.
        fresh_reader = WorkflowStore(writer_db, clock=self.clock)
        try:
            all_events = fresh_reader.list_outbox_after(after_id=0)
            self.assertEqual([e["event_type"] for e in all_events], ["workflow.created", "workflow.approved"])
            resumed = fresh_reader.list_outbox_after(after_id=all_events[0]["id"])
            self.assertEqual([e["event_type"] for e in resumed], ["workflow.approved"])
        finally:
            fresh_reader.close()

    def test_exact_retry_cooldown_enforced_with_injectable_clock(self):
        wf = self.client.post(
            "/api/workflows",
            json={"idempotency_key": "cd-1", "title": "Retry job", "target_service": "flaky", "max_attempts": 3},
            headers={"X-Actor": "ops", "X-Role": "admin"},
        ).json()["workflow"]
        tok = self._mint(wf["id"], "approve")
        self.client.post(
            f"/api/workflows/{wf['id']}/approve",
            json={"expected_version": 1, "approval_token": tok},
            headers={"X-Actor": "lead", "X-Role": "approver"},
        )

        fail = self.client.post(
            f"/api/workflows/{wf['id']}/dispatch",
            json={"simulate_failure": True, "base_ms": 2000, "cap_ms": 2000},
            headers={"X-Actor": "worker", "X-Role": "admin"},
        )
        self.assertEqual(fail.status_code, 200)
        next_retry_at = float(fail.json()["workflow"]["next_retry_at"])
        remaining = next_retry_at - self.clock()
        if remaining > 0.001:
            self.assertEqual(
                self.client.post(
                    f"/api/workflows/{wf['id']}/dispatch",
                    json={"simulate_failure": False},
                    headers={"X-Actor": "worker", "X-Role": "admin"},
                ).status_code,
                409,
            )
            self.clock.advance(remaining - 0.001)
            self.assertEqual(
                self.client.post(
                    f"/api/workflows/{wf['id']}/dispatch",
                    json={"simulate_failure": False},
                    headers={"X-Actor": "worker", "X-Role": "admin"},
                ).status_code,
                409,
            )
            self.clock.advance(0.001)

        ok = self.client.post(
            f"/api/workflows/{wf['id']}/dispatch",
            json={"simulate_failure": False},
            headers={"X-Actor": "worker", "X-Role": "admin"},
        )
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(ok.json()["workflow"]["state"], "SUCCEEDED")

    def test_dlq_replay_and_sse_last_event_id_resume(self):
        wf = self.client.post(
            "/api/workflows",
            json={"idempotency_key": "rep-1", "title": "Replay test", "target_service": "svc", "max_attempts": 1},
            headers={"X-Actor": "ops", "X-Role": "admin"},
        ).json()["workflow"]
        tok = self._mint(wf["id"], "approve")
        self.client.post(
            f"/api/workflows/{wf['id']}/approve",
            json={"expected_version": 1, "approval_token": tok},
            headers={"X-Actor": "lead", "X-Role": "approver"},
        )
        self.client.post(
            f"/api/workflows/{wf['id']}/dispatch",
            json={"simulate_failure": True},
            headers={"X-Actor": "worker", "X-Role": "admin"},
        )
        rep = self.client.post(
            f"/api/workflows/{wf['id']}/replay",
            headers={"X-Actor": "ops", "X-Role": "admin"},
        )
        self.assertEqual(rep.status_code, 200)
        events = self.client.get("/api/outbox?after_id=0").json()["events"]
        self.assertEqual(
            [e["event_type"] for e in events],
            ["workflow.created", "workflow.approved", "workflow.dead_lettered", "workflow.replayed"],
        )
        self.assertTrue(all(e["dispatched"] is False for e in events))

        sse = self.client.get("/api/events?once=true", headers={"Last-Event-ID": str(events[2]["id"])})
        self.assertIn("event: workflow.replayed", sse.text)
        self.assertNotIn("event: workflow.created", sse.text)

    def test_concurrent_race_with_distinct_pre_minted_tokens(self):
        wf = self.client.post(
            "/api/workflows",
            json={"idempotency_key": "race-1", "title": "Hotfix", "target_service": "payments"},
            headers={"X-Actor": "ops", "X-Role": "admin"},
        ).json()["workflow"]
        n = 20
        items = [(f"approver-{i}", self._mint(wf["id"], "approve", actor=f"approver-{i}")) for i in range(n)]
        barrier = threading.Barrier(n)

        def call_approve(item: tuple[str, str]) -> int:
            actor, token = item
            barrier.wait(timeout=10.0)
            return self.client.post(
                f"/api/workflows/{wf['id']}/approve",
                json={"expected_version": 1, "approval_token": token, "detail": f"t-{actor}"},
                headers={"X-Actor": actor, "X-Role": "approver"},
            ).status_code

        with ThreadPoolExecutor(max_workers=n) as pool:
            codes = list(pool.map(call_approve, items))
        self.assertEqual(codes.count(200), 1)
        self.assertEqual(codes.count(409), n - 1)

    def test_both_planners_produce_identical_output(self):
        old = os.environ.get("RELAYDESK_ENGINE_BIN")
        try:
            os.environ.pop("RELAYDESK_ENGINE_BIN", None)
            p_cpp = plan_retry("parity-key-42", 3, base_ms=100, cap_ms=5000, shards=8)
            os.environ["RELAYDESK_ENGINE_BIN"] = "/nonexistent/retry_engine"
            p_py = plan_retry("parity-key-42", 3, base_ms=100, cap_ms=5000, shards=8)
        finally:
            if old is None:
                os.environ.pop("RELAYDESK_ENGINE_BIN", None)
            else:
                os.environ["RELAYDESK_ENGINE_BIN"] = old

        if p_cpp["engine"] != "cpp20":
            self.skipTest("Compile the C++ planner to check parity")
        self.assertEqual(p_py["engine"], "python-fallback")
        self.assertEqual(p_cpp["shard"], p_py["shard"])
        self.assertEqual(p_cpp["hash"], p_py["hash"])
        self.assertEqual(p_cpp["delay_ms"], p_py["delay_ms"])

    def test_console_escapes_text(self):
        js = Path(__file__).resolve().parents[1].joinpath("web/public/app.js").read_text(encoding="utf-8")
        self.assertNotIn("innerHTML", js)


    def test_write_roles_and_idempotency(self):
        data = {"idempotency_key": "demo-4", "title": "Refresh", "target_service": "feed"}
        def submit(**headers):
            return self.client.post("/api/workflows", json=data, headers=headers)

        self.assertEqual(submit().status_code, 401)
        self.assertEqual(submit(**{"X-Actor": "ren", "X-Role": "approver"}).status_code, 403)
        for created in (True, False):
            result = submit(**{"X-Actor": "ren", "X-Role": "requester"})
            self.assertEqual(result.json()["created"], created)
        self.assertEqual(submit(**{"X-Actor": "sam", "X-Role": "requester"}).status_code, 409)
        self.assertEqual(len(self.app.state.store.list_outbox_after()), 1)

    def test_bad_resume_cursors(self):
        for value in ("-1", "9" * 20, "NaN"):
            response = self.client.get("/api/events?once=true", headers={"Last-Event-ID": value})
            self.assertEqual(response.status_code, 400)


if __name__ == "__main__":
    unittest.main()
