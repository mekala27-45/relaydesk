"""Exercise real file locks, transactional failure and recovery without a server."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest

from backend.app.store import ConflictError, InvalidTransitionError, WorkflowStore


REQUEST = dict(
    idempotency_key="refresh-north",
    title="Refresh regional inventory",
    target_service="inventory",
    payload={"regions": ["north"], "revision": 4},
    requested_by="sam",
    role="requester",
    shard=3,
)


def decide(store, workflow_id, approve=True, actor="mina"):
    return store.transition_approval(
        workflow_id=workflow_id, expected_version=1, approve=approve,
        actor=actor, role="approver",
    )


class TestDurability(unittest.TestCase):
    def test_independent_connections_create_then_race_opposite_decisions(self):
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            path = Path(tmp) / "queue.db"
            stores = [stack.enter_context(closing(WorkflowStore(path))) for _ in range(8)]
            gate = threading.Barrier(len(stores), timeout=10)

            def submit(store):
                gate.wait()
                return store.create_workflow(**REQUEST)

            def race(i):
                gate.wait()
                try:
                    return decide(stores[i], wid, bool(i % 2), f"reviewer-{i}")
                except (ConflictError, InvalidTransitionError):
                    return None

            with ThreadPoolExecutor(len(stores)) as pool:
                results = list(pool.map(submit, stores))
                ids = {wf["id"] for wf, created in results}
                self.assertEqual(len(ids), 1)
                self.assertEqual(sum(created for wf, created in results), 1)
                wid = ids.pop()
                decisions = list(pool.map(race, range(len(stores))))
            winners = [d for d in decisions if d]
            self.assertEqual(len(winners), 1)
            for store in stores:
                self.assertEqual(store.get_workflow(wid), winners[0])
                self.assertEqual(store.metrics()["audit_events"], 2)
                events = store.list_outbox_after()
                self.assertEqual([e["event_type"] for e in events],
                                 ["workflow.created", "workflow." + winners[0]["state"].lower()])

    def test_outbox_write_failure_rolls_back_the_decision_and_audit(self):
        with closing(WorkflowStore()) as store:
            wf, _ = store.create_workflow(**REQUEST)
            store.conn.execute("""
                CREATE TEMP TRIGGER interrupt_write BEFORE INSERT ON outbox
                BEGIN SELECT RAISE(ABORT, 'simulated outbox failure'); END
            """)
            with self.assertRaisesRegex(sqlite3.IntegrityError, "outbox failure"):
                decide(store, wf["id"])
            self.assertEqual(store.get_workflow(wf["id"]), wf)
            self.assertEqual(len(store.list_audit()), 1)
            self.assertEqual(len(store.list_outbox_after()), 1)
            store.conn.execute("DROP TRIGGER interrupt_write")
            self.assertEqual(decide(store, wf["id"])["version"], 2)

    def test_restart_respects_open_breaker_and_replay_does_not_reset_it(self):
        now = 100.0
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "state.sqlite"
            with closing(WorkflowStore(path, clock=lambda: now)) as store:
                wf, _ = store.create_workflow(**REQUEST)
                decide(store, wf["id"])
                args = dict(workflow_id=wf["id"], actor="pat", role="admin")
                for _ in range(3):
                    wf = store.record_dispatch_attempt(**args, simulate_failure=True, retry_delay_ms=100)
                    now += 1
                self.assertEqual(wf["state"], "DEAD_LETTERED")
                cursor = store.list_outbox_after()[-1]["id"]
                store.replay_dead_letter(**args)
            with closing(WorkflowStore(path, clock=lambda: now)) as store:
                now = 116.999
                with self.assertRaises(InvalidTransitionError):
                    store.record_dispatch_attempt(**args, simulate_failure=False, retry_delay_ms=100)
                now = 117.0
                delivered = store.record_dispatch_attempt(**args, simulate_failure=False, retry_delay_ms=100)
                self.assertEqual(delivered["state"], "SUCCEEDED")
                self.assertEqual(delivered["attempts"], 1)
                self.assertEqual(store.list_breakers()[0]["state"], "CLOSED")
                self.assertEqual([e["event_type"] for e in store.list_outbox_after(cursor)],
                                 ["workflow.replayed", "workflow.succeeded"])

    def test_stale_plan_cannot_dispatch_a_newer_version(self):
        with closing(WorkflowStore()) as store:
            wf, _ = store.create_workflow(**REQUEST)
            decide(store, wf["id"])
            with self.assertRaises(InvalidTransitionError):
                store.record_dispatch_attempt(
                    workflow_id=wf["id"], actor="pat", role="admin",
                    simulate_failure=False, retry_delay_ms=0, expected_version=1,
                )
            self.assertEqual(store.get_workflow(wf["id"])["attempts"], 0)
