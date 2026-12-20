from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

from backend.app.store import WorkflowStore
from backend.delivery import DeliveryError, open_worker
from checks.recovery import run, seed


def backup(source, dest):
    with closing(sqlite3.connect(source)) as live, closing(sqlite3.connect(dest)) as snapshot:
        live.backup(snapshot)


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source = self.root / "work.db"
        self.sink = self.root / "read.db"
        self.now = 20
        seed(self.source)

    def worker(self):
        return self.enterContext(open_worker(
            self.source, self.sink, clock=lambda: self.now, lease_seconds=5,
        ))

    def race(self, callables):
        barrier = Barrier(len(callables))

        def start(fn):
            with open_worker(self.source, self.sink, clock=lambda: self.now) as w:
                barrier.wait(timeout=10)
                return fn(w)

        with ThreadPoolExecutor(max_workers=len(callables)) as pool:
            return list(pool.map(start, callables))

    def test_cli_is_bounded_and_restarts(self):
        def invoke(*options):
            return subprocess.run(
                [sys.executable, "-m", "backend.delivery", str(self.source), str(self.sink), *options],
                text=True, capture_output=True, timeout=15,
            )
        self.assertNotEqual(invoke("--limit", "0").returncode, 0)
        self.assertFalse(self.sink.exists())
        first = invoke("--limit", "3")
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertEqual(json.loads(first.stdout)["pending"], 7)
        self.assertEqual(json.loads(invoke().stdout)["acknowledged"], 7)
        self.assertFalse(any(json.loads(invoke().stdout).values()))

    def test_only_one_connection_claims_the_head(self):
        claims = [c for c in self.race([lambda w: w.claim()] * 8) if c]
        self.assertEqual([c.event.id for c in claims], [1])
        self.assertIsNone(self.worker().claim())

    def test_stale_worker_cannot_advance_the_queue(self):
        a, b = self.worker(), self.worker()
        first = a.claim()
        self.now += 5
        second = b.claim()
        self.assertEqual(first.event, second.event)
        self.assertNotEqual(first.token, second.token)
        self.assertEqual(a.receive(first.event), "applied")
        self.assertFalse(a.acknowledge(first))
        self.assertIsNone(a.claim())
        self.assertEqual(b.receive(second.event), "duplicate")
        self.assertTrue(b.acknowledge(second))
        third = b.claim()
        self.assertEqual(third.event.id, 2)
        self.assertFalse(a.acknowledge(first))
        self.assertIsNone(a.claim())
        self.assertFalse(b.acknowledge(replace(second, token=third.token)))

    def test_clock_runs_inside_the_write_transaction(self):
        w = self.worker()
        locked = []

        def observed_time():
            locked.append(w.source.in_transaction)
            return self.now

        w.clock = observed_time
        claim = w.claim()
        self.assertFalse(w.source.in_transaction)
        w.receive(claim.event)
        self.now += 5
        self.assertFalse(w.acknowledge(claim))
        self.assertEqual(locked, [True, True])
        self.assertEqual(w.claim().event, claim.event)

    def test_duplicate_racing_next_version_cannot_regress_state(self):
        w = self.worker()
        first = w.claim()
        w.receive(first.event)
        self.assertTrue(w.acknowledge(first))
        second = w.claim()
        actions = [lambda x: x.receive(first.event), lambda x: x.receive(second.event)]
        self.assertEqual(self.race(actions), ["duplicate", "applied"])
        self.assertTrue(w.acknowledge(second))
        self.assertEqual(w.sink.execute("SELECT version,state FROM workflow_state").fetchall(),
                         [(2, "APPROVED")])

    def test_receipt_required_and_must_match_the_event(self):
        w = self.worker()
        claim = w.claim()
        with self.assertRaisesRegex(DeliveryError, "no matching receipt"):
            w.acknowledge(claim)
        w.receive(claim.event)
        with self.assertRaisesRegex(DeliveryError, "conflicting copy"):
            w.receive(claim.event._replace(event_type="workflow.rejected"))
        self.assertTrue(w.acknowledge(claim))
        self.assertFalse(w.acknowledge(claim))

    def test_invalid_versions_and_receiver_errors_leave_no_receipt(self):
        w = self.worker()
        claim = w.claim()
        for version in (0, True, 2, 1.0, "1", None):
            payload = json.dumps({"version": version, "state": "APPROVED"})
            with self.subTest(version=version), self.assertRaises(DeliveryError):
                w.receive(claim.event._replace(payload_json=payload))
        w.sink.execute("""CREATE TRIGGER blocked BEFORE INSERT ON workflow_state
                          BEGIN SELECT RAISE(ABORT, 'blocked'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            w.receive(claim.event)
        self.assertEqual(w.sink.execute("SELECT count(*) FROM receipts").fetchone(), (0,))
        self.assertIsNone(w.claim())
        w.sink.execute("DROP TRIGGER blocked")
        self.now += 5
        self.assertEqual(w.drain()["applied"], 10)

    def test_partial_batch_keeps_stream_and_accepts_new_events(self):
        w = self.worker()
        with closing(WorkflowStore(self.source)) as store:
            original = store.list_outbox_after()
            self.assertEqual(w.drain(3)["pending"], 7)
            self.assertEqual(store.metrics()["outbox_pending"], 7)
            store.create_workflow(title="report", target_service="report", payload={},
                                  idempotency_key="new", requested_by="sam", role="requester", shard=2)
            self.assertEqual(w.drain()["applied"], 8)
            self.assertEqual(store.metrics()["outbox_pending"], 0)
            self.assertEqual(store.list_outbox_after()[:10],
                             [dict(row, dispatched=True) for row in original])
            self.assertEqual([r["id"] for r in store.list_outbox_after(9)], [10, 11])
            expected = {r["id"]: (r["version"], r["state"]) for r in store.list_workflows()}
            actual = {k: (v, s) for k, v, s in w.sink.execute(
                "SELECT workflow_id, version, state FROM workflow_state"
            )}
            self.assertEqual(actual, expected)

    def test_negative_inputs_cannot_pair_or_claim(self):
        for seconds in (0, -1, float("nan"), float("inf")):
            with self.assertRaises(ValueError), open_worker(self.source, self.sink, lease_seconds=seconds):
                self.fail()
        with self.assertRaises(DeliveryError), open_worker(self.source, self.source):
            self.fail()
        with self.assertRaises(FileNotFoundError), open_worker(self.root / "missing.db", self.sink):
            self.fail()
        self.assertFalse(self.sink.exists())
        w = self.worker()
        with self.assertRaises(ValueError):
            w.drain(0)
        w.clock = lambda: float("nan")
        with self.assertRaises(ValueError):
            w.claim()
        self.assertFalse(w.source.in_transaction)

    def test_swapping_either_file_stops_delivery(self):
        w = self.worker()
        w.drain(1)
        other = self.root / "other.db"
        seed(other)
        for src, dst in [(self.source, self.root / "fresh.db"), (other, self.sink),
                         (self.source, other)]:
            with self.subTest(dst=dst), self.assertRaises(DeliveryError), open_worker(src, dst):
                self.fail()
        self.assertEqual(w.drain()["applied"], 9)

    def test_older_snapshot_with_same_database_identity_is_rejected(self):
        old_receiver = self.root / "old-receiver.db"
        old_source = self.root / "old-source.db"
        w = self.worker()
        w.drain(2)
        backup(self.sink, old_receiver)
        backup(self.source, old_source)
        w.drain(3)
        for src, dst in [(self.source, old_receiver), (old_source, self.sink)]:
            with self.assertRaisesRegex(DeliveryError, "checkpoints"), open_worker(src, dst):
                self.fail()

    def test_modified_outbox_head_rolls_back_lease_release(self):
        w = self.worker()
        c = w.claim()
        w.receive(c.event)
        w.source.execute("UPDATE outbox SET created_at=0 WHERE id=1")
        with self.assertRaisesRegex(DeliveryError, "head changed"):
            w.acknowledge(c)
        self.assertIsNone(w.claim())
        with self.assertRaisesRegex(DeliveryError, "checkpoints"), open_worker(self.source, self.sink):
            self.fail()

    def test_nonconsecutive_event_ids_are_valid(self):
        w = self.worker()
        w.source.execute("UPDATE outbox SET id=id+100 WHERE id>=3")
        self.assertEqual(w.drain(2)["pending"], 8)
        self.assertEqual(self.worker().drain()["acknowledged"], 8)
        self.assertEqual(w.sink.execute("SELECT MAX(id) FROM receipts").fetchone(), (110,))


class RecoveryTests(unittest.TestCase):
    def test_four_crash_boundaries_at_every_event(self):
        report = run()
        page = Path(__file__).resolve().parents[1] / "docs" / "recovery.html"
        raw = page.read_text(encoding="utf-8").split('id="measurements">', 1)[1].split("</script>", 1)[0]
        self.assertEqual(json.loads(raw), report, "offline report differs from actual runs")
        rows = report["trials"]
        self.assertEqual(len(rows), 40)
        self.assertEqual(sum(r["duplicate"] for r in rows), 10)
        self.assertTrue(all(r["final_ack"] == r["final_receipts"] == 10 for r in rows))
        self.assertFalse(any(r["pending"] for r in rows))
        print("40 process exits, 10 redeliveries recognized, 0 events left pending")
