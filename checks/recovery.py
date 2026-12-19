"""Crash a disposable worker at each commit boundary and check both databases."""

from contextlib import closing
import json
from multiprocessing import get_context
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from backend.app.store import WorkflowStore
from backend.delivery import FIELDS, open_worker


STAGES = ("claimed", "uncommitted", "received", "acknowledged")
EXIT_CODE = 73


def seed(source):
    """Ten events across three requests, including a dead letter and a replay."""
    with closing(WorkflowStore(source, clock=lambda: 1000)) as store:
        for key in ("catalog", "billing", "inventory"):
            row, _ = store.create_workflow(
                title=key, target_service=key, payload={}, idempotency_key=key,
                requested_by="sam", role="requester", shard=1, max_attempts=1,
            )
            store.transition_approval(
                workflow_id=row["id"], expected_version=1, approve=key != "billing",
                actor="lee", role="approver",
            )
            if key == "billing":
                continue
            args = dict(workflow_id=row["id"], actor="pat", role="operator")
            if key == "catalog":
                store.record_dispatch_attempt(**args, simulate_failure=True, retry_delay_ms=0)
                store.replay_dead_letter(**args)
            store.record_dispatch_attempt(**args, simulate_failure=False, retry_delay_ms=0)


def _crash(source, receiver, stage, target):
    with open_worker(source, receiver, clock=lambda: 10, lease_seconds=5) as worker:
        claim = worker.claim()
        if claim is None or claim.event.id != target:
            raise AssertionError("wrong crash target")
        if stage == "claimed":
            os._exit(EXIT_CODE)
        if stage == "uncommitted":
            # Kill the process between writing the receipt and updating its projection.
            worker.sink.create_function("interrupt_worker", 0, lambda: os._exit(EXIT_CODE))
            worker.sink.execute("""
                CREATE TEMP TRIGGER stop_here BEFORE INSERT ON workflow_state
                BEGIN SELECT interrupt_worker(); END
            """)
        worker.receive(claim.event)
        if stage == "received":
            os._exit(EXIT_CODE)
        if stage == "acknowledged" and worker.acknowledge(claim):
            os._exit(EXIT_CODE)
        raise AssertionError("did not reach crash point")


def _verify(worker, acknowledged, received):
    original = worker.source.execute(f"SELECT {FIELDS} FROM outbox ORDER BY id").fetchall()
    flags = [r[0] for r in worker.source.execute("SELECT dispatched FROM outbox ORDER BY id")]
    receipts = worker.sink.execute(f"SELECT {FIELDS} FROM receipts ORDER BY id").fetchall()
    states = worker.sink.execute(
        "SELECT workflow_id,version,state,last_event_id FROM workflow_state ORDER BY workflow_id"
    ).fetchall()
    expected = {}
    for event_id, wf, _, raw, _ in original[:received]:
        data = json.loads(raw)
        expected[wf] = (wf, data["version"], data["state"], event_id)
    if len(original) != 10 or flags != [1]*acknowledged + [0]*(10-acknowledged):
        raise AssertionError("wrong source acknowledgement order")
    if receipts != original[:received] or states != sorted(expected.values()):
        raise AssertionError("lost, duplicated or misapplied event")
    return len(receipts), sum(flags)


def exercise(folder, target, stage):
    source, sink = folder / "workflow.db", folder / "inbox.db"
    seed(source)
    with open_worker(source, sink) as worker:
        if target > 1:
            worker.drain(target - 1)
        _verify(worker, target - 1, target - 1)
        event_type, = worker.source.execute(
            "SELECT event_type FROM outbox WHERE id=?", (target,)
        ).fetchone()

    child = get_context("spawn").Process(target=_crash, args=(source, sink, stage, target))
    child.start()
    child.join(15)
    if child.is_alive():
        child.terminate()
        child.join()
        raise TimeoutError("crash worker hung")
    if child.exitcode != EXIT_CODE:
        raise AssertionError(f"unexpected child exit {child.exitcode}")
    child.close()

    committed = target if stage in ("received", "acknowledged") else target - 1
    ack = target if stage == "acknowledged" else target - 1
    now = 14
    with open_worker(source, sink, clock=lambda: now) as worker:
        receipts, flags = _verify(worker, ack, committed)
        if stage != "acknowledged" and worker.claim() is not None:
            raise AssertionError("another worker stole the live lease")
        now = 15
        recovered = worker.drain()
        end_receipts, end_flags = _verify(worker, 10, 10)
        if recovered != dict(applied=10-committed, duplicate=committed-ack,
                             acknowledged=10-ack, pending=0):
            raise AssertionError(recovered)
        if any(worker.drain().values()):
            raise AssertionError("idle restart repeated work")
    return dict(event=target, kind=event_type, stage=stage, before_ack=flags,
                before_receipts=receipts, **recovered, final_receipts=end_receipts,
                final_ack=end_flags)


def run():
    trials = []
    for target in range(1, 11):
        for stage in STAGES:
            with TemporaryDirectory() as tmp:
                trials.append(exercise(Path(tmp), target, stage))
    return {"events_per_trial": 10, "trials": trials}


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
