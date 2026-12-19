# RelayDesk

[![Checks](https://github.com/mekala27-45/relaydesk/actions/workflows/ci.yml/badge.svg)](https://github.com/mekala27-45/relaydesk/actions/workflows/ci.yml)

Two people can open the same request and make different decisions. A disabled button helps one browser. The database has to settle the race across all of them.

RelayDesk is a local workflow console for trying that race, simulating failed deliveries and recovering the event stream after a disconnect.

## Try it

```sh
docker compose up --build --wait
```

Open [localhost:8000](http://127.0.0.1:8000) and choose **Run approval race**. The console prepares a signed decision for each of 50 simulated reviewers, then sends the approvals against version 1. The outlined square shows whose decision was recorded. The other requests should receive HTTP 409. The separate Python benchmark uses a thread barrier to coordinate the same experiment without browser connection limits.

Choose **Fail** on the approved request. After the retry delay, try again. Three consecutive failures open the service circuit for 15 seconds. **Replay DLQ** puts a dead-lettered request back into the queue. It preserves the cooldown. Choose **Dispatch OK** after the cooldown to complete the request.

## What happens if the delivery worker stops?

Open [the recovery replay](docs/recovery.html) locally and select **Before confirmation** for event 4. The receiver has four receipts. The source has only three acknowledgements. After restart, the worker recognizes the fourth receipt, confirms it and applies the remaining six events.

Run the experiment from the repository root with Python 3.12. It uses temporary files and the standard library.

```sh
python -m checks.recovery > recovery.json
python -m unittest discover -s tests -p test_delivery.py -v
```

The [experiment](checks/recovery.py) stops a child process at each of four points for each of ten events. The test compares the saved replay with a fresh run and checks every event and workflow state against the source. All 40 runs recovered. Ten needed a repeated delivery, and none applied the same update twice.

| Worker exits | Durable receiver state | What the next worker does |
| --- | --- | --- |
| After claiming the event | Unchanged | Wait for the lease to expire and claim the same event |
| Between receipt and workflow update | SQLite rolls back both writes | Apply both writes in a new transaction |
| After receiver commit | New receipt and updated workflow | Match the receipt and confirm the event |
| After source acknowledgement | New receipt and updated workflow | Continue with the next pending event |

### Deliver events from the console

Create a few requests in the Compose demo. Run this command while the service is up.

```sh
docker compose exec -T relaydesk python -m backend.delivery /data/relaydesk.db /data/inbox.db --limit 100
```

For a file-backed local server, use `python -m backend.delivery relaydesk.db inbox.db` with the actual path from `RELAYDESK_DB`. Use a dedicated new receiver file on the first run and reuse that same pair. The command reports newly applied updates, duplicates, acknowledgements and events still pending. It exits after the batch or when another worker holds the lease. Run it again to pick up more events. The browser can still replay acknowledged events.

The [worker](backend/delivery.py) processes the oldest pending event first. A 30-second lease lets another process recover abandoned work. Only the current token can acknowledge an unexpired lease. A receiver transaction saves the event and its workflow version together. A repeated event ID must match the original contents. A conflicting copy or a version gap stops the queue for inspection.

Delivery is at least once. The duplicate check covers the SQLite update only. Both files keep a persistent peer identity. On startup the worker compares the last confirmed event with the receiver and allows one matching pending event ahead. This catches mismatched files and stale checkpoints. It cannot detect every historical edit or two copies restored to the same older checkpoint. Restore the files together with workers stopped. The experiment covers process exits on one host, not power failures.

## Where the guarantees come from

| Problem | Design choice | Test |
| --- | --- | --- |
| Two workers use the same request key | Check and insert under a single SQLite write transaction. Different payloads or actors get a conflict. | Eight independent database connections |
| Two reviewers decide from the same screen | Check the pending state and expected version before committing the decision. The signed token binds the action, actor, role, version and request. | Concurrent approvals and opposing decisions |
| An event fails to save | Write the state change, audit row and outbox event in one transaction. | Interrupt the outbox insert and verify that all three roll back |
| The console disconnects | Read the ordered outbox from the last event ID. | Close both writers and resume from a fresh connection |
| A target stays unavailable | Apply a deterministic jitter delay per request and attempt. Recheck the version when committing a planned dispatch. | Clock-controlled retries, stale plans and breaker recovery |

The [API](backend/app/main.py) serves the console and a resumable event stream. The [store](backend/app/store.py) owns the state machine and circuit state. An optional [C++20 planner](engine/src/retry_engine.cpp) computes the shard and delay. The [Python fallback](backend/app/planner.py) uses the same arithmetic. A subprocess per plan makes the native implementation easy to inspect, but process startup can outweigh the calculation.

## Run without Docker

Use Python 3.12 in a virtual environment. The default local server uses an in-memory database. Set `RELAYDESK_DB` to a file path to keep data across restarts. Compose uses a named volume.

```sh
python -m pip install -r requirements.txt
python -m uvicorn backend.app.main:app --host 127.0.0.1
```

## Reproduce the checks

```sh
mkdir -p engine/build
g++ -std=c++20 -O2 -Wall -Wextra -Werror engine/src/retry_engine.cpp -o engine/build/retry_engine
./engine/build/retry_engine --self-test
python -m unittest discover -s tests -v
python -m backend.benchmark
RELAYDESK_ENGINE_BIN=/nonexistent/retry_engine python -m backend.benchmark
```

The benchmark checks one accepted decision, 49 conflicts and zero unauthorized responses. It also checks 362 events. Each of 120 completed requests produces three events, and the race adds one creation and one approval. Timings vary by machine. [GitHub Actions](https://github.com/mekala27-45/relaydesk/actions) runs both planners and drives the local console in Chrome.

## Scope

Use synthetic inputs on loopback. The role selector sets demo headers that any local client can choose. Tokens protect the decision fields after issuance. They do not authenticate the person behind the browser. A process generates its own signing secret unless `RELAYDESK_SECRET` is supplied.

SQLite serializes writes on one host. Dispatch is simulated and manual. No external service receives the payload. The optional worker copies outbox events into one local SQLite receiver. Outbox events and receipts have no retention policy. The circuit tracks a service across requests.
