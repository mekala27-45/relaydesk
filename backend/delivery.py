"""Deliver the ordered RelayDesk outbox to a local SQLite read model."""

from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import dataclass
import json
import math
from pathlib import Path
import sqlite3
import time
from typing import Callable, NamedTuple
from uuid import uuid4


class DeliveryError(RuntimeError):
    """The worker cannot safely advance the queue."""


class Event(NamedTuple):
    id: int
    workflow_id: str
    event_type: str
    payload_json: str
    created_at: float


@dataclass(frozen=True)
class Claim:
    event: Event
    token: str


FIELDS = "id, workflow_id, event_type, payload_json, created_at"
HEAD = f"SELECT {FIELDS} FROM outbox WHERE dispatched=0 ORDER BY id LIMIT 1"


@contextmanager
def write(db: sqlite3.Connection):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise


def _receipt(db, event_id):
    return db.execute(f"SELECT {FIELDS} FROM receipts WHERE id=?", (event_id,)).fetchone()


def _check_progress(source, sink):
    # A crash can leave the receiver exactly one head ahead of the source.
    last = source.execute(
        f"SELECT {FIELDS} FROM outbox WHERE dispatched=1 ORDER BY id DESC LIMIT 1"
    ).fetchone()
    head = source.execute(HEAD).fetchone()
    if last and head and last[0] >= head[0]:
        raise DeliveryError("outbox acknowledgements are out of order")
    tail = sink.execute(f"SELECT {FIELDS} FROM receipts ORDER BY id DESC LIMIT 2").fetchall()
    if tail and tail[0] == head:
        tail.pop(0)
    if (tail[0] if tail else None) != last:
        raise DeliveryError("receiver and outbox checkpoints disagree")


def _pair(source, sink):
    """Persist a stream ID before either side records the peer identity."""
    with write(source):
        source.execute(HEAD).fetchone()
        source.execute("CREATE INDEX IF NOT EXISTS outbox_progress ON outbox(dispatched,id)")
        source.execute("""CREATE TABLE IF NOT EXISTS delivery (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            stream TEXT NOT NULL, peer TEXT, head INTEGER, token TEXT, expires REAL
        )""")
        source.execute("INSERT OR IGNORE INTO delivery(singleton,stream) VALUES(1,?)",
                       (uuid4().hex,))

    # Only startup holds both locks. Workers never hold a receiver lock while
    # waiting for the source. A retry can finish an interrupted first pairing.
    with write(source):
        stream, peer = source.execute("SELECT stream,peer FROM delivery").fetchone()
        with write(sink):
            tables = {r[0] for r in sink.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )}
            if not tables:
                if peer is not None:
                    raise DeliveryError("paired receiver is missing")
                sink.execute("""CREATE TABLE identity (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    stream TEXT NOT NULL, receiver TEXT NOT NULL
                )""")
                sink.execute("INSERT INTO identity VALUES(1,?,?)", (stream, uuid4().hex))
                sink.execute("""CREATE TABLE receipts (
                    id INTEGER PRIMARY KEY, workflow_id TEXT NOT NULL,
                    event_type TEXT NOT NULL, payload_json TEXT NOT NULL, created_at REAL NOT NULL
                )""")
                sink.execute("""CREATE TABLE workflow_state (
                    workflow_id TEXT PRIMARY KEY, version INTEGER NOT NULL,
                    state TEXT NOT NULL, last_event_id INTEGER NOT NULL
                )""")
            elif tables != {"identity", "receipts", "workflow_state"}:
                raise DeliveryError("expected an empty file or a RelayDesk receiver")
            identity = sink.execute("SELECT stream,receiver FROM identity").fetchone()
            if not identity or identity[0] != stream or peer not in (None, identity[1]):
                raise DeliveryError("databases belong to different delivery pairs")
            _check_progress(source, sink)
        if peer is None:
            source.execute("UPDATE delivery SET peer=?", (identity[1],))


@contextmanager
def open_worker(source_path, receiver_path, *, clock=time.time, lease_seconds=30.0):
    """Each thread or process opens its own two file-backed connections."""
    if not math.isfinite(lease_seconds) or lease_seconds <= 0:
        raise ValueError("lease must be finite and positive")
    src = Path(source_path).resolve(strict=True)
    dest = Path(receiver_path).resolve()
    if dest.exists() and src.samefile(dest):
        raise DeliveryError("use separate source and receiver files")
    with closing(sqlite3.connect(src.as_uri() + "?mode=rw", uri=True, isolation_level=None)) as source:
        source.execute("PRAGMA synchronous=FULL")
        source.execute(HEAD).fetchone()
        with closing(sqlite3.connect(dest, isolation_level=None)) as sink:
            sink.execute("PRAGMA synchronous=FULL")
            _pair(source, sink)
            yield Worker(source, sink, clock, lease_seconds)


@dataclass
class Worker:
    source: sqlite3.Connection
    sink: sqlite3.Connection
    clock: Callable[[], float]
    lease_seconds: float

    def _now(self):
        value = self.clock()
        if not math.isfinite(value):
            raise ValueError("invalid clock")
        return value

    def claim(self) -> Claim | None:
        with write(self.source):
            now = self._now()
            until = now + self.lease_seconds
            if not math.isfinite(until) or until <= now:
                raise ValueError("invalid lease deadline")
            expires, = self.source.execute("SELECT expires FROM delivery").fetchone()
            if expires is not None and expires > now:
                return None
            row = self.source.execute(HEAD).fetchone()
            if not row:
                return None
            claim = Claim(Event(*row), uuid4().hex)
            self.source.execute("UPDATE delivery SET head=?,token=?,expires=?",
                                (claim.event.id, claim.token, until))
            return claim

    def receive(self, event: Event) -> str:
        """Record the immutable event and its effect in the same receiver transaction."""
        with write(self.sink):
            existing = _receipt(self.sink, event.id)
            if existing:
                if existing != event:
                    raise DeliveryError(f"conflicting copy of event {event.id}")
                return "duplicate"

            payload = json.loads(event.payload_json)
            if not isinstance(payload, dict):
                raise DeliveryError("expected an event object")
            version, state = payload.get("version"), payload.get("state")
            if type(version) is not int or not isinstance(state, str) or not state.strip():
                raise DeliveryError("missing or invalid event version or state")
            previous = self.sink.execute(
                "SELECT version FROM workflow_state WHERE workflow_id=?", (event.workflow_id,)
            ).fetchone()
            if version != (previous[0] if previous else 0) + 1:
                raise DeliveryError(f"unexpected workflow version at event {event.id}")
            self.sink.execute(f"INSERT INTO receipts ({FIELDS}) VALUES(?,?,?,?,?)", event)
            self.sink.execute("""
                INSERT INTO workflow_state VALUES(?,?,?,?)
                ON CONFLICT(workflow_id) DO UPDATE SET
                    version=excluded.version, state=excluded.state, last_event_id=excluded.last_event_id
            """, (event.workflow_id, version, state, event.id))
            return "applied"

    def acknowledge(self, claim: Claim) -> bool:
        if _receipt(self.sink, claim.event.id) != claim.event:
            raise DeliveryError("no matching receipt")
        with write(self.source):
            # A writer can wait for SQLite. Check expiry only after acquiring the lock.
            now = self._now()
            updated = self.source.execute("""
                UPDATE delivery SET head=NULL, token=NULL, expires=NULL
                WHERE head=? AND token=? AND expires>?
            """, (claim.event.id, claim.token, now))
            if not updated.rowcount:
                return False
            if self.source.execute(HEAD).fetchone() != claim.event:
                raise DeliveryError("outbox head changed before acknowledgement")
            self.source.execute("UPDATE outbox SET dispatched=1 WHERE id=?", (claim.event.id,))
            return True

    def drain(self, limit=100):
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        counts = Counter(applied=0, duplicate=0, acknowledged=0)
        for _ in range(limit):
            claim = self.claim()
            if claim is None:
                break
            counts[self.receive(claim.event)] += 1
            if not self.acknowledge(claim):
                break
            counts["acknowledged"] += 1
        counts["pending"], = self.source.execute(
            "SELECT COUNT(*) FROM outbox WHERE dispatched=0"
        ).fetchone()
        return dict(counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="existing RelayDesk workflow database")
    parser.add_argument("receiver", type=Path, help="separate local receipt database")
    parser.add_argument("--limit", type=int, default=100, help="maximum events this run")
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    try:
        with open_worker(args.source, args.receiver) as worker:
            print(json.dumps(worker.drain(args.limit), sort_keys=True))
    except (DeliveryError, OSError, sqlite3.Error, ValueError) as exc:
        parser.exit(1, f"delivery stopped: {exc}\n")


if __name__ == "__main__":
    main()
