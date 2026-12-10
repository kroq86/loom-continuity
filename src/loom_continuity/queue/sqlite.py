"""SQLite adapter for a durable work queue with leases, retries with
exponential backoff, and a dead-letter state.

Several worker processes may share one database file: `claim` is a
single BEGIN IMMEDIATE transaction, so one event goes to one worker at a
time; the lease lets another worker take it over if that one dies."""

import json
import math
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import datetime, timezone

from loom_continuity.queue.types import ClaimedEvent, EventStatus

MAX_DEFER_REASON_CHARS = 1000
MAX_CLAIM_TOKEN = (1 << 63) - 1


class SqliteEventQueue:
    def __init__(self, db_path: str, max_attempts: int = 3, lease_s: float = 60.0, base_backoff_s: float = 1.0):
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self.db_path, self.max_attempts, self.lease_s, self.base_backoff_s = (
            db_path, max_attempts, lease_s, base_backoff_s)
        with closing(self._connect()) as conn, conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY, type TEXT NOT NULL, schema_version INTEGER NOT NULL,
                payload TEXT NOT NULL, correlation_id TEXT, created_at TEXT NOT NULL,
                status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                available_at REAL NOT NULL, lease_until REAL, last_error TEXT)""")
            if "claim_token" not in {r[1] for r in conn.execute("PRAGMA table_info(events)")}:
                conn.execute("ALTER TABLE events ADD COLUMN claim_token INTEGER NOT NULL DEFAULT 0")

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.db_path, timeout=10)

    def publish(self, type_: str, payload: dict, schema_version: int = 1, correlation_id: str | None = None) -> str:
        event_id = str(uuid.uuid4())
        with closing(self._connect()) as conn, conn:
            conn.execute("INSERT INTO events (event_id, type, schema_version, payload, correlation_id, created_at, "
                         "status, available_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                         (event_id, type_, schema_version, json.dumps(payload), correlation_id,
                          datetime.now(timezone.utc).isoformat(), EventStatus.PENDING, time.time()))
        return event_id

    def claim(self, types: list[str]) -> ClaimedEvent | None:
        """Lease one available event of the given types: pending and due,
        or processing with an expired lease (its consumer died). None if
        nothing is ready.

        A claim is a chargeable attempt; a lease that expired without ack,
        fail or defer was one. An event is handed out only while attempts <
        max_attempts: a ready candidate that has spent them (a consumer that
        died on its last attempt) is parked "dead" with the error "lease
        expired after N attempts" in this transaction, and the claim goes on
        to the next candidate. A pending candidate past a since-lowered
        max_attempts is parked the same way. Parking is lazy: it happens at
        the next claim of that type, not when the lease expires."""
        now = time.time()
        marks = ",".join("?" * len(types))
        with closing(self._connect()) as conn:
            conn.isolation_level = None
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._next_claimable(conn, types, marks, now)
                if row is not None:
                    conn.execute("UPDATE events SET status = 'processing', attempts = attempts + 1, "
                                 "lease_until = ?, claim_token = claim_token + 1 WHERE event_id = ?",
                                 (now + self.lease_s, row[0]))
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        if row is None:
            return None
        return ClaimedEvent(event_id=row[0], type=row[1], schema_version=row[2], payload=json.loads(row[3]),
                            correlation_id=row[4], attempt=row[5] + 1, claim_token=row[6] + 1)

    def _next_claimable(self, conn: sqlite3.Connection, types: list[str], marks: str, now: float):
        """The oldest ready candidate with an attempt left, parking every exhausted one met on the way. Ends:
        each iteration either returns or moves one row out of the candidate set (to "dead")."""
        while True:
            row = conn.execute(
                f"SELECT event_id, type, schema_version, payload, correlation_id, attempts, claim_token, status "
                f"FROM events WHERE type IN ({marks}) AND ((status = 'pending' AND available_at <= ?) "
                f"OR (status = 'processing' AND lease_until < ?)) ORDER BY available_at LIMIT 1",
                (*types, now, now)).fetchone()
            if row is None or row[5] < self.max_attempts:
                return row
            # processing: the consumer of the last attempt died; pending: max_attempts was lowered since it failed
            error = (f"lease expired after {row[5]} attempts" if row[7] == EventStatus.PROCESSING
                     else f"{row[5]} attempts spent (max_attempts {self.max_attempts})")
            conn.execute("UPDATE events SET status = 'dead', lease_until = NULL, last_error = ? WHERE event_id = ?",
                         (error, row[0]))

    def renew(self, event_id: str, claim_token: int, lease_s: float | None = None) -> bool:
        """Extend this claim's lease (a heartbeat while the work runs). False:
        the claim is no longer current (the lease expired and the event was
        claimed again, or it was completed) -- stop and do not ack."""
        with closing(self._connect()) as conn, conn:
            cur = conn.execute("UPDATE events SET lease_until = ? WHERE event_id = ? AND claim_token = ? "
                               "AND status = 'processing'",
                               (time.time() + (lease_s or self.lease_s), event_id, claim_token))
            return cur.rowcount == 1

    def ack(self, event_id: str, claim_token: int | None = None) -> bool:
        """Done. With claim_token: only if this claim is still current (else
        False, nothing changes). Without: unconditional (the pre-0.4
        behaviour; a worker whose lease expired could complete a newer
        claim)."""
        with closing(self._connect()) as conn, conn:
            if claim_token is None:
                conn.execute("UPDATE events SET status = 'done', lease_until = NULL WHERE event_id = ?", (event_id,))
                return True
            cur = conn.execute("UPDATE events SET status = 'done', lease_until = NULL WHERE event_id = ? "
                               "AND claim_token = ? AND status = 'processing'", (event_id, claim_token))
            return cur.rowcount == 1

    def fail(self, event_id: str, error: str, retry: bool = True, claim_token: int | None = None) -> str:
        """Back to "pending" after backoff (base * 2^(attempt-1)), or
        "dead" once max_attempts are spent. Returns the new status.

        retry=False: the failure is permanent (a corrupt file, an event
        schema the consumer does not know) -- the same input fails the same
        way, so the event goes to the dead-letter state at once instead of
        spending the remaining attempts.

        claim_token: only if this claim is still current; else nothing
        changes and EventStatus.LEASE_LOST is returned. One transaction:
        the check and the update cannot be split by another claim."""
        with closing(self._connect()) as conn:
            conn.isolation_level = None
            conn.execute("BEGIN IMMEDIATE")
            try:
                status = self._fail(conn, event_id, error, retry, claim_token)
                conn.execute("COMMIT")
                return status
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def defer(self, event_id: str, claim_token: int, available_at: float, reason: str) -> bool:
        """Return a busy delivery to pending at finite epoch time `available_at`, refunding its one attempt.

        Only the current processing claim may do this: a single conditional UPDATE owns both the state change and
        the refund. Duplicate, unknown, terminal or superseded claims return False without changing anything.
        A successful defer keeps the event id, payload and claim token; the next claim advances the token even
        though its attempt number may repeat. Attempts count chargeable deliveries, not physical deliveries.
        A crash before commit leaves the claim charged; after commit the pending delivery and refund both persist.
        No lease timing or ordinary fail/backoff policy changes. Deadlines belong to the consumer, not this queue.

        ValueError before writing for a token outside 1..MAX_CLAIM_TOKEN, time outside finite float range or reason exceeding
        MAX_DEFER_REASON_CHARS. This method requires a token; it has no legacy unconditional mode.
        """
        if not isinstance(claim_token, int) or isinstance(claim_token, bool) or not 1 <= claim_token <= MAX_CLAIM_TOKEN:
            raise ValueError("claim_token must be a positive SQLite integer")
        if not isinstance(available_at, (int, float)) or isinstance(available_at, bool):
            raise ValueError("available_at must be a finite epoch time")
        try:
            available_at = float(available_at)
        except OverflowError as e:
            raise ValueError("available_at must fit a finite float") from e
        if not math.isfinite(available_at):
            raise ValueError("available_at must be a finite epoch time")
        if not isinstance(reason, str) or len(reason) > MAX_DEFER_REASON_CHARS:
            raise ValueError(f"reason must be a string of at most {MAX_DEFER_REASON_CHARS} characters")
        with closing(self._connect()) as conn, conn:
            changed = conn.execute(
                "UPDATE events SET status = 'pending', attempts = attempts - 1, lease_until = NULL, "
                "available_at = ?, last_error = ? WHERE event_id = ? AND claim_token = ? "
                "AND status = 'processing' AND attempts > 0", (available_at, reason, event_id, claim_token))
            return changed.rowcount == 1

    def _fail(self, conn: sqlite3.Connection, event_id: str, error: str, retry: bool,
              claim_token: int | None) -> str:
        attempts, token, status = conn.execute("SELECT attempts, claim_token, status FROM events WHERE event_id = ?",
                                               (event_id,)).fetchone()
        if claim_token is not None and (token != claim_token or status != EventStatus.PROCESSING):
            return EventStatus.LEASE_LOST
        if attempts >= self.max_attempts or not retry:
            conn.execute("UPDATE events SET status = 'dead', last_error = ?, lease_until = NULL "
                         "WHERE event_id = ?", (error, event_id))
            return EventStatus.DEAD
        conn.execute("UPDATE events SET status = 'pending', last_error = ?, lease_until = NULL, "
                     "available_at = ? WHERE event_id = ?",
                     (error, time.time() + self.base_backoff_s * 2 ** (attempts - 1), event_id))
        return EventStatus.PENDING

    def list(self, status: str | None = None, limit: int = 50, after: str | None = None) -> list[dict]:
        """Events oldest first, for inspection (e.g. the dead-letter list).
        Keyset pagination: `after` is "<created_at>|<event_id>" of the
        last row seen."""
        where, args = [], []
        if status:
            where.append("status = ?")
            args.append(status)
        if after:
            ts, eid = after.split("|", 1)
            where.append("(created_at, event_id) > (?, ?)")
            args += [ts, eid]
        with closing(self._connect()) as conn:
            conn.row_factory = sqlite3.Row
            q = ("SELECT event_id, type, status, attempts, last_error, correlation_id, payload, created_at FROM events"
                 + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY created_at, event_id LIMIT ?")
            rows = conn.execute(q, (*args, limit)).fetchall()
        return [dict(r) for r in rows]
