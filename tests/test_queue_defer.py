"""Fenced busy delivery refunds, exercised on the real SQLite queue with controlled time."""
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from loom_continuity.queue import SqliteEventQueue, WorkQueue
from loom_continuity.queue import sqlite as adapter


class Crash(BaseException):
    pass


class DeferTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = str(Path(self.tmp.name) / "queue.sqlite3")
        self.now = 1000.0
        clock = patch.object(adapter, "time", SimpleNamespace(time=lambda: self.now))
        clock.start()
        self.addCleanup(clock.stop)
        self.q = SqliteEventQueue(self.path, max_attempts=3, lease_s=60)
        self.id = self.q.publish("job", {"effect_key": "unchanged"})
        self.event = self.q.claim(["job"])

    def row(self):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("select status,attempts,claim_token,available_at,lease_until,last_error "
                              "from events where event_id=?", (self.id,)).fetchone()

    def test_busy_refund_is_once_and_next_claim_has_a_new_token(self):
        token = self.event["claim_token"]
        self.assertTrue(self.q.defer(self.id, token, 1005.0, "busy"))
        self.assertEqual(self.row(), ("pending", 0, token, 1005.0, None, "busy"))
        self.assertFalse(self.q.defer(self.id, token, 1006.0, "duplicate"))
        self.assertEqual(self.row(), ("pending", 0, token, 1005.0, None, "busy"))
        self.assertIsNone(self.q.claim(["job"]))
        self.now = 1005.0
        next_event = self.q.claim(["job"])
        self.assertEqual(next_event["attempt"], 1)
        self.assertEqual(next_event["claim_token"], token + 1)
        self.assertEqual(next_event["payload"], self.event["payload"])
        before = self.row()
        self.assertFalse(self.q.defer(self.id, token, 1007.0, "stale"))
        self.assertEqual(self.row(), before)

    def test_concurrent_duplicate_refunds_once(self):
        with ThreadPoolExecutor(max_workers=2) as workers:
            results = list(workers.map(lambda _: self.q.defer(self.id, self.event["claim_token"], 1005.0, "busy"),
                                       range(2)))
        self.assertEqual(sorted(results), [False, True])
        self.assertEqual(self.row()[1], 0)

    def test_expired_and_reclaimed_token_cannot_refund(self):
        self.now = 1060.001
        next_event = self.q.claim(["job"])
        before = self.row()
        self.assertFalse(self.q.defer(self.id, self.event["claim_token"], 1070.0, "stale"))
        self.assertEqual(self.row(), before)
        self.assertEqual(next_event["attempt"], 2)

    def test_failure_backoff_and_limit_are_unchanged_after_many_busy_deliveries(self):
        event = self.event
        for _ in range(10):
            self.assertEqual(event["attempt"], 1)
            self.assertTrue(self.q.defer(self.id, event["claim_token"], self.now + 5, "busy"))
            self.now += 5
            event = self.q.claim(["job"])
        for attempt, delay in ((1, 1), (2, 2), (3, None)):
            self.assertEqual(event["attempt"], attempt)
            status = self.q.fail(self.id, "failure", claim_token=event["claim_token"])
            if delay is None:
                self.assertEqual(status, "dead")
            else:
                self.assertEqual(status, "pending")
                self.assertEqual(self.row()[3], self.now + delay)
                self.now += delay
                event = self.q.claim(["job"])

    def test_commit_crash_rolls_back_or_persists_the_entire_defer(self):
        connect = self.q._connect

        class Connection:
            def __init__(inner, committed):
                inner.db, inner.committed = connect(), committed

            def __enter__(inner):
                inner.db.__enter__()
                return inner.db

            def __exit__(inner, typ, value, tb):
                if inner.committed:
                    inner.db.__exit__(typ, value, tb)
                else:
                    inner.db.__exit__(Crash, Crash(), None)
                raise Crash()

            def close(inner):
                inner.db.close()

            def execute(inner, *args):
                return inner.db.execute(*args)

        before = self.row()
        with patch.object(self.q, "_connect", lambda: Connection(False)), self.assertRaises(Crash):
            self.q.defer(self.id, self.event["claim_token"], 1005.0, "busy")
        self.assertEqual(self.row(), before)
        with patch.object(self.q, "_connect", lambda: Connection(True)), self.assertRaises(Crash):
            self.q.defer(self.id, self.event["claim_token"], 1005.0, "busy")
        self.q = SqliteEventQueue(self.path, max_attempts=3, lease_s=60)
        self.assertEqual(self.row(), ("pending", 0, self.event["claim_token"], 1005.0, None, "busy"))
        self.assertFalse(self.q.defer(self.id, self.event["claim_token"], 1006.0, "duplicate after restart"))

    def test_defer_is_part_of_the_queue_protocol_and_rejects_nonfinite_time(self):
        self.assertIsInstance(self.q, WorkQueue)
        before = self.row()
        for at in (float("nan"), float("inf"), -float("inf")):
            with self.subTest(at=at), self.assertRaises(ValueError):
                self.q.defer(self.id, self.event["claim_token"], at, "busy")
        self.assertEqual(self.row(), before)

    def test_terminal_or_unknown_events_cannot_be_deferred(self):
        self.assertFalse(self.q.defer("unknown", 1, self.now + 5, "busy"))
        self.assertTrue(self.q.ack(self.id, self.event["claim_token"]))
        before = self.row()
        self.assertFalse(self.q.defer(self.id, self.event["claim_token"], self.now + 5, "late"))
        self.assertEqual(self.row(), before)

    def test_unrepresentable_time_or_token_is_rejected_before_writing(self):
        before = self.row()
        for token, due in ((self.event["claim_token"], 10 ** 1000), (2 ** 63, self.now + 5)):
            with self.subTest(token=token), self.assertRaises(ValueError):
                self.q.defer(self.id, token, due, "busy")
        self.assertEqual(self.row(), before)


if __name__ == "__main__":
    unittest.main()
