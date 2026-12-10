"""A delivery whose consumer died (lease expired, neither ack nor fail) counts as an attempt: the queue hands an
event out at most max_attempts chargeable times, then parks it dead. Real SQLite queue, controlled time."""
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from loom_continuity.queue import SqliteEventQueue
from loom_continuity.queue import sqlite as adapter


class LeaseExpiryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = str(Path(self.tmp.name) / "queue.sqlite3")
        self.now = 1000.0
        clock = patch.object(adapter, "time", SimpleNamespace(time=lambda: self.now))
        clock.start()
        self.addCleanup(clock.stop)
        self.q = SqliteEventQueue(self.path, max_attempts=2, lease_s=60)

    def row(self, event_id):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("select status, attempts, lease_until, last_error from events where event_id = ?",
                              (event_id,)).fetchone()

    def expire(self):
        self.now += 61

    def test_a_consumer_that_keeps_dying_gets_at_most_max_attempts_deliveries(self):
        event_id = self.q.publish("job", {"n": 1})
        attempts = []
        for _ in range(6):
            event = self.q.claim(["job"])
            if event is None:
                break
            attempts.append(event["attempt"])
            self.expire()  # the consumer died: no ack, no fail
        self.assertEqual(attempts, [1, 2])
        status, spent, lease_until, error = self.row(event_id)
        self.assertEqual((status, spent, lease_until), ("dead", 2, None))
        self.assertIn("lease expired", error)

    def test_the_claim_that_parks_an_exhausted_event_hands_out_the_next_ready_one(self):
        exhausted = self.q.publish("job", {"n": 1})
        for _ in range(2):
            self.q.claim(["job"])
            self.expire()
        fresh = self.q.publish("job", {"n": 2})
        event = self.q.claim(["job"])
        self.assertEqual((event["event_id"], event["attempt"]), (fresh, 1))
        self.assertEqual(self.row(exhausted)[0], "dead")

    def test_an_expired_lease_with_attempts_left_is_redelivered(self):
        event_id = self.q.publish("job", {"n": 1})
        first = self.q.claim(["job"])
        self.expire()
        second = self.q.claim(["job"])
        self.assertEqual((second["event_id"], second["attempt"]), (event_id, 2))
        self.assertGreater(second["claim_token"], first["claim_token"])
        self.assertFalse(self.q.ack(event_id, first["claim_token"]))  # the dead consumer's claim is not current

    def test_a_deferred_delivery_is_not_an_attempt(self):
        event_id = self.q.publish("job", {"n": 1})
        for _ in range(3):  # busy three times: refunded each time
            event = self.q.claim(["job"])
            self.assertTrue(self.q.defer(event_id, event["claim_token"], self.now, "busy"))
        attempts = []
        for _ in range(6):  # bounded: an unbounded queue would hand the event out forever
            event = self.q.claim(["job"])
            if event is None:
                break
            attempts.append(event["attempt"])
            self.expire()
        self.assertEqual(attempts, [1, 2])
        self.assertEqual(self.row(event_id)[0], "dead")

    def test_the_holder_of_the_last_claim_cannot_complete_the_parked_event(self):
        event_id = self.q.publish("job", {"n": 1})
        self.q.claim(["job"])
        self.expire()
        last = self.q.claim(["job"])
        self.expire()
        self.assertIsNone(self.q.claim(["job"]))
        self.assertFalse(self.q.ack(event_id, last["claim_token"]))
        self.assertEqual(self.q.fail(event_id, "late", claim_token=last["claim_token"]), "lease_lost")
        self.assertEqual(self.row(event_id)[0], "dead")

    def test_a_live_lease_is_never_parked(self):
        event_id = self.q.publish("job", {"n": 1})
        self.q.claim(["job"])
        self.expire()
        self.q.claim(["job"])  # attempt 2 of 2, lease live
        self.assertIsNone(self.q.claim(["job"]))
        self.assertEqual(self.row(event_id)[0], "processing")

    def test_a_pending_event_past_a_lowered_max_attempts_is_parked(self):
        event_id = self.q.publish("job", {"n": 1})
        for _ in range(2):
            event = self.q.claim(["job"])
            self.assertEqual(SqliteEventQueue(self.path, max_attempts=5).fail(event_id, "boom",
                                                                               claim_token=event["claim_token"]),
                             "pending")
            self.now += 10
        self.assertIsNone(self.q.claim(["job"]))  # this queue allows 2: both are spent
        status, spent, _, error = self.row(event_id)
        self.assertEqual((status, spent), ("dead", 2))
        self.assertIn("max_attempts 2", error)


if __name__ == "__main__":
    unittest.main()
