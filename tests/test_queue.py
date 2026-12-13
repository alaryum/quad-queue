import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from quad_queue import Outcome, Queue, Stage, StaleClaim


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(TemporaryDirectory())
        self.path = Path(root) / "jobs.db"
        self.now = 1000
        self.q = Queue(self.path, clock=lambda: self.now)
        self.job = self.q.enqueue("p", "doc", "Review")

    def take(self, worker="a", ttl=5):
        claim = self.q.claim("p", worker, ttl=ttl)
        self.assertIsNotNone(claim)
        return claim

    def test_retrying_enqueue_returns_same_job(self):
        self.assertEqual(self.job, self.q.enqueue("p", "doc", "Review"))
        with self.assertRaises(ValueError):
            self.q.enqueue("p", "doc", "Edited")
        self.assertEqual(self.take().payload, "Review")

    def test_project_scoping(self):
        other = self.q.enqueue("q", "doc", "Edited")
        self.assertNotEqual(other, self.job)
        self.assertEqual(self.q.claim("q", "a").job_id, other)
        self.assertEqual(self.take().job_id, self.job)

    def test_crash_after_send_never_implies_resend(self):
        old = self.take()
        self.now += 5
        restarted = Queue(self.path, clock=lambda: self.now)
        new = restarted.claim("p", "b")
        self.assertEqual(new.stage, Stage.RECONCILE)
        self.assertGreater(new.generation, old.generation)
        with self.assertRaises(StaleClaim):
            self.q.report(old, Outcome.SENT)
        restarted.report(new, Outcome.CONFIRMED)
        self.assertEqual(self.take().stage, Stage.POLL)

    def test_old_generation_rejected_even_for_same_worker(self):
        original = self.take()
        self.now += 6
        replacement = self.take()
        with self.assertRaises(StaleClaim):
            self.q.report(original, Outcome.SENT)
        self.q.report(replacement, Outcome.REPLY, reply="done")
        self.assertEqual(self.q.status(self.job).reply, "done")

    def test_expired_report_rejected_before_reclaim(self):
        claim = self.take()
        self.now += 5
        with self.assertRaises(StaleClaim):
            self.q.report(claim, Outcome.SENT)
        with self.assertRaises(StaleClaim):
            self.q.renew(claim)

    def test_renewal_cannot_shorten_lease(self):
        c = self.take()
        self.q.renew(c, ttl=20)
        self.q.renew(c, ttl=1)
        self.now += 19
        self.assertIsNone(self.q.claim("p", "b"))
        self.q.report(c, Outcome.SENT)

    def test_invalid_lease_is_rejected(self):
        for seconds in (0, -1, True, float("nan"), float("inf")):
            with self.subTest(seconds=seconds), self.assertRaises(ValueError):
                self.q.claim("p", "a", ttl=seconds)

    def test_wrong_token_or_worker_cannot_report(self):
        c = self.take()
        for altered in (
            replace(c, token="invalid"),
            replace(c, worker="b"),
            replace(c, stage=Stage.POLL),
        ):
            with self.assertRaises(StaleClaim):
                self.q.report(altered, Outcome.SENT)
        self.q.report(c, Outcome.SENT)

    def test_replayed_receipt_does_not_rewind_job(self):
        first = self.take()
        self.q.report(first, Outcome.SENT)
        second = self.take()
        self.q.report(second, Outcome.REPLY, reply="result")
        self.assertEqual(self.q.report(first, Outcome.SENT), Stage.POLL)
        self.assertEqual(
            self.q.report(second, Outcome.REPLY, reply="result"), Stage.DONE
        )
        with self.assertRaises(StaleClaim):
            self.q.report(second, Outcome.REPLY, reply="changed")
        self.assertEqual(self.q.status(self.job).stage, Stage.DONE)
        self.assertIsNone(self.q.claim("p", "a"))

    def test_poll_timeout_stays_read_only(self):
        self.q.report(self.take(), Outcome.SENT)
        self.take()
        self.now += 6
        self.assertEqual(self.take().stage, Stage.POLL)

    def test_delayed_acknowledgement(self):
        self.q.report(self.take(), Outcome.UNCERTAIN)
        self.q.report(self.take(), Outcome.MISSING)
        self.now += 59
        self.assertIsNone(self.q.claim("p", "b"))
        self.now += 1
        self.q.report(self.take(), Outcome.CONFIRMED)
        self.assertEqual(self.take().stage, Stage.POLL)

    def test_second_miss_requires_review(self):
        self.q.report(self.take(), Outcome.UNCERTAIN)
        self.q.report(self.take(), Outcome.MISSING)
        self.now += 60
        self.assertEqual(self.q.report(self.take(), Outcome.MISSING), Stage.REVIEW)
        self.now += 86400
        self.assertIsNone(self.q.claim("p", "a"))

    def test_poll_delay_does_not_block_other_jobs(self):
        self.q.report(self.take(), Outcome.SENT)
        self.q.report(self.take(), Outcome.WAITING)
        other = self.q.enqueue("p", "next", "Second")
        self.assertEqual(self.take(ttl=30).job_id, other)
        self.now += 10
        self.assertEqual(self.take().job_id, self.job)

    def test_invalid_transition_does_not_consume_lease(self):
        c = self.take()
        with self.assertRaises(ValueError):
            self.q.report(c, Outcome.WAITING)
        self.q.report(c, Outcome.SENT)
        poll = self.take()
        with self.assertRaises(ValueError):
            self.q.report(poll, Outcome.REPLY)
        self.q.report(poll, Outcome.REPLY, reply="late")

    def test_receipt_and_update_roll_back_together(self):
        c = self.take()
        with self.q.store.connection() as db:
            db.execute("""CREATE TRIGGER simulate_failure BEFORE UPDATE ON jobs
                            BEGIN SELECT RAISE(ABORT,'injected failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.q.report(c, Outcome.SENT)
        with self.q.store.connection() as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM receipts").fetchone()[0], 0
            )
            db.execute("DROP TRIGGER simulate_failure")
        self.assertEqual(self.q.report(c, Outcome.SENT), Stage.POLL)

    def test_racing_workers_only_one_claim(self):
        barrier = Barrier(8, timeout=15)

        def race(i):
            barrier.wait()
            return self.q.claim("p", f"worker-{i}")

        with ThreadPoolExecutor(max_workers=8) as pool:
            claims = list(pool.map(race, range(8)))
        self.assertEqual([c.job_id for c in claims if c], [self.job])

    def test_concurrent_enqueue_is_idempotent(self):
        with ThreadPoolExecutor(max_workers=6) as pool:
            jobs = set(
                pool.map(lambda _: self.q.enqueue("p", "next", "Another"), range(12))
            )
        self.assertEqual(len(jobs), 1)
        self.assertNotIn(self.job, jobs)
