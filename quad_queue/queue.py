"""A transport-independent version of QUAD's delivery queue."""

import math
import secrets
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from .policy import Outcome, Stage, on_expiry, transition
from .store import Store


class StaleClaim(Exception):
    """Only the current owner of an unexpired lease can change the job."""


@dataclass(frozen=True)
class Claim:
    job_id: int
    key: str
    payload: str
    stage: Stage
    worker: str
    generation: int
    token: str = field(repr=False)


@dataclass(frozen=True)
class Status:
    stage: Stage
    generation: int
    reply: str | None


def _text(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Expected nonempty text")
    return value


def _deadline(now: float, ttl: float) -> float:
    until = now + ttl
    if isinstance(ttl, bool) or not math.isfinite(until) or until <= now:
        raise ValueError("Lease duration must be positive and finite")
    return until


def _owns(row: sqlite3.Row, claim: Claim) -> bool:
    return (row["worker"], row["generation"], row["token"]) == (
        claim.worker,
        claim.generation,
        claim.token,
    )


def _check(db: sqlite3.Connection, claim: Claim, now: float) -> sqlite3.Row:
    row = db.execute("SELECT * FROM jobs WHERE id=?", (claim.job_id,)).fetchone()
    if (
        not row
        or not _owns(row, claim)
        or row["expires"] <= now
        or row["stage"] != claim.stage
        or row["job_key"] != claim.key
        or row["payload"] != claim.payload
    ):
        raise StaleClaim(f"Claim for job {claim.job_id} is no longer current")
    return row


class Queue:
    def __init__(self, path: str | Path, *, clock: Callable[[], float] = time.time):
        self.store = Store(path)
        self.clock = clock

    def enqueue(self, project: str, key: str, payload: str) -> int:
        """Return the original id on replay. Reject different work under the same key."""
        args = _text(project), _text(key), _text(payload)
        with self.store.transaction() as db:
            row = db.execute(
                "SELECT id,payload FROM jobs WHERE project=? AND job_key=?", args[:2]
            ).fetchone()
            if row:
                if row["payload"] != payload:
                    raise ValueError("Key already used with a different payload")
                return row["id"]
            cursor = db.execute(
                "INSERT INTO jobs(project,job_key,payload,stage,due) VALUES(?,?,?,'send',?)",
                (*args, self.clock()),
            )
            return cursor.lastrowid

    def claim(self, project: str, worker: str, *, ttl: float = 30) -> Claim | None:
        """Take one due job. Recover an expired lease inside the same transaction."""
        _text(worker)
        with self.store.transaction() as db:
            now = self.clock()
            until = _deadline(now, ttl)
            row = db.execute(
                """
                SELECT * FROM jobs WHERE project=? AND due<=?
                AND stage IN ('send','poll','reconcile')
                AND (expires IS NULL OR expires<=?) ORDER BY due,id LIMIT 1
            """,
                (_text(project), now, now),
            ).fetchone()
            if not row:
                return None
            stage = Stage(row["stage"])
            if row["expires"] is not None:
                stage = on_expiry(stage)
            token = secrets.token_hex(16)
            generation = row["generation"] + 1
            db.execute(
                """
                UPDATE jobs SET worker=?,token=?,generation=?,stage=?,expires=? WHERE id=?
            """,
                (worker, token, generation, stage, until, row["id"]),
            )
            return Claim(
                row["id"],
                row["job_key"],
                row["payload"],
                stage,
                worker,
                generation,
                token,
            )

    def renew(self, claim: Claim, *, ttl: float = 30) -> None:
        with self.store.transaction() as db:
            now = self.clock()
            _check(db, claim, now)
            db.execute(
                "UPDATE jobs SET expires=MAX(expires,?) WHERE id=?",
                (_deadline(now, ttl), claim.job_id),
            )

    def report(
        self, claim: Claim, outcome: Outcome, *, reply: str | None = None
    ) -> Stage:
        """A replay returns its original receipt, even if the job has since advanced."""
        outcome = Outcome(outcome)
        if outcome == Outcome.REPLY:
            _text(reply)
        elif reply is not None:
            raise ValueError("Only a reply can include text")
        with self.store.transaction() as db:
            previous = db.execute(
                "SELECT * FROM receipts WHERE job_id=? AND generation=?",
                (claim.job_id, claim.generation),
            ).fetchone()
            if previous:
                if not _owns(previous, claim) or (
                    previous["outcome"],
                    previous["reply"],
                ) != (outcome, reply):
                    raise StaleClaim("Conflicting report for a completed claim")
                return Stage(previous["next_stage"])
            now = self.clock()
            job = _check(db, claim, now)
            result = transition(Stage(job["stage"]), outcome, job["misses"])
            db.execute(
                """
                INSERT INTO receipts(job_id,generation,worker,token,outcome,reply,next_stage)
                VALUES(?,?,?,?,?,?,?)
            """,
                (
                    claim.job_id,
                    claim.generation,
                    claim.worker,
                    claim.token,
                    outcome,
                    reply,
                    result.stage,
                ),
            )
            db.execute(
                """
                UPDATE jobs SET stage=?,due=?,misses=?,reply=?,worker=NULL,token=NULL,expires=NULL
                WHERE id=?
            """,
                (result.stage, now + result.delay, result.misses, reply, claim.job_id),
            )
            return result.stage

    def status(self, job_id: int) -> Status:
        with self.store.connection() as db:
            row = db.execute(
                "SELECT stage,generation,reply FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
        if not row:
            raise KeyError(job_id)
        return Status(Stage(row["stage"]), row["generation"], row["reply"])
