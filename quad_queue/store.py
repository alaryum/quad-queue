"""One connection per operation. The writer lock also protects claim selection."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY,
    project TEXT NOT NULL,
    job_key TEXT NOT NULL,
    payload TEXT NOT NULL,
    stage TEXT NOT NULL CHECK(stage IN ('send','poll','reconcile','done','review')),
    due REAL NOT NULL,
    misses INTEGER NOT NULL DEFAULT 0,
    generation INTEGER NOT NULL DEFAULT 0,
    worker TEXT,
    token TEXT,
    expires REAL,
    reply TEXT,
    UNIQUE(project, job_key),
    CHECK ((worker IS NULL) = (token IS NULL) AND (worker IS NULL) = (expires IS NULL)),
    CHECK ((stage = 'done') = (reply IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS ready ON jobs(project, due, id)
    WHERE stage IN ('send','poll','reconcile');
CREATE TABLE IF NOT EXISTS receipts (
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    generation INTEGER NOT NULL,
    worker TEXT NOT NULL,
    token TEXT NOT NULL,
    outcome TEXT NOT NULL,
    reply TEXT,
    next_stage TEXT NOT NULL,
    PRIMARY KEY(job_id, generation)
);
"""


class Store:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        if str(self.path) == ":memory:":
            raise ValueError("Supply a SQLite file shared across connections")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connection() as db:
            db.executescript(SCHEMA)

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        with closing(
            sqlite3.connect(self.path, timeout=15, isolation_level=None)
        ) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("PRAGMA synchronous = FULL")
            yield db

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.execute("COMMIT")
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
