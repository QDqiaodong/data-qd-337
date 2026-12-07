"""Staged integer range partitions for an online SQLite-backed event table."""

from contextlib import closing, contextmanager
import sqlite3


class PartitionConflict(ValueError):
    pass


class NoPartition(LookupError):
    pass


class Table:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS parts (
                    name TEXT PRIMARY KEY, lo INTEGER, hi INTEGER,
                    CHECK ((lo IS NULL AND hi IS NULL) OR
                           (lo IS NOT NULL AND hi IS NOT NULL AND lo < hi))
                );
                CREATE UNIQUE INDEX IF NOT EXISTS start ON parts(lo) WHERE lo IS NOT NULL;
                CREATE TABLE IF NOT EXISTS events (
                    part TEXT NOT NULL REFERENCES parts(name), event_id INTEGER NOT NULL,
                    body BLOB NOT NULL, PRIMARY KEY(part, event_id),
                    CHECK (typeof(event_id) = 'integer' AND typeof(body) = 'blob')
                ) WITHOUT ROWID;
            """)

    @contextmanager
    def _transaction(self, *, write=False):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    def stage(self, name, rows):
        with self._transaction(write=True) as db:
            db.execute("INSERT INTO parts(name) VALUES (?)", (name,))
            db.executemany("INSERT INTO events VALUES (?, ?, ?)",
                           ((name, key, body) for key, body in rows))

    def attach(self, name, lo, hi):
        if type(lo) is not int or type(hi) is not int or lo >= hi:
            raise ValueError("expected a nonempty integer interval")
        with self._transaction(write=True) as db:
            part = db.execute("SELECT lo FROM parts WHERE name = ?", (name,)).fetchone()
            if part is None or part[0] is not None:
                raise PartitionConflict("partition is not staged")
            if db.execute("SELECT 1 FROM parts WHERE lo < ? AND hi > ?", (hi, lo)).fetchone():
                raise PartitionConflict("overlapping live range")
            outside = db.execute("""
                SELECT event_id FROM events
                WHERE part = ? AND (event_id < ? OR event_id >= ?) LIMIT 1
            """, (name, lo, hi)).fetchone()
            if outside:
                raise PartitionConflict(f"event {outside[0]} lies outside [{lo}, {hi})")
            db.execute("UPDATE parts SET lo = ?, hi = ? WHERE name = ?", (lo, hi, name))

    def insert(self, key, body):
        with self._transaction(write=True) as db:
            part = db.execute("SELECT name FROM parts WHERE lo <= ? AND hi > ?",
                              (key, key)).fetchone()
            if part is None:
                raise NoPartition(key)
            db.execute("INSERT INTO events VALUES (?, ?, ?)", (part[0], key, body))
            return part[0]

    def read(self, lo, hi):
        with self._transaction() as db:
            return db.execute("""
                SELECT event_id, body FROM parts JOIN events ON parts.name = events.part
                WHERE parts.lo < ? AND parts.hi > ? AND event_id >= ? AND event_id < ?
                ORDER BY event_id
            """, (hi, lo, lo, hi)).fetchall()
