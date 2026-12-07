"""Staged integer range partitions for an online SQLite-backed event table."""

from contextlib import closing, contextmanager
import fcntl
import os
import sqlite3

MAX_CANDIDATE_ROWS = 65536
MAX_BATCH = 32

_PART_COLUMN_TYPES = {
    "rows": "INTEGER NOT NULL DEFAULT 0",
    "min_key": "INTEGER",
    "max_key": "INTEGER",
}

_SCHEMA = """
    CREATE TABLE IF NOT EXISTS parts (
        name TEXT PRIMARY KEY, lo INTEGER, hi INTEGER,
        rows INTEGER NOT NULL DEFAULT 0,
        min_key INTEGER, max_key INTEGER,
        CHECK ((lo IS NULL AND hi IS NULL) OR
               (lo IS NOT NULL AND hi IS NOT NULL AND lo < hi))
    );
    CREATE UNIQUE INDEX IF NOT EXISTS start ON parts(lo) WHERE lo IS NOT NULL;
    CREATE TABLE IF NOT EXISTS events (
        part TEXT NOT NULL REFERENCES parts(name), event_id INTEGER NOT NULL,
        body BLOB NOT NULL, PRIMARY KEY(part, event_id),
        CHECK (typeof(event_id) = 'integer' AND typeof(body) = 'blob')
    ) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS events_key ON events(event_id);
    CREATE TABLE IF NOT EXISTS defaults (
        name TEXT PRIMARY KEY REFERENCES parts(name)
    );
    CREATE TABLE IF NOT EXISTS attach_job (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        name TEXT NOT NULL, lo INTEGER NOT NULL, hi INTEGER NOT NULL,
        total INTEGER NOT NULL,
        confirmed INTEGER NOT NULL DEFAULT 0,
        last_key INTEGER,
        mode TEXT NOT NULL DEFAULT 'attach'
            CHECK (mode IN ('attach', 'cancel')),
        scan_count INTEGER NOT NULL DEFAULT 0,
        scan_last_key INTEGER
    );
"""


class PartitionConflict(ValueError):
    pass


class NoPartition(LookupError):
    pass


class Table:
    def __init__(self, path):
        self.path = os.fspath(path)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript(_SCHEMA)
            columns = [row[1] for row in db.execute("PRAGMA table_info(parts)")]
            added = False
            for column in ("rows", "min_key", "max_key"):
                if column not in columns:
                    db.execute(f"ALTER TABLE parts ADD COLUMN {column} "
                               f"{_PART_COLUMN_TYPES[column]}")
                    added = True
            if added:
                db.execute("""
                    UPDATE parts SET
                        rows = (SELECT COUNT(*) FROM events
                                WHERE events.part = parts.name),
                        min_key = (SELECT MIN(event_id) FROM events
                                   WHERE events.part = parts.name),
                        max_key = (SELECT MAX(event_id) FROM events
                                   WHERE events.part = parts.name)
                """)

    @contextmanager
    def _transaction(self, *, write=False):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    @contextmanager
    def _attach_lock(self):
        """A cross-process guard for the one attach or cancel in flight."""
        lock_path = self.path + ".attach-lock"
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise PartitionConflict(
                    "another attach or cancel is running") from None
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    @staticmethod
    def _default_name(db):
        row = db.execute("SELECT name FROM defaults LIMIT 1").fetchone()
        return None if row is None else row[0]

    @staticmethod
    def _duplicate():
        return sqlite3.IntegrityError(
            "UNIQUE constraint failed: events.part, events.event_id")

    @staticmethod
    def _validate_online(batch, checkpoint, lo=None, hi=None):
        if lo is not None and (type(lo) is not int or type(hi) is not int
                               or lo >= hi):
            raise ValueError("expected a nonempty integer interval")
        if type(batch) is not int or not 1 <= batch <= MAX_BATCH:
            raise ValueError("batch must be an integer from 1 to 32")
        if not callable(checkpoint):
            raise ValueError("checkpoint must be callable")

    def stage(self, name, rows):
        with self._transaction(write=True) as db:
            db.execute("INSERT INTO parts(name, rows) VALUES (?, 0)", (name,))
            count = 0
            low = high = None

            def payload():
                nonlocal count, low, high
                for key, body in rows:
                    count += 1
                    low = key if low is None or key < low else low
                    high = key if high is None or key > high else high
                    yield name, key, body

            db.executemany("INSERT INTO events VALUES (?, ?, ?)", payload())
            db.execute("""
                UPDATE parts SET rows = ?, min_key = ?, max_key = ? WHERE name = ?
            """, (count, low, high, name))

    def set_default(self, name):
        with self._attach_lock():
            with self._transaction(write=True) as db:
                current = self._default_name(db)
                if current is not None:
                    raise PartitionConflict("a default partition is already set")
                if db.execute("SELECT 1 FROM attach_job WHERE id = 1").fetchone():
                    raise PartitionConflict("an attach is pending")
                part = db.execute("SELECT lo FROM parts WHERE name = ?",
                                  (name,)).fetchone()
                if part is None or part[0] is not None:
                    raise PartitionConflict("partition is not staged")
                owned = db.execute("""
                    SELECT event_id FROM events
                    WHERE part = ? AND EXISTS (
                        SELECT 1 FROM parts
                        WHERE parts.lo IS NOT NULL
                          AND parts.lo <= events.event_id
                          AND parts.hi > events.event_id
                    ) LIMIT 1
                """, (name,)).fetchone()
                if owned is not None:
                    raise PartitionConflict(
                        f"event {owned[0]} already belongs to a live partition")
                db.execute("INSERT INTO defaults(name) VALUES (?)", (name,))
        return None

    def attach(self, name, lo, hi):
        if type(lo) is not int or type(hi) is not int or lo >= hi:
            raise ValueError("expected a nonempty integer interval")
        with self._attach_lock():
            with self._transaction(write=True) as db:
                if db.execute("SELECT 1 FROM attach_job WHERE id = 1").fetchone():
                    raise PartitionConflict("an attach is pending")
                part = db.execute("SELECT lo FROM parts WHERE name = ?",
                                  (name,)).fetchone()
                if part is None or part[0] is not None:
                    raise PartitionConflict("partition is not staged")
                if db.execute("SELECT 1 FROM defaults WHERE name = ?",
                              (name,)).fetchone():
                    raise PartitionConflict("partition is the default")
                if db.execute("SELECT 1 FROM parts WHERE lo < ? AND hi > ?",
                              (hi, lo)).fetchone():
                    raise PartitionConflict("overlapping live range")
                outside = db.execute("""
                    SELECT event_id FROM events
                    WHERE part = ? AND (event_id < ? OR event_id >= ?) LIMIT 1
                """, (name, lo, hi)).fetchone()
                if outside:
                    raise PartitionConflict(
                        f"event {outside[0]} lies outside [{lo}, {hi})")
                default = self._default_name(db)
                if default is not None:
                    clash = db.execute("""
                        SELECT event_id FROM events
                        WHERE part = ? AND event_id >= ? AND event_id < ? LIMIT 1
                    """, (default, lo, hi)).fetchone()
                    if clash is not None:
                        raise PartitionConflict(
                            f"default event {clash[0]} lies inside [{lo}, {hi})")
                db.execute("UPDATE parts SET lo = ?, hi = ? WHERE name = ?",
                           (lo, hi, name))
        return None

    def insert(self, key, body):
        with self._transaction(write=True) as db:
            default = self._default_name(db)
            # Keys already exposed by a live partition or by the default
            # partition may not be written again.
            visible = db.execute("""
                SELECT 1 FROM events e JOIN parts p ON p.name = e.part
                WHERE e.event_id = ? AND (p.lo IS NOT NULL OR e.part = ?) LIMIT 1
            """, (key, default)).fetchone()
            if visible is not None:
                raise self._duplicate()
            job = db.execute("""
                SELECT name FROM attach_job WHERE id = 1
            """).fetchone()
            if job is not None:
                # A staged candidate is still private, but an attempt to write
                # different bytes under one of its keys is refused, whether or
                # not that key has already been confirmed by the scan.
                candidate = db.execute("""
                    SELECT body FROM events WHERE part = ? AND event_id = ?
                """, (job[0], key)).fetchone()
                if candidate is not None and candidate[0] != body:
                    raise PartitionConflict(
                        f"candidate event {key} has different bytes")
            part = db.execute("SELECT name FROM parts WHERE lo <= ? AND hi > ?",
                              (key, key)).fetchone()
            if part is not None:
                db.execute("INSERT INTO events VALUES (?, ?, ?)",
                           (part[0], key, body))
                return part[0]
            if default is not None:
                db.execute("INSERT INTO events VALUES (?, ?, ?)",
                           (default, key, body))
                return default
            raise NoPartition(key)

    def read(self, lo, hi):
        with self._transaction() as db:
            default = self._default_name(db)
            # Default records stay readable inside any range, and identical
            # (key, bytes) rows from a default and a candidate collapse into a
            # single delivered record.
            return db.execute("""
                SELECT e.event_id, e.body
                FROM events e JOIN parts p ON p.name = e.part
                WHERE e.event_id >= ? AND e.event_id < ?
                  AND ((p.lo IS NOT NULL AND p.lo < ? AND p.hi > ?) OR e.part = ?)
                GROUP BY e.event_id, e.body
                ORDER BY e.event_id
            """, (lo, hi, hi, lo, default)).fetchall()

    def attach_online(self, name, lo, hi, batch, checkpoint):
        self._validate_online(batch, checkpoint, lo, hi)
        with self._attach_lock():
            with self._transaction(write=True) as db:
                default = self._default_name(db)
                if default is None:
                    raise PartitionConflict("no default partition")
                part = db.execute("""
                    SELECT lo, rows, min_key, max_key FROM parts WHERE name = ?
                """, (name,)).fetchone()
                if part is None or part[0] is not None:
                    raise PartitionConflict("partition is not staged")
                if db.execute("SELECT 1 FROM defaults WHERE name = ?",
                              (name,)).fetchone():
                    raise PartitionConflict("partition is the default")
                total, low, high = part[1], part[2], part[3]
                if total > MAX_CANDIDATE_ROWS:
                    raise PartitionConflict(
                        f"candidate has more than {MAX_CANDIDATE_ROWS} rows")
                if db.execute("SELECT 1 FROM parts WHERE lo < ? AND hi > ?",
                              (hi, lo)).fetchone():
                    raise PartitionConflict("overlapping live range")
                if low is not None and (low < lo or high >= hi):
                    outside = low if low < lo else high
                    raise PartitionConflict(
                        f"event {outside} lies outside [{lo}, {hi})")
                job = db.execute("""
                    SELECT name, lo, hi, total, mode FROM attach_job WHERE id = 1
                """).fetchone()
                if job is not None:
                    if (job[0], job[1], job[2], job[4]) != (name, lo, hi, "attach"):
                        raise PartitionConflict("another attach is pending")
                    if job[3] != total:
                        raise PartitionConflict("candidate changed while attaching")
                else:
                    db.execute("""
                        INSERT INTO attach_job(id, name, lo, hi, total, mode)
                        VALUES (1, ?, ?, ?, ?, 'attach')
                    """, (name, lo, hi, total))

            while True:
                with self._transaction(write=True) as db:
                    job = db.execute("""
                        SELECT confirmed, last_key, total, mode FROM attach_job
                        WHERE id = 1
                    """).fetchone()
                    if job is None or job[3] != "attach":
                        raise PartitionConflict("attach state changed")
                    confirmed, last_key, total, _ = job
                    if confirmed >= total:
                        self._publish_online(db, name, lo, hi)
                        return None
                    query = """
                        SELECT event_id, body FROM events
                        WHERE part = ?{after} ORDER BY event_id LIMIT ?
                    """.format(after="" if last_key is None
                               else " AND event_id > ?")
                    params = ((name, batch) if last_key is None
                              else (name, last_key, batch))
                    rows = db.execute(query, params).fetchall()
                    if not rows:
                        db.execute("UPDATE attach_job SET confirmed = total "
                                   "WHERE id = 1")
                        self._publish_online(db, name, lo, hi)
                        return None
                    for key, body in rows:
                        if key < lo or key >= hi:
                            raise PartitionConflict(
                                f"event {key} lies outside [{lo}, {hi})")
                        existing = db.execute("""
                            SELECT body FROM events WHERE part = ? AND event_id = ?
                        """, (default, key)).fetchone()
                        if existing is not None and existing[0] != body:
                            raise PartitionConflict(
                                f"candidate event {key} has different bytes")
                    confirmed += len(rows)
                    db.execute("""
                        UPDATE attach_job SET confirmed = ?, last_key = ?
                        WHERE id = 1
                    """, (confirmed, rows[-1][0]))
                # The progress is durable and no write transaction is open,
                # so other processes may stage, insert, and read meanwhile.
                checkpoint(confirmed)

    def _publish_online(self, db, name, lo, hi):
        # Mutation of the range makes every staged candidate row visible in
        # the same transaction.  Identical default/candidate duplicates are
        # collapsed by read's grouping, so no row rewriting is needed here.
        db.execute("DELETE FROM attach_job WHERE id = 1")
        db.execute("UPDATE parts SET lo = ?, hi = ? WHERE name = ?",
                   (lo, hi, name))

    def cancel_attach(self, name, batch, checkpoint):
        self._validate_online(batch, checkpoint)
        with self._attach_lock():
            with self._transaction(write=True) as db:
                job = db.execute("""
                    SELECT name, mode FROM attach_job WHERE id = 1
                """).fetchone()
                if job is None or job[0] != name:
                    raise PartitionConflict("no attach to cancel")
                if job[1] != "cancel":
                    db.execute("""
                        UPDATE attach_job
                        SET mode = 'cancel', scan_count = 0, scan_last_key = NULL
                        WHERE id = 1
                    """)
            while True:
                with self._transaction(write=True) as db:
                    job = db.execute("""
                        SELECT mode, total, scan_count, scan_last_key
                        FROM attach_job WHERE id = 1
                    """).fetchone()
                    if job is None or job[0] != "cancel":
                        raise PartitionConflict("attach state changed")
                    _, total, scan_count, scan_last_key = job
                    if scan_count >= total:
                        db.execute("DELETE FROM attach_job WHERE id = 1")
                        return None
                    query = """
                        SELECT event_id FROM events
                        WHERE part = ?{after} ORDER BY event_id LIMIT ?
                    """.format(after="" if scan_last_key is None
                               else " AND event_id > ?")
                    params = ((name, batch) if scan_last_key is None
                              else (name, scan_last_key, batch))
                    rows = db.execute(query, params).fetchall()
                    if rows:
                        scan_count += len(rows)
                        scan_last_key = rows[-1][0]
                    else:
                        scan_count = total
                    db.execute("""
                        UPDATE attach_job SET scan_count = ?, scan_last_key = ?
                        WHERE id = 1
                    """, (scan_count, scan_last_key))
                checkpoint(scan_count)
