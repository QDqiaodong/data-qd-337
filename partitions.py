"""Staged integer range partitions for an online SQLite-backed event table."""

from contextlib import closing, contextmanager
import fcntl
import hashlib
import os
import re
import sqlite3
import struct

MAX_CANDIDATE_ROWS = 65536
MAX_BATCH = 32

# Key-range logical change subscriptions.
MAX_SUBSCRIPTIONS = 2
MAX_POLL_LIMIT = 32
MIN_SUBSCRIPTION_CAPACITY = 16
MAX_SUBSCRIPTION_CAPACITY = 64 * 1024 * 1024
_SUBSCRIPTION_NAME_RE = re.compile(r"[A-Za-z0-9-]{1,32}\Z")

# Cold-archive limits from the archive contract.
MAX_ARCHIVE_KEYS = 1024
MAX_ARCHIVE_BODY = 64 * 1024
MAX_ARCHIVE_PAGE_LIMIT = 32
MAX_ARCHIVE_IDS_LIFETIME = 4096
MAX_UNCONFIRMED_ARCHIVES = 4
_ARCHIVE_ID_RE = re.compile(r"[A-Za-z0-9-]{1,32}\Z")
_ARCHIVE_FRAME = struct.Struct(">qI")
_SQLITE_INT_MIN = -(1 << 63)
_SQLITE_INT_MAX = (1 << 63) - 1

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
        body BLOB NOT NULL, inst INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(part, event_id),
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
    CREATE TABLE IF NOT EXISTS archives (
        archive_id TEXT PRIMARY KEY,
        part TEXT NOT NULL, lo INTEGER NOT NULL, hi INTEGER NOT NULL,
        count INTEGER NOT NULL, digest BLOB NOT NULL,
        status TEXT NOT NULL DEFAULT 'sealed'
            CHECK (status IN ('sealed', 'confirmed'))
    );
    CREATE TABLE IF NOT EXISTS archive_copies (
        archive_id TEXT NOT NULL,
        event_key INTEGER NOT NULL,
        part TEXT NOT NULL,
        inst INTEGER NOT NULL,
        PRIMARY KEY (archive_id, event_key, part, inst)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS inst_seq (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        next_inst INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS subs (
        name TEXT PRIMARY KEY,
        lo INTEGER NOT NULL,
        hi INTEGER NOT NULL,
        capacity INTEGER NOT NULL,
        ack_seq INTEGER,
        ack_key INTEGER,
        CHECK (lo < hi),
        CHECK (capacity >= 16 AND capacity <= 67108864)
    );
    CREATE TABLE IF NOT EXISTS sub_events (
        sub TEXT NOT NULL,
        seq INTEGER NOT NULL,
        event_key INTEGER NOT NULL,
        body BLOB,
        cost INTEGER NOT NULL,
        PRIMARY KEY (sub, seq, event_key)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS change_seq (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        next_seq INTEGER NOT NULL
    );
"""


class PartitionConflict(ValueError):
    pass


class Backpressure(PartitionConflict):
    """A subscription's unacked backlog would exceed its byte quota.

    Raised inside the producing transaction after all legacy validation has
    passed; the transaction rolls back so the real-time change and every
    subscription queue stay consistent.
    """


class NoPartition(LookupError):
    pass


class Table:
    def __init__(self, path):
        self.path = os.fspath(path)
        self.archive_dir = self.path + ".archives"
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
            event_columns = [row[1]
                              for row in db.execute("PRAGMA table_info(events)")]
            if "inst" not in event_columns:
                # Rows created by older versions share the legacy token 0;
                # new inserts receive a fresh monotonic token.
                db.execute(
                    "ALTER TABLE events ADD COLUMN inst INTEGER NOT NULL "
                    "DEFAULT 0")
            # Persistent, never-reused instance token generator.  Deriving
            # tokens from MAX(events.inst) could recycle a token after the
            # last row of a key/table is deleted and reinserted.
            db.execute(
                "INSERT OR IGNORE INTO inst_seq(id, next_inst) "
                "VALUES (1, 1)")
            # Persistent monotonic commit sequence shared by every record of
            # one effective change across all subscriptions.
            db.execute(
                "INSERT OR IGNORE INTO change_seq(id, next_seq) "
                "VALUES (1, 1)")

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
    def _next_inst_block(db, count):
        """Reserve ``count`` never-reused instance tokens in a write tx.

        Returns the first token; tokens are ``start .. start + count - 1``.
        The caller already holds a write transaction (BEGIN IMMEDIATE), so
        the read/update of the one-row sequence cannot race another writer.
        """
        start = db.execute(
            "SELECT next_inst FROM inst_seq WHERE id = 1").fetchone()[0]
        db.execute("UPDATE inst_seq SET next_inst = ? WHERE id = 1",
                   (start + count,))
        return start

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
            start_inst = db.execute(
                "SELECT next_inst FROM inst_seq WHERE id = 1").fetchone()[0]

            def payload():
                nonlocal count, low, high
                for key, body in rows:
                    count += 1
                    low = key if low is None or key < low else low
                    high = key if high is None or key > high else high
                    yield name, key, body, start_inst + count - 1

            db.executemany(
                "INSERT INTO events(part, event_id, body, inst) "
                "VALUES (?, ?, ?, ?)", payload())
            # Advance the persistent token sequence over the whole batch.
            db.execute("UPDATE inst_seq SET next_inst = ? WHERE id = 1",
                       (start_inst + count,))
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
                # Publishing the default makes every staged row of this
                # partition visible for the first time.
                default_rows = db.execute(
                    "SELECT event_id, body FROM events WHERE part = ? "
                    "ORDER BY event_id", (name,)).fetchall()
                self._emit_subscription_changes(db, default_rows)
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
                published_rows = db.execute(
                    "SELECT event_id, body FROM events WHERE part = ? "
                    "ORDER BY event_id", (name,)).fetchall()
                self._emit_subscription_changes(db, published_rows)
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
            inst = self._next_inst_block(db, 1)
            part = db.execute("SELECT name FROM parts WHERE lo <= ? AND hi > ?",
                              (key, key)).fetchone()
            routed_to = None
            if part is not None:
                db.execute(
                    "INSERT INTO events(part, event_id, body, inst) "
                    "VALUES (?, ?, ?, ?)",
                    (part[0], key, body, inst))
                routed_to = part[0]
            elif default is not None:
                db.execute(
                    "INSERT INTO events(part, event_id, body, inst) "
                    "VALUES (?, ?, ?, ?)",
                    (default, key, body, inst))
                routed_to = default
            else:
                raise NoPartition(key)
            # The duplicate check above guarantees this key was not logically
            # visible, so this write is its first visibility.
            self._emit_subscription_changes(db, [(key, body)])
            return routed_to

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
        # Subscription bookkeeping is only needed when someone is listening;
        # the legacy publish path keeps its original tiny VM footprint.
        if db.execute("SELECT 1 FROM subs LIMIT 1").fetchone() is None:
            return
        default = self._default_name(db)
        candidate_rows = db.execute(
            "SELECT event_id, body FROM events WHERE part = ? "
            "ORDER BY event_id", (name,)).fetchall()
        default_pairs = set()
        if default is not None:
            # Range-scoped scan through the (part, event_id) primary key.
            # A same-key, same-byte default copy written before publication
            # (including during a scan callback) is the same logical record:
            # its first visibility already produced the subscription delivery,
            # so the publication emits no second copy for that key.
            default_rows = db.execute("""
                SELECT event_id, body FROM events
                WHERE part = ? AND event_id >= ? AND event_id < ?
            """, (default, lo, hi)).fetchall()
            default_pairs = {(key, body) for key, body in default_rows}
        changes = [(key, body) for key, body in candidate_rows
                   if (key, body) not in default_pairs]
        self._emit_subscription_changes(db, changes)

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

    # ------------------------------------------------------------------
    # Key-range logical change subscriptions
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_subscription_name(name):
        if not isinstance(name, str) or \
                _SUBSCRIPTION_NAME_RE.fullmatch(name) is None:
            raise ValueError(
                "subscription name must be 1..32 ASCII letters, "
                "digits or hyphens")

    def _alloc_change_seq(self, db):
        """Allocate one persistent commit seq inside the current write tx."""
        seq = db.execute(
            "SELECT next_seq FROM change_seq WHERE id = 1").fetchone()[0]
        db.execute("UPDATE change_seq SET next_seq = ? WHERE id = 1",
                   (seq + 1,))
        return seq

    @staticmethod
    def _unacked_cost(db, sub_name, ack_seq, ack_key):
        if ack_seq is None:
            row = db.execute(
                "SELECT COALESCE(SUM(cost), 0) FROM sub_events "
                "WHERE sub = ?", (sub_name,)).fetchone()
        else:
            row = db.execute("""
                SELECT COALESCE(SUM(cost), 0) FROM sub_events
                WHERE sub = ?
                  AND (seq > ? OR (seq = ? AND event_key > ?))
            """, (sub_name, ack_seq, ack_seq, ack_key)).fetchone()
        return int(row[0])

    def _emit_subscription_changes(self, db, changes):
        """Record one shared-seq delivery per matching subscription.

        ``changes`` is an ordered sequence of ``(key, body)`` pairs for the
        single effective commit running in ``db``; ``body is None`` marks a
        logical deletion.  Every inserted row for this call uses the same
        seq, and each subscription only sees keys in its half-open range.

        Quota is judged against the currently unacked prefix *before* any
        row is inserted.  Raising ``Backpressure`` aborts the caller's
        transaction, so the real-time mutation and all subscription queues
        roll back together.
        """
        subs = db.execute("""
            SELECT name, lo, hi, capacity, ack_seq, ack_key
            FROM subs ORDER BY name
        """).fetchall()
        if not subs:
            return
        change_list = list(changes)
        if not change_list:
            return

        planned = []
        for name, lo, hi, capacity, ack_seq, ack_key in subs:
            rows = []
            added_cost = 0
            for key, body in change_list:
                if lo <= key < hi:
                    # Each unacked record bills 16 bytes of framing plus the
                    # raw body; a deletion (body NULL) bills exactly 16.
                    cost = 16 if body is None else 16 + len(body)
                    rows.append((key, body, cost))
                    added_cost += cost
            if not rows:
                continue
            used_cost = self._unacked_cost(db, name, ack_seq, ack_key)
            if used_cost + added_cost > capacity:
                raise Backpressure(
                    f"subscription {name!r} quota {capacity} bytes exceeded: "
                    f"{used_cost} unacked plus {added_cost} newly added")
            planned.append((name, rows))

        if not planned:
            return
        seq = self._alloc_change_seq(db)
        for name, rows in planned:
            db.executemany("""
                INSERT INTO sub_events(sub, seq, event_key, body, cost)
                VALUES (?, ?, ?, ?, ?)
            """, [(name, seq, key, body, cost)
                  for key, body, cost in rows])

    def subscribe(self, name, lo, hi, capacity):
        """Register a persistent ``[lo, hi)`` change subscription.

        Returns ``None``.  Only logical changes committed after this call
        are delivered.  At most two distinct subscription names may exist
        per database, and none may be registered while an attach/cancel is
        running or a recorded online-attach job is unresolved.
        """
        self._validate_subscription_name(name)
        lo = self._validate_sqlite_int(lo, "lo")
        hi = self._validate_sqlite_int(hi, "hi")
        if lo >= hi:
            raise ValueError("expected a nonempty integer interval")
        if type(capacity) is not int or not (
                MIN_SUBSCRIPTION_CAPACITY <= capacity
                <= MAX_SUBSCRIPTION_CAPACITY):
            raise ValueError(
                "capacity must be a non-boolean integer from 16 to "
                "64 MiB (67108864) bytes")

        # The attach lock covers a live attach/cancel in this or another
        # process; the durable attach_job row covers a process that exited
        # mid-attach (or a paused cancellation).
        with self._attach_lock():
            with self._transaction(write=True) as db:
                if db.execute(
                        "SELECT 1 FROM attach_job WHERE id = 1").fetchone():
                    raise PartitionConflict(
                        "an attach or cancellation is pending")
                if db.execute("SELECT 1 FROM subs WHERE name = ?",
                             (name,)).fetchone():
                    raise PartitionConflict(
                        f"subscription name {name!r} is already used")
                if db.execute(
                        "SELECT COUNT(*) FROM subs").fetchone()[0] \
                        >= MAX_SUBSCRIPTIONS:
                    raise PartitionConflict(
                        f"at most {MAX_SUBSCRIPTIONS} subscriptions may be "
                        "registered per database")
                watermark = db.execute(
                    "SELECT next_seq FROM change_seq WHERE id = 1"
                ).fetchone()[0]
                # Consume the registration's own sequence so every delivery
                # seq is strictly newer than the registration commit.
                db.execute(
                    "UPDATE change_seq SET next_seq = ? WHERE id = 1",
                    (watermark + 1,))
                db.execute("""
                    INSERT INTO subs(
                        name, lo, hi, capacity, ack_seq, ack_key)
                    VALUES (?, ?, ?, ?, NULL, NULL)
                """, (name, lo, hi, capacity))
        return None

    def poll(self, name, limit):
        """Return up to ``limit`` ``(seq, key, body)`` unacked records.

        Records come from the unacknowledged head in ``(seq, key)`` order;
        inserts carry the raw body and logical deletions carry ``body=None``.
        """
        self._validate_subscription_name(name)
        if type(limit) is not int or not 1 <= limit <= MAX_POLL_LIMIT:
            raise ValueError("limit must be a non-boolean integer "
                             "from 1 to 32")
        with self._transaction() as db:
            sub = db.execute(
                "SELECT ack_seq, ack_key FROM subs WHERE name = ?",
                (name,)).fetchone()
            if sub is None:
                raise PartitionConflict(
                    f"unknown subscription {name!r}")
            ack_seq, ack_key = sub
            if ack_seq is None:
                rows = db.execute("""
                    SELECT seq, event_key, body FROM sub_events
                    WHERE sub = ?
                    ORDER BY seq, event_key
                    LIMIT ?
                """, (name, limit)).fetchall()
            else:
                rows = db.execute("""
                    SELECT seq, event_key, body FROM sub_events
                    WHERE sub = ?
                      AND (seq > ? OR (seq = ? AND event_key > ?))
                    ORDER BY seq, event_key
                    LIMIT ?
                """, (name, ack_seq, ack_seq, ack_key, limit)).fetchall()
        return [(seq, key, None if body is None else bytes(body))
                for seq, key, body in rows]

    def ack(self, name, through):
        """Acknowledge the whole prefix through cursor ``(seq, key)``.

        The cursor must name a delivered, currently unacked record.  A
        repeated or earlier cursor acknowledges nothing and returns
        ``None``; a cursor that never named a delivery raises
        ``PartitionConflict``.  Acking releases only this subscription's
        quota.
        """
        self._validate_subscription_name(name)
        if not isinstance(through, (tuple, list)) or len(through) != 2:
            raise ValueError("through must be a (seq, key) cursor")
        through_seq = self._validate_sqlite_int(through[0], "seq")
        through_key = self._validate_sqlite_int(through[1], "key")
        with self._transaction(write=True) as db:
            sub = db.execute(
                "SELECT ack_seq, ack_key FROM subs WHERE name = ?",
                (name,)).fetchone()
            if sub is None:
                raise PartitionConflict(
                    f"unknown subscription {name!r}")
            ack_seq, ack_key = sub
            cursor = db.execute("""
                SELECT 1 FROM sub_events
                WHERE sub = ? AND seq = ? AND event_key = ?
            """, (name, through_seq, through_key)).fetchone()
            if cursor is None:
                raise PartitionConflict(
                    "ack cursor does not name a subscription record")
            if ack_seq is not None and \
                    (through_seq, through_key) <= (ack_seq, ack_key):
                # Duplicate ack of the frontier or an earlier prefix cursor.
                return None
            db.execute(
                "UPDATE subs SET ack_seq = ?, ack_key = ? WHERE name = ?",
                (through_seq, through_key, name))
        return None

    # ------------------------------------------------------------------
    # Cold archives: seal a fixed visible cut of one published partition,
    # page the immutable archive, and retire the exact cut instances.
    # ------------------------------------------------------------------

    @contextmanager
    def _archive_lock(self):
        """Cross-process guard for the single seal/retire in flight."""
        lock_path = self.path + ".archive-lock"
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise PartitionConflict(
                    "another seal or retire is running") from None
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    @staticmethod
    def _validate_archive_id(archive_id):
        if not isinstance(archive_id, str) or \
                _ARCHIVE_ID_RE.fullmatch(archive_id) is None:
            raise ValueError(
                "archive_id must be 1..32 ASCII letters, digits or hyphens")

    @staticmethod
    def _validate_sqlite_int(value, name, *, allow_none=False):
        if allow_none and value is None:
            return None
        # `type(...) is int` rejects bool and other integer-like values.
        if type(value) is not int or \
                value < _SQLITE_INT_MIN or value > _SQLITE_INT_MAX:
            raise ValueError(f"{name} must be a SQLite signed integer")
        return value

    def _archive_file_paths(self, archive_id):
        final_path = os.path.join(self.archive_dir, archive_id + ".arc")
        tmp_path = os.path.join(self.archive_dir, archive_id + ".tmp")
        return final_path, tmp_path

    @staticmethod
    def _archive_digest_frame(key, body):
        return _ARCHIVE_FRAME.pack(key, len(body)) + body

    def seal(self, archive_id, part, lo, hi, *, on_cut=None):
        """Fix a visible cut of ``[lo, hi)`` inside published ``part``.

        Returns ``(logical_count, sha256_digest)``.  The archive payload is
        a concatenation of ``struct.pack('>qI', key, len(body)) + body``
        frames in ascending key order, with identical ``(key, body)``
        physical copies collapsed to one record.
        """
        self._validate_archive_id(archive_id)
        lo = self._validate_sqlite_int(lo, "lo")
        hi = self._validate_sqlite_int(hi, "hi")
        if lo >= hi:
            raise ValueError("expected a nonempty integer interval")
        if on_cut is not None and not callable(on_cut):
            raise ValueError("on_cut must be callable")
        if type(part) is not str or not part:
            raise ValueError("part must be a partition name")

        with self._archive_lock():
            # Resolve idempotency / lifecycle / range state before taking
            # the cut.  The lock makes seal/retire serialization global.
            with self._transaction() as db:
                existing = db.execute(
                    "SELECT part, lo, hi, count, digest, status "
                    "FROM archives WHERE archive_id = ?",
                    (archive_id,)).fetchone()
                if existing is not None:
                    _part, _lo, _hi, count, digest, status = existing
                    if status == "confirmed":
                        raise PartitionConflict(
                            "confirmed archive id cannot be sealed again")
                    if (_part, _lo, _hi) != (part, lo, hi):
                        raise PartitionConflict(
                            "archive id is already used with different "
                            "parameters")
                    # Successful retry with the same parameters returns the
                    # original result and never invokes on_cut again.
                    return count, bytes(digest)

                id_total = db.execute(
                    "SELECT COUNT(*) FROM archives").fetchone()[0]
                if id_total >= MAX_ARCHIVE_IDS_LIFETIME:
                    raise PartitionConflict(
                        f"at most {MAX_ARCHIVE_IDS_LIFETIME} archive ids "
                        "may be used per database")
                open_total = db.execute(
                    "SELECT COUNT(*) FROM archives WHERE status = 'sealed'"
                ).fetchone()[0]
                if open_total >= MAX_UNCONFIRMED_ARCHIVES:
                    raise PartitionConflict(
                        f"at most {MAX_UNCONFIRMED_ARCHIVES} unconfirmed "
                        "archives may exist")
                part_row = db.execute(
                    "SELECT lo, hi FROM parts WHERE name = ?",
                    (part,)).fetchone()
                if part_row is None or part_row[0] is None:
                    raise PartitionConflict(
                        f"partition {part!r} is not a published range")
                part_lo, part_hi = part_row
                if lo < part_lo or hi > part_hi:
                    raise PartitionConflict(
                        f"interval [{lo}, {hi}) is not fully contained in "
                        f"partition {part!r} range [{part_lo}, {part_hi})")
                default = self._default_name(db)

            os.makedirs(self.archive_dir, exist_ok=True)
            final_path, tmp_path = self._archive_file_paths(archive_id)
            hasher = hashlib.sha256()
            copies = []
            count = 0
            try:
                # Stream the cut straight from one consistent statement into
                # the staging file and the digest; bodies are never held in
                # bulk so a full 1024 x 64 KiB archive fits a 64 MiB AS.
                with open(tmp_path, "wb") as out:
                    cut_db = sqlite3.connect(self.path)
                    try:
                        cut_db.execute("PRAGMA cache_size = -512")
                        # Drive the range scan through events_key so the rows
                        # come out in event_id order without a temp B-tree
                        # sort (which would spill BLOB-bearing rows to temp
                        # files and inflate write bytes and memory).  On a
                        # WITHOUT ROWID table the secondary index also carries
                        # the primary key (part, event_id).
                        cursor = cut_db.execute("""
                            SELECT e.event_id, e.body, e.part, e.inst
                            FROM events e INDEXED BY events_key
                            WHERE e.event_id >= ? AND e.event_id < ?
                              AND e.part IN (?, ?)
                            ORDER BY e.event_id
                        """, (lo, hi, part, default))
                        current_key = None
                        seen_bodies = None
                        for key, body, source_part, inst in cursor:
                            if key != current_key:
                                current_key = key
                                seen_bodies = set()
                            # Every physical copy is tracked for retirement,
                            # including identical duplicates of one instance.
                            copies.append((archive_id, key, source_part, inst))
                            if body in seen_bodies:
                                continue
                            seen_bodies.add(body)
                            if len(body) > MAX_ARCHIVE_BODY:
                                raise PartitionConflict(
                                    "archive body exceeds 64 KiB")
                            count += 1
                            if count > MAX_ARCHIVE_KEYS:
                                raise PartitionConflict(
                                    f"archive contains more than "
                                    f"{MAX_ARCHIVE_KEYS} keys")
                            frame = self._archive_digest_frame(key, body)
                            hasher.update(frame)
                            out.write(frame)
                    finally:
                        cut_db.close()

                digest = hasher.digest()
                # The cut is fixed and no SQLite lock/connection is held.
                # The archive is not readable until the metadata commit.
                if on_cut is not None:
                    on_cut()

                os.replace(tmp_path, final_path)
                with self._transaction(write=True) as db:
                    db.execute("""
                        INSERT INTO archives(
                            archive_id, part, lo, hi, count, digest, status)
                        VALUES (?, ?, ?, ?, ?, ?, 'sealed')
                    """, (archive_id, part, lo, hi, count, digest))
                    db.executemany("""
                        INSERT INTO archive_copies(
                            archive_id, event_key, part, inst)
                        VALUES (?, ?, ?, ?)
                    """, copies)
            except BaseException:
                # A callback exception or process exit leaves no committed
                # archive; remove the staging file so a same-name retry
                # re-takes the cut cleanly.  os._exit bypasses this cleanup
                # and the deterministic .tmp path is truncated on retry.
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise

            return count, digest

    def archive_page(self, archive_id, after, limit):
        """Return up to ``limit`` ``(key, body)`` records with key > after.

        ``after is None`` starts from the first key.  Only successfully
        sealed, not-yet-retired archives are pageable.
        """
        self._validate_archive_id(archive_id)
        after = self._validate_sqlite_int(after, "after", allow_none=True)
        if type(limit) is not int or not 1 <= limit <= MAX_ARCHIVE_PAGE_LIMIT:
            raise ValueError("limit must be an integer from 1 to 32")

        with self._transaction() as db:
            row = db.execute(
                "SELECT status FROM archives WHERE archive_id = ?",
                (archive_id,)).fetchone()
        if row is None or row[0] != "sealed":
            raise PartitionConflict("archive is not readable")

        final_path, _tmp = self._archive_file_paths(archive_id)
        records = []
        try:
            with open(final_path, "rb") as archive:
                while len(records) < limit:
                    header = archive.read(_ARCHIVE_FRAME.size)
                    if not header:
                        break
                    if len(header) != _ARCHIVE_FRAME.size:
                        raise PartitionConflict("archive payload is truncated")
                    key, length = _ARCHIVE_FRAME.unpack(header)
                    body = archive.read(length)
                    if len(body) != length:
                        raise PartitionConflict("archive payload is truncated")
                    if after is not None and key <= after:
                        continue
                    records.append((key, body))
        except FileNotFoundError:
            raise PartitionConflict("archive is not readable") from None
        return records

    def retire(self, archive_id, digest):
        """Confirm an archive with the receiver-computed digest and retire
        the cut instances that are still live.

        Returns the number of distinct logical keys actually cleared.
        Same-digest retries after confirmation return 0.
        """
        self._validate_archive_id(archive_id)
        with self._archive_lock():
            with self._transaction(write=True) as db:
                row = db.execute(
                    "SELECT digest, status FROM archives WHERE archive_id = ?",
                    (archive_id,)).fetchone()
                if row is None:
                    raise PartitionConflict("archive is not readable")
                stored_digest, status = row
                if digest != stored_digest:
                    raise PartitionConflict("archive digest mismatch")
                if status == "confirmed":
                    retired_count = 0
                else:
                    copies = db.execute("""
                        SELECT event_key, part, inst
                        FROM archive_copies
                        WHERE archive_id = ?
                    """, (archive_id,)).fetchall()
                    retired_keys = set()
                    for key, source_part, inst in copies:
                        # Match the exact physical generation captured by the
                        # cut: a later reinsert of the same key (even with the
                        # same bytes) carries a new inst and is untouched.
                        deleted = db.execute(
                            "DELETE FROM events "
                            "WHERE part = ? AND event_id = ? AND inst = ?",
                            (source_part, key, inst))
                        if deleted.rowcount > 0:
                            retired_keys.add(key)
                    db.execute(
                        "DELETE FROM archive_copies WHERE archive_id = ?",
                        (archive_id,))
                    db.execute(
                        "UPDATE archives SET status = 'confirmed' "
                        "WHERE archive_id = ?",
                        (archive_id,))
                    retired_count = len(retired_keys)

                    # Deliver a deletion only for keys whose last visible
                    # logical copy is gone.  A key that still has a captured
                    # or post-cut live row (another physical generation) did
                    # not disappear and produces no event.
                    default = self._default_name(db)
                    disappeared = []
                    for key in sorted(retired_keys):
                        still_visible = db.execute("""
                            SELECT 1 FROM events e JOIN parts p ON p.name = e.part
                            WHERE e.event_id = ?
                              AND (p.lo IS NOT NULL OR e.part = ?) LIMIT 1
                        """, (key, default)).fetchone()
                        if still_visible is None:
                            disappeared.append((key, None))
                    self._emit_subscription_changes(db, disappeared)

            # The metadata transition is committed and paging is revoked;
            # reclaim the immutable payload so directory growth stays bounded.
            # A concurrent page that opened the file first keeps its fd valid
            # on Linux; new pages see the confirmed row and are refused.
            final_path, _tmp = self._archive_file_paths(archive_id)
            try:
                os.unlink(final_path)
            except FileNotFoundError:
                pass
            return retired_count
