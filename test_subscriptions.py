"""Key-range logical change subscriptions for ``Table``.

Covers registration validation/conflicts, persistent ordered delivery and
prefix acks, quota billing and atomic Backpressure, the visibility/dedup
rules for every entry point, archive-driven deletion/reinsertion, and the
end-to-end acceptance scenario with the VM step budget.
"""

import multiprocessing
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock
import unittest

from partitions import (
    Backpressure, NoPartition, PartitionConflict, Table,
)

CANDIDATE_COUNT = 2048
BATCH = 8
CAP_A = 17 * CANDIDATE_COUNT + 32
CAP_B = 34


class StepCounter:
    def __init__(self):
        self.steps = 0

    def handler(self):
        self.steps += 1
        return 0


@contextmanager
def instrument(counter):
    real_connect = sqlite3.connect

    def connect(*args, **kwargs):
        connection = real_connect(*args, **kwargs)
        connection.set_progress_handler(counter.handler, 1)
        return connection

    with mock.patch.object(sqlite3, "connect", connect):
        yield


def _run_process(target, *args):
    ctx = multiprocessing.get_context("fork")
    process = ctx.Process(target=target, args=args)
    process.start()
    process.join()
    return process.exitcode


def _attach_then_exit(path, stop_at=8, count=2048):
    def checkpoint(confirmed):
        if confirmed >= stop_at:
            os._exit(9)

    Table(path).attach_online("cand", 0, count, BATCH, checkpoint)


def _writer_twice(path):
    table = Table(path)
    assert table.insert(0, b"c") == "dflt"
    assert table.insert(3000, b"Z" * 32) == "dflt"


def _accept_attach_child(path):
    def checkpoint(confirmed):
        if confirmed >= BATCH:
            ctx = multiprocessing.get_context("fork")
            writer = ctx.Process(target=_writer_twice, args=(path,))
            writer.start()
            writer.join()
            assert writer.exitcode == 0
            os._exit(9)

    Table(path).attach_online("cand", 0, CANDIDATE_COUNT, BATCH, checkpoint)


def _attach_pause(path, ready, release):
    def checkpoint(confirmed):
        if confirmed >= BATCH:
            ready.set()
            release.wait(20)

    Table(path).attach_online("cand", 0, 20, BATCH, checkpoint)


def build_subscription_fixture(path, *, candidates=2048):
    table = Table(path)
    table.stage("dflt", [])
    assert table.set_default("dflt") is None
    table.stage("cand", [(k, b"c") for k in range(candidates)])
    cap_a = 17 * candidates + 32 if candidates == CANDIDATE_COUNT \
        else 17 * candidates + 32
    assert table.subscribe("A", 0, 4096, cap_a) is None
    assert table.subscribe("B", 0, 2, CAP_B) is None
    return table


class ValidationTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.directory = folder.name
        self.path = str(Path(folder.name) / "events.db")
        self.table = Table(self.path)

    def test_valid_names_are_accepted_and_return_none(self):
        for i, name in enumerate(("A", "a", "0", "abc-123", "-x", "x" * 32)):
            path = str(Path(self.directory) / f"name-{i}.db")
            table = Table(path)
            self.assertIsNone(table.subscribe(name, 0, 10, 16))
            self.assertEqual(table.poll(name, 1), [])

    def test_name_must_be_ascii_alnum_hyphen_1_to_32(self):
        for bad in ("", "a" * 33, "bad name", "a.b", "a/b", "é",
                     "a_b", 1, None, b"A", ["A"]):
            path = str(Path(self.directory) / f"bad-{type(bad).__name__}-{id(bad)}.db")
            with self.assertRaises(ValueError):
                Table(path).subscribe(bad, 0, 10, 100)

    def test_key_bounds_must_be_non_boolean_sqlite_ints_and_ordered(self):
        for lo, hi in ((True, 10), (0, True), (0.0, 10), ("0", 10),
                       (10**64, 20), (-(1 << 64), 10), (10, 10),
                       (20, 10), (None, 10)):
            with self.assertRaises(ValueError):
                self.table.subscribe("N", lo, hi, 100)
        self.assertIsNone(self.table.subscribe(
            "edge", -(1 << 63), (1 << 63) - 1, 64 * 1024 * 1024))

    def test_capacity_bounds_and_bool_rejection(self):
        for cap in (15, 64 * 1024 * 1024 + 1, True, False, 1.5, "32",
                    None, 10**100):
            with self.assertRaises(ValueError):
                self.table.subscribe("cap", 0, 10, cap)
        self.assertIsNone(self.table.subscribe("lo", 0, 10, 16))
        hi_path = str(Path(self.directory) / "caphi.db")
        self.assertIsNone(Table(hi_path).subscribe(
            "hi", 0, 10, 64 * 1024 * 1024))

    def test_poll_limit_validation(self):
        self.table.subscribe("A", 0, 10, 1000)
        for limit in (0, 33, True, False, 1.0, "8", None):
            with self.assertRaises(ValueError):
                self.table.poll("A", limit)
        self.assertEqual(self.table.poll("A", 1), [])
        self.assertEqual(self.table.poll("A", 32), [])

    def test_ack_cursor_shape_and_types(self):
        self.table.subscribe("A", 0, 10, 1000)
        for through in (None, (1,), (1, 2, 3), "1,2", (True, 1),
                        (1, False), (1.0, 2), ("1", 2)):
            with self.assertRaises(ValueError):
                self.table.ack("A", through)

    def test_unknown_subscription_is_conflict(self):
        with self.assertRaises(PartitionConflict):
            self.table.poll("ghost", 1)
        with self.assertRaises(PartitionConflict):
            self.table.ack("ghost", (1, 0))
        with self.assertRaises(PartitionConflict):
            self.table.poll("nope", 32)


class RegistrationConflictTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")
        self.table = Table(self.path)
        self.table.stage("dflt", [])
        self.table.set_default("dflt")

    def test_at_most_two_distinct_names_and_name_reuse(self):
        self.assertIsNone(self.table.subscribe("A", 0, 10, 100))
        self.assertIsNone(self.table.subscribe("B", 0, 10, 100))
        with self.assertRaisesRegex(PartitionConflict, "at most 2"):
            self.table.subscribe("C", 0, 10, 100)
        with self.assertRaisesRegex(PartitionConflict, "already used"):
            self.table.subscribe("A", 0, 20, 100)

    def test_subscribe_blocked_by_live_attach_lock(self):
        self.table.stage("cand", [(k, b"c") for k in range(20)])
        ctx = multiprocessing.get_context("fork")
        ready = ctx.Event()
        release = ctx.Event()
        child = ctx.Process(target=_attach_pause,
                            args=(self.path, ready, release))
        child.start()
        try:
            self.assertTrue(ready.wait(15))
            with self.assertRaises(PartitionConflict):
                self.table.subscribe("A", 0, 100, 1000)
        finally:
            release.set()
            child.join(20)
        self.assertEqual(child.exitcode, 0, child.exitcode)
        self.assertIsNone(self.table.subscribe("A", 0, 100, 1000))

    def test_subscribe_blocked_by_unresolved_job_after_process_exit(self):
        self.table.stage("cand", [(k, b"c") for k in range(2048)])
        self.assertEqual(_run_process(_attach_then_exit, self.path, 8, 2048), 9)
        with self.assertRaisesRegex(PartitionConflict, "pending"):
            Table(self.path).subscribe("A", 0, 2048, 100000)
        seen = []
        self.assertIsNone(
            self.table.cancel_attach("cand", 8, seen.append))
        self.assertEqual(seen[0], 8)
        self.assertEqual(seen[-1], 2048)
        self.assertIsNone(self.table.subscribe("A", 0, 2048, 100000))


class BasicDeliveryAndAckTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")
        self.table = Table(self.path)
        self.table.stage("dflt", [])
        self.table.set_default("dflt")
        self.table.subscribe("A", 0, 100, 100000)
        self.table.subscribe("B", 0, 10, 100000)

    def test_insert_delivery_shape_raw_bytes_and_range_filter(self):
        self.assertEqual(self.table.insert(5, b"\x00\x01\x02"), "dflt")
        self.assertEqual(self.table.insert(50, b"out"), "dflt")
        page = self.table.poll("A", 32)
        self.assertEqual(len(page), 2)
        seq5, key5, body5 = page[0]
        self.assertEqual((key5, body5), (5, b"\x00\x01\x02"))
        self.assertIsInstance(seq5, int)
        self.assertEqual(page[1][1:], (50, b"out"))
        self.assertEqual(self.table.poll("B", 32),
                         [(seq5, 5, b"\x00\x01\x02")])
        self.assertEqual(Table(self.path).poll("A", 32), page)

    def test_same_commit_shares_seq_across_subs_and_orders_by_seq_key(self):
        path = self.path + ".share"
        table = Table(path)
        table.stage("wide", [(30, b"x"), (1, b"a"), (5, b"b")])
        table.subscribe("A", 0, 100, 100000)
        table.subscribe("B", 0, 10, 100000)
        self.assertIsNone(table.set_default("wide"))
        a_page = table.poll("A", 32)
        b_page = table.poll("B", 32)
        self.assertEqual([(k, b) for _s, k, b in a_page],
                         [(1, b"a"), (5, b"b"), (30, b"x")])
        self.assertEqual([(k, b) for _s, k, b in b_page],
                         [(1, b"a"), (5, b"b")])
        self.assertEqual(len({s for s, _k, _b in a_page}), 1)
        shared_seq = a_page[0][0]
        self.assertEqual({s for s, _k, _b in b_page}, {shared_seq})

    def test_poll_limit_and_prefix_ack_idempotency(self):
        for key in range(1, 6):
            self.table.insert(key, b"x")
        first = self.table.poll("A", 2)
        self.assertEqual([k for _s, k, _b in first], [1, 2])
        self.assertEqual([k for _s, k, _b in self.table.poll("A", 2)], [1, 2])
        self.assertIsNone(self.table.ack("A", first[-1][:2]))
        rest = self.table.poll("A", 32)
        self.assertEqual([k for _s, k, _b in rest], [3, 4, 5])
        self.assertIsNone(self.table.ack("A", first[-1][:2]))
        self.assertIsNone(self.table.ack("A", first[0][:2]))
        with self.assertRaises(PartitionConflict):
            self.table.ack("A", (first[0][0], 999999))
        self.assertIsNone(self.table.ack("A", rest[-1][:2]))
        self.assertEqual(Table(self.path).poll("A", 32), [])

    def test_unacked_prefix_redelivers_after_reopen(self):
        self.table.insert(1, b"one")
        self.table.insert(2, b"two")
        self.table.insert(3, b"three")
        early = self.table.poll("A", 2)
        self.table.ack("A", early[-1][:2])
        reopened = Table(self.path)
        self.assertEqual([(k, b) for _s, k, b in reopened.poll("A", 32)],
                         [(3, b"three")])
        self.assertIsNone(reopened.ack("A", early[0][:2]))
        self.assertEqual(reopened.poll("A", 32)[0][1:], (3, b"three"))

    def test_cursor_must_name_that_subscriptions_record(self):
        # Key 50 is inside A's [0,100) but outside B's [0,10).
        self.table.insert(50, b"x")
        a = self.table.poll("A", 32)[0]
        with self.assertRaises(PartitionConflict):
            self.table.ack("B", a[:2])
        self.assertIsNone(self.table.ack("A", a[:2]))
        with self.assertRaises(PartitionConflict):
            self.table.ack("B", (a[0], 50))
        # Key 1 is shared by both subscriptions and is a valid B cursor.
        self.table.insert(1, b"y")
        b_first = self.table.poll("B", 32)[0]
        self.assertEqual(b_first[1], 1)
        self.assertIsNone(self.table.ack("B", b_first[:2]))


class VisibilityRuleTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")
        self.table = Table(self.path)
        self.table.stage("dflt", [(1, b"d1")])
        self.table.set_default("dflt")
        self.table.subscribe("A", 0, 100, 100000)
        self.table.subscribe("B", 0, 10, 100000)

    def test_stage_produces_no_delivery(self):
        self.table.stage("hidden", [(4, b"h"), (5, b"h2")])
        self.assertEqual(self.table.poll("A", 32), [])
        self.assertEqual(self.table.read(4, 6), [])

    def test_set_default_delivers_first_visible_rows(self):
        path = self.path + ".late"
        table = Table(path)
        table.stage("late", [(20, b"l"), (3, b"c")])
        table.subscribe("A", 0, 100, 100000)
        table.subscribe("B", 0, 10, 100000)
        self.assertIsNone(table.set_default("late"))
        page = table.poll("A", 32)
        self.assertEqual([(k, b) for _s, k, b in page],
                         [(3, b"c"), (20, b"l")])
        self.assertEqual([k for _s, k, _b in table.poll("B", 32)], [3])

    def test_plain_attach_delivers_published_rows_only(self):
        # Key 1 lives in the default and was published before the
        # subscriptions were registered, so it is never delivered.
        self.table.stage("live", [(7, b"seven"), (8, b"eight")])
        self.assertIsNone(self.table.attach("live", 5, 10))
        page = self.table.poll("A", 32)
        self.assertEqual([(k, b) for _s, k, b in page],
                         [(7, b"seven"), (8, b"eight")])
        before = len(self.table.poll("A", 32))
        self.table.stage("bad", [(50, b"x")])
        with self.assertRaises(PartitionConflict):
            self.table.attach("bad", 0, 10)
        self.assertEqual(len(self.table.poll("A", 32)), before)
        self.assertEqual(self.table.read(50, 51), [])

    def test_duplicate_insert_adds_no_delivery(self):
        with self.assertRaises(sqlite3.IntegrityError):
            self.table.insert(1, b"d1")
        self.assertEqual(self.table.poll("A", 32), [])

    def test_online_publish_dedups_preexisting_default_copy(self):
        self.table.stage("cand", [(1, b"d1"), (2, b"c2"), (3, b"c3")])
        self.assertIsNone(
            self.table.attach_online("cand", 1, 4, 2, lambda n: None))
        a = self.table.poll("A", 32)
        self.assertEqual([(k, b) for _s, k, b in a],
                         [(2, b"c2"), (3, b"c3")])
        b = self.table.poll("B", 32)
        self.assertEqual([(k, b) for _s, k, b in b],
                         [(2, b"c2"), (3, b"c3")])
        self.assertEqual({s for s, _k, _b in a}, {b[0][0]})

    def test_mid_attach_same_bytes_default_write_is_the_only_delivery(self):
        path = self.path + ".mid"
        table = Table(path)
        table.stage("dflt", [])
        table.set_default("dflt")
        table.subscribe("A", 0, 100, 100000)
        table.subscribe("B", 0, 10, 100000)
        table.stage("cand", [(0, b"c0"), (1, b"c1")])

        def checkpoint(confirmed):
            if confirmed >= 2:
                writer = Table(path)
                self.assertEqual(writer.insert(0, b"c0"), "dflt")

        self.assertIsNone(
            table.attach_online("cand", 0, 2, 2, checkpoint))
        a = table.poll("A", 32)
        self.assertEqual([(k, b) for _s, k, b in a],
                         [(0, b"c0"), (1, b"c1")])
        seqs = {k: s for s, k, _b in a}
        self.assertNotEqual(seqs[0], seqs[1])
        b = table.poll("B", 32)
        self.assertEqual([(k, b) for _s, k, b in b],
                         [(0, b"c0"), (1, b"c1")])

    def test_differing_candidate_bytes_conflicts_and_delivers_nothing(self):
        self.table.stage("cand", [(1, b"DIFFERENT"), (2, b"x")])
        with self.assertRaises(PartitionConflict):
            self.table.attach_online("cand", 1, 3, 1, lambda n: None)
        self.assertEqual(self.table.poll("A", 32), [])
        self.assertEqual(self.table.read(1, 2), [(1, b"d1")])

    def test_cancel_delivers_nothing_and_reattach_then_delivers(self):
        with self.assertRaises(PartitionConflict):
            self.table.cancel_attach("cand", 4, lambda n: None)
        path2 = self.path + ".cancel"
        t2 = Table(path2)
        t2.stage("dflt", [])
        t2.set_default("dflt")
        t2.subscribe("A", 0, 100, 100000)
        t2.stage("cand", [(k, b"c") for k in range(20)])
        self.assertEqual(_run_process(_attach_then_exit, path2, 8, 20), 9)
        seen = []
        self.assertIsNone(t2.cancel_attach("cand", 4, seen.append))
        self.assertEqual(seen[0], 4)
        self.assertEqual(seen[-1], 20)
        self.assertEqual(t2.poll("A", 32), [])
        self.assertIsNone(
            t2.attach_online("cand", 0, 20, 4, lambda n: None))
        self.assertEqual(len(t2.poll("A", 32)), 20)

    def test_seal_delivers_nothing_but_retire_emits_real_deletes(self):
        self.table.stage("cold", [(10, b"old"), (11, b"keep")])
        self.table.attach("cold", 10, 12)
        # The plain attach already delivered the two first-visibility rows.
        attached = self.table.poll("A", 32)
        self.assertEqual([(k, b) for _s, k, b in attached],
                         [(10, b"old"), (11, b"keep")])
        attach_seq = attached[0][0]
        count, digest = self.table.seal("arc", "cold", 10, 12)
        self.assertEqual(count, 2)
        # Sealing itself adds no delivery.
        self.assertEqual(self.table.poll("A", 32), attached)
        with self.assertRaises(PartitionConflict):
            self.table.retire("arc", b"\x00" * 32)
        self.assertEqual(self.table.poll("A", 32), attached)
        retired = self.table.retire("arc", digest)
        self.assertEqual(retired, 2)
        events = self.table.poll("A", 32)
        # The original insert deliveries remain unacked and immutable; the
        # retire appends one delete per actually-disappeared logical key.
        self.assertEqual([(k, b) for _s, k, b in events],
                         [(10, b"old"), (11, b"keep"),
                          (10, None), (11, None)])
        delete_seq = events[2][0]
        self.assertEqual(delete_seq, events[3][0])
        self.assertGreater(delete_seq, attach_seq)
        # B's [0,10) range excludes keys 10/11 entirely.
        self.assertEqual(self.table.poll("B", 32), [])
        # Retry delivers nothing further.
        self.assertEqual(self.table.retire("arc", digest), 0)
        self.assertEqual(self.table.poll("A", 32), events)


class QuotaBackpressureTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")
        self.table = Table(self.path)
        self.table.stage("dflt", [])
        self.table.set_default("dflt")

    def test_capacity_is_exact_unacked_byte_budget(self):
        self.table.subscribe("A", 0, 10, 34)
        self.table.insert(1, b"x")
        self.table.insert(2, b"y")
        self.assertEqual(len(self.table.poll("A", 32)), 2)
        with self.assertRaises(Backpressure) as caught:
            self.table.insert(3, b"z")
        self.assertIsInstance(caught.exception, PartitionConflict)
        self.assertEqual(self.table.read(3, 4), [])
        self.assertEqual(len(self.table.poll("A", 32)), 2)

    def test_backpressure_rolls_back_all_subscriptions_and_data(self):
        self.table.subscribe("A", 0, 10, 16)
        self.table.subscribe("B", 0, 10, 100000)
        with self.assertRaises(Backpressure):
            self.table.insert(1, b"x")
        self.assertEqual(self.table.read(1, 2), [])
        self.assertEqual(self.table.poll("A", 32), [])
        self.assertEqual(self.table.poll("B", 32), [])

    def test_ack_releases_only_that_subscription_quota(self):
        self.table.subscribe("A", 0, 10, 34)
        self.table.subscribe("B", 100, 110, 100000)
        self.table.insert(1, b"x")
        self.table.insert(2, b"y")
        self.table.insert(100, b"b")
        with self.assertRaises(Backpressure):
            self.table.insert(3, b"z")
        page_a = self.table.poll("A", 32)
        self.table.ack("A", page_a[-1][:2])
        # A's prefix is released; the same write now commits for A.
        self.assertEqual(self.table.insert(3, b"z"), "dflt")
        self.assertEqual([k for _s, k, _b in self.table.poll("A", 32)], [3])
        # B's independent frontier and quota are untouched.
        b_page = self.table.poll("B", 32)
        self.assertEqual([(k, b) for _s, k, b in b_page], [(100, b"b")])
        raw = sqlite3.connect(self.path)
        try:
            frontiers = dict(raw.execute(
                "SELECT name, ack_seq FROM subs").fetchall())
        finally:
            raw.close()
        self.assertIsNotNone(frontiers["A"])
        self.assertIsNone(frontiers["B"])

    def test_out_of_range_writes_do_not_consume_quota(self):
        self.table.subscribe("A", 0, 2, 16)
        self.table.insert(100, b"a" * 1000)
        self.assertEqual(self.table.poll("A", 32), [])
        with self.assertRaises(Backpressure):
            self.table.insert(0, b"x")

    def test_set_default_over_quota_is_atomic(self):
        path = self.path + ".sd"
        table = Table(path)
        table.subscribe("A", 0, 100, 17)
        table.stage("big", [(1, b"a"), (2, b"b"), (3, b"c")])
        with self.assertRaises(Backpressure):
            table.set_default("big")
        with self.assertRaises(NoPartition):
            table.insert(4, b"d")
        self.assertEqual(table.poll("A", 32), [])
        self.assertEqual(table.read(1, 4), [])

    def test_failed_online_publish_keeps_progress_and_allows_cancel(self):
        path = self.path + ".online"
        table = build_subscription_fixture(path)
        # The two callback-style writes that consume A's headroom.
        table.insert(0, b"c")
        table.insert(3000, b"Z" * 32)
        counter = StepCounter()
        with instrument(counter):
            counter.steps = 0
            with self.assertRaises(Backpressure):
                table.attach_online("cand", 0, CANDIDATE_COUNT, BATCH,
                                    lambda n: None)
        raw = sqlite3.connect(path)
        try:
            job = raw.execute(
                "SELECT confirmed, total, mode FROM attach_job WHERE id=1"
            ).fetchone()
        finally:
            raw.close()
        self.assertEqual(job, (CANDIDATE_COUNT, CANDIDATE_COUNT, "attach"))
        seen = []
        self.assertIsNone(table.cancel_attach("cand", BATCH, seen.append))
        self.assertEqual(seen[-1], CANDIDATE_COUNT)


class AcceptanceScenarioTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")

    def test_full_acceptance_with_cross_process_writes_and_vm_budget(self):
        build_subscription_fixture(self.path)

        code = _run_process(_accept_attach_child, self.path)
        self.assertEqual(code, 9)

        reopened = Table(self.path)
        page_a = reopened.poll("A", 32)
        self.assertEqual(
            [(s, k) for s, k, _b in page_a],
            [(page_a[0][0], 0), (page_a[1][0], 3000)])
        self.assertEqual(page_a[0][2], b"c")
        self.assertEqual(page_a[1][2], b"Z" * 32)
        page_b = reopened.poll("B", 32)
        self.assertEqual([(k, b) for _s, k, b in page_b], [(0, b"c")])
        seq_first = page_b[0][0]

        self.assertEqual(reopened.insert(5000, b"u"), "dflt")
        self.assertEqual(len(reopened.poll("A", 32)), 2)
        self.assertEqual(len(reopened.poll("B", 32)), 1)

        counter = StepCounter()
        marks = []
        rejected = None
        with instrument(counter):
            def checkpoint(confirmed):
                marks.append((confirmed, counter.steps))

            counter.steps = 0
            try:
                reopened.attach_online("cand", 0, CANDIDATE_COUNT, BATCH,
                                       checkpoint)
            except Backpressure as exc:
                rejected = exc
            total_reentry = counter.steps
        self.assertIsInstance(rejected, Backpressure)
        self.assertIn("34848", str(rejected))
        cap = 1000 + 128 * BATCH
        first_segment = marks[0][1]
        between = [marks[i][1] - marks[i - 1][1]
                   for i in range(1, len(marks))]
        max_scan = max([first_segment] + between)
        self.assertEqual(marks[0][0], 16)
        self.assertEqual(marks[-1][0], CANDIDATE_COUNT)
        self.assertLessEqual(max_scan, cap, (max_scan, cap))
        print(f"\n[acceptance] re-entry total VM steps={total_reentry} "
              f"max scan segment={max_scan} cap={cap}")

        self.assertEqual(len(reopened.poll("A", 32)), 2)
        self.assertEqual(len(reopened.poll("B", 32)), 1)
        raw = sqlite3.connect(self.path)
        try:
            job = raw.execute(
                "SELECT confirmed, mode FROM attach_job WHERE id=1").fetchone()
            part_lo = raw.execute(
                "SELECT lo FROM parts WHERE name='cand'").fetchone()[0]
        finally:
            raw.close()
        self.assertEqual(job, (CANDIDATE_COUNT, "attach"))
        self.assertIsNone(part_lo)

        self.assertIsNone(reopened.ack("A", page_a[-1][:2]))
        self.assertEqual(reopened.poll("A", 32), [])
        self.assertEqual(len(reopened.poll("B", 32)), 1)

        pub_counter = StepCounter()
        with instrument(pub_counter):
            pub_counter.steps = 0
            self.assertIsNone(reopened.attach_online(
                "cand", 0, CANDIDATE_COUNT, BATCH, lambda n: None))
            publish_steps = pub_counter.steps
        print(f"[acceptance] successful publish call VM steps={publish_steps}")

        raw = sqlite3.connect(self.path)
        try:
            a_pub = raw.execute("""
                SELECT seq, COUNT(*) FROM sub_events
                WHERE sub='A' AND event_key BETWEEN 1 AND 2047
                GROUP BY seq
            """).fetchall()
            b_rows = raw.execute("""
                SELECT seq, event_key, body FROM sub_events
                WHERE sub='B' ORDER BY seq, event_key
            """).fetchall()
        finally:
            raw.close()
        self.assertEqual(a_pub, [(a_pub[0][0], CANDIDATE_COUNT - 1)])
        pub_seq = a_pub[0][0]
        self.assertEqual([(s, k) for s, k, _b in b_rows],
                         [(seq_first, 0), (pub_seq, 1)])
        self.assertEqual(b_rows[1][2], b"c")
        self.assertEqual(len(reopened.read(0, CANDIDATE_COUNT)),
                         CANDIDATE_COUNT)

        count, digest = reopened.seal("evict", "cand", 2, 3)
        self.assertEqual(count, 1)
        self.assertEqual(reopened.retire("evict", digest), 1)
        self.assertEqual(reopened.read(2, 3), [])
        self.assertEqual(reopened.insert(2, b"N"), "cand")
        self.assertEqual(reopened.read(2, 3), [(2, b"N")])

        consumer = Table(self.path)
        triple = []
        while True:
            page = consumer.poll("A", 32)
            if not page:
                break
            for record in page:
                if record[1] == 2:
                    triple.append(record)
            consumer.ack("A", page[-1][:2])
        self.assertEqual(len(triple), 3)
        self.assertEqual(triple[0], (pub_seq, 2, b"c"))
        self.assertIsNone(triple[1][2])
        self.assertGreater(triple[1][0], pub_seq)
        self.assertEqual(triple[2][1], 2)
        self.assertEqual(triple[2][2], b"N")
        self.assertGreater(triple[2][0], triple[1][0])
        self.assertEqual(Table(self.path).read(2, 3), [(2, b"N")])
        b_final = Table(self.path).poll("B", 32)
        self.assertEqual([(s, k) for s, k, _b in b_final],
                         [(seq_first, 0), (pub_seq, 1)])


if __name__ == "__main__":
    unittest.main()
