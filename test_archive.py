"""Cold archive sealing, paging and per-instance retirement tests."""

import hashlib
import multiprocessing
import os
import struct
import tempfile
import time
import unittest
from pathlib import Path

from partitions import PartitionConflict, Table

INTERVAL = (100, 200)
K0, KD, K1, K2 = 100, 150, 175, 190
BODY0 = b"ORIGINAL-BODY"
BODYD = b"DEFAULT-ONLY-BODY"
BODY1 = b"SECOND-KEY-BODY"
BODY2 = b"EXTERNAL-WRITE-BODY"
FRAME = struct.Struct(">qI")


def digest_from_pages(table, archive_id):
    """Recompute the contract digest from paged records (receiver side)."""
    hasher = hashlib.sha256()
    after = None
    count = 0
    while True:
        page = table.archive_page(archive_id, after, 32)
        if not page:
            break
        for key, body in page:
            hasher.update(FRAME.pack(key, len(body)))
            hasher.update(body)
            count += 1
        after = page[-1][0]
        if len(page) < 32:
            break
    return count, hasher.digest()


def _child_insert(path, key, body):
    name = Table(path).insert(key, body)
    assert name == "cold", name


def _insert_from_process(path, key, body):
    context = multiprocessing.get_context("fork")
    process = context.Process(target=_child_insert, args=(path, key, body))
    process.start()
    process.join()
    assert process.exitcode == 0, process.exitcode


def _seal_then_exit(path, archive_id, lo, hi):
    def on_cut():
        os._exit(7)

    Table(path).seal(archive_id, "cold", lo, hi, on_cut=on_cut)


def _run_seal_exit(path, archive_id, lo=INTERVAL[0], hi=INTERVAL[1]):
    context = multiprocessing.get_context("fork")
    process = context.Process(
        target=_seal_then_exit, args=(path, archive_id, lo, hi))
    process.start()
    process.join()
    return process.exitcode


def build_acceptance_db(path):
    table = Table(path)
    # K0 is an online-attached candidate key with an identical default copy;
    # KD exists only in the default but lies inside cold's published range.
    table.stage("default", [(K0, BODY0), (KD, BODYD)])
    table.stage("cold", [(K0, BODY0)])
    assert table.set_default("default") is None
    assert table.attach_online("cold", *INTERVAL, 8, lambda confirmed: None) is None
    assert table.read(*INTERVAL) == [(K0, BODY0), (KD, BODYD)]
    return table


class DigestFormatTests(unittest.TestCase):
    def test_empty_gap_uses_sha256_of_empty_concatenation(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "e.db")
            table = Table(path)
            table.stage("cold", [(1, b"x")])
            table.attach("cold", 0, 10)
            count, digest = table.seal("empty", "cold", 4, 5)
            self.assertEqual(count, 0)
            self.assertEqual(digest, hashlib.sha256(b"").digest())
            self.assertEqual(table.archive_page("empty", None, 32), [])
            self.assertEqual(table.retire("empty", digest), 0)

    def test_frame_format_matches_the_spec_vector(self):
        key, body = -7, b"abc"
        expected = hashlib.sha256(FRAME.pack(key, len(body)) + body).digest()
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "e.db")
            table = Table(path)
            table.stage("cold", [(key, body)])
            table.attach("cold", -(1 << 63), (1 << 63) - 1)
            _count, digest = table.seal("vec", "cold", -(1 << 63),
                                        (1 << 63) - 1)
            self.assertEqual(digest, expected)


class SealPageRetireTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")
        self.table = build_acceptance_db(self.path)

    def test_seal_dedups_copies_and_includes_default_only_key(self):
        count, digest = self.table.seal("A", "cold", *INTERVAL)
        self.assertEqual((count, len(digest)), (2, 32))
        self.assertEqual(self.table.archive_page("A", None, 32),
                         [(K0, BODY0), (KD, BODYD)])
        page_count, page_digest = digest_from_pages(self.table, "A")
        self.assertEqual((page_count, page_digest), (2, digest))

    def test_pagination_cursor_is_strictly_greater_than_after(self):
        self.table.seal("B", "cold", *INTERVAL)
        self.table.insert(K1, BODY1)
        # Re-seal a fresh archive so K1 is included.
        count, digest = self.table.seal("C", "cold", *INTERVAL)
        self.assertEqual(count, 3)
        records = self.table.archive_page("C", None, 2)
        self.assertEqual(records, [(K0, BODY0), (KD, BODYD)])
        self.assertEqual(self.table.archive_page("C", K0, 32),
                         [(KD, BODYD), (K1, BODY1)])
        self.assertEqual(self.table.archive_page("C", KD, 1),
                         [(K1, BODY1)])
        self.assertEqual(self.table.archive_page("C", K1, 32), [])
        _, recomputed = digest_from_pages(self.table, "C")
        self.assertEqual(recomputed, digest)

    def test_retire_counts_logical_keys_and_keeps_cut_future_keys(self):
        self.table.seal("A", "cold", *INTERVAL)
        self.table.insert(K1, BODY1)
        self.table.seal("B", "cold", *INTERVAL)
        _count, digest_a = digest_from_pages(self.table, "A")
        self.assertEqual(self.table.retire("A", digest_a), 2)
        # Both copies of K0 and the default-only KD are gone live.
        self.assertEqual(self.table.read(K0, K0 + 1), [])
        self.assertEqual(self.table.read(KD, KD + 1), [])
        # K1 was inserted after A's cut and is untouched by A's retirement.
        self.assertEqual(self.table.read(K1, K1 + 1), [(K1, BODY1)])
        # A is revoked and same-digest retry is a no-op zero.
        with self.assertRaises(PartitionConflict):
            self.table.archive_page("A", None, 32)
        self.assertEqual(self.table.retire("A", digest_a), 0)

    def test_reinserted_same_bytes_is_not_retired_by_a_later_archive(self):
        self.table.seal("A", "cold", *INTERVAL)
        self.table.insert(K1, BODY1)
        _c, digest_b = self.table.seal("B", "cold", *INTERVAL)
        _ca, digest_a = digest_from_pages(self.table, "A")
        self.assertEqual(self.table.retire("A", digest_a), 2)
        # Reinsert the original key with identical bytes: a new instance.
        self.assertEqual(self.table.insert(K0, BODY0), "cold")
        # A brand-new process pages B's immutable old content.
        reopened = Table(self.path)
        self.assertEqual(
            reopened.archive_page("B", None, 32),
            [(K0, BODY0), (KD, BODYD), (K1, BODY1)])
        _cb, reopened_digest = digest_from_pages(reopened, "B")
        self.assertEqual(reopened_digest, digest_b)
        # Wrong digest leaves B pageable.
        with self.assertRaises(PartitionConflict):
            self.table.retire("B", b"\x00" * 32)
        self.assertEqual(
            self.table.archive_page("B", None, 32),
            [(K0, BODY0), (KD, BODYD), (K1, BODY1)])
        # Correct confirmation clears only K1: K0's cut instance is already
        # dead and the reinserted generation must survive; KD is dead too.
        self.assertEqual(self.table.retire("B", digest_b), 1)
        self.assertEqual(self.table.read(*INTERVAL), [(K0, BODY0)])
        self.assertEqual(self.table.insert(180, b"fresh"), "cold")
        self.assertEqual(self.table.read(180, 181), [(180, b"fresh")])
        self.assertEqual(self.table.retire("B", digest_b), 0)
        with self.assertRaises(PartitionConflict):
            self.table.archive_page("B", None, 32)

    def test_overlapping_archives_on_one_key_do_not_kill_reinserted_generation(self):
        # Minimal variant of the generation rule: two archives cut the same
        # single-key instance; A retires it; the key is reinserted with the
        # same bytes; B's later retirement must not touch the new generation.
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = str(Path(folder.name) / "gen.db")
        table = Table(path)
        table.stage("cold", [(7, b"same-bytes")])
        table.attach("cold", 0, 10)
        _ca, digest_a = table.seal("A", "cold", 0, 10)
        _cb, digest_b = table.seal("B", "cold", 0, 10)
        self.assertEqual(digest_a, digest_b)
        self.assertEqual(table.retire("A", digest_a), 1)
        self.assertEqual(table.read(7, 8), [])
        self.assertEqual(table.insert(7, b"same-bytes"), "cold")
        self.assertEqual(table.retire("B", digest_b), 0)
        self.assertEqual(table.read(7, 8), [(7, b"same-bytes")])
        _cc, digest_c = table.seal("C", "cold", 0, 10)
        self.assertEqual(table.retire("C", digest_c), 1)
        self.assertEqual(table.read(7, 8), [])

    def test_idempotent_seal_returns_original_and_skips_callback(self):
        calls = []

        def on_cut():
            calls.append(1)

        first = self.table.seal("idem", "cold", *INTERVAL, on_cut=on_cut)
        second = self.table.seal("idem", "cold", *INTERVAL,
                                 on_cut=lambda: calls.append(2))
        self.assertEqual(first, second)
        self.assertEqual(calls, [1])
        # Cross-process retry is idempotent too.
        third = Table(self.path).seal("idem", "cold", *INTERVAL)
        self.assertEqual(third, first)
        # Different parameters under the same id conflict.
        with self.assertRaises(PartitionConflict):
            self.table.seal("idem", "cold", 100, 199)
        _c, digest = first
        self.assertEqual(self.table.retire("idem", digest), 2)
        # A confirmed id can never be re-sealed.
        with self.assertRaises(PartitionConflict):
            self.table.seal("idem", "cold", *INTERVAL)

    def test_validation_errors_are_value_errors(self):
        for bad_id in ("", "a" * 33, "bad id", "a/b", "a.b", "é", 1, None):
            with self.assertRaises(ValueError):
                self.table.seal(bad_id, "cold", 100, 200)
        for lo, hi in ((True, 200), (100, True), (200, 100), (100, 100),
                       (10**64, 200), ("100", 200)):
            with self.assertRaises(ValueError):
                self.table.seal("arg", "cold", lo, hi)
        for limit in (0, 33, True, 1.5, "8", None):
            with self.assertRaises(ValueError):
                self.table.archive_page("A", None, limit)
        with self.assertRaises(ValueError):
            self.table.archive_page("A", True, 8)
        with self.assertRaises(ValueError):
            self.table.seal("A", "cold", 100, 200, on_cut="nope")

    def test_interval_must_be_contained_in_named_published_part(self):
        for args in (("range", "cold", 50, 200),
                     ("range", "cold", 100, 201),
                     ("range", "missing", 100, 200),
                     ("range", "default", 100, 200)):
            with self.assertRaises(PartitionConflict):
                self.table.seal(*args)
        with self.assertRaises(PartitionConflict):
            self.table.archive_page("ghost", None, 8)
        with self.assertRaises(PartitionConflict):
            self.table.retire("ghost", b"\x00" * 32)

    def test_at_most_four_unconfirmed_archives(self):
        for i in range(4):
            count, _digest = self.table.seal(f"cap-{i}", "cold", *INTERVAL)
            self.assertEqual(count, 2)
        with self.assertRaises(PartitionConflict):
            self.table.seal("cap-4", "cold", *INTERVAL)
        _c, digest = digest_from_pages(self.table, "cap-0")
        self.assertEqual(self.table.retire("cap-0", digest), 2)
        # The freed slot allows a new unconfirmed archive.
        self.table.seal("cap-4", "cold", *INTERVAL)

    def test_key_and_body_size_limits(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = str(Path(folder.name) / "limits.db")
        table = Table(path)
        table.stage("big", [(k, b"x") for k in range(1025)])
        table.attach("big", 0, 1025)
        with self.assertRaises(PartitionConflict):
            table.seal("too-many", "big", 0, 1025)
        count, _digest = table.seal("exact", "big", 0, 1024)
        self.assertEqual(count, 1024)

        table.stage("fat", [(5001, b"y" * (64 * 1024 + 1))])
        table.attach("fat", 5000, 5010)
        with self.assertRaises(PartitionConflict):
            table.seal("too-fat", "fat", 5000, 5010)
        table.stage("fatok", [(6002, b"z" * 64 * 1024)])
        table.attach("fatok", 6000, 6010)
        count, digest = table.seal("fat-ok", "fatok", 6000, 6010)
        self.assertEqual(count, 1)
        self.assertEqual(len(table.archive_page("fat-ok", None, 1)[0][1]),
                         64 * 1024)
        table.retire("fat-ok", digest)


class AcceptanceScenarioTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")
        self.table = build_acceptance_db(self.path)

    def test_a_b_acceptance_with_cross_process_cut_insert(self):
        def on_cut_a():
            # Another process inserts the second key while A's cut is fixed
            # and no write transaction of ours is open.
            _insert_from_process(self.path, K1, BODY1)

        count_a, digest_a = self.table.seal(
            "A", "cold", *INTERVAL, on_cut=on_cut_a)
        self.assertEqual((count_a, len(digest_a)), (2, 32))
        self.assertEqual(self.table.archive_page("A", None, 32),
                         [(K0, BODY0), (KD, BODYD)])

        count_b, digest_b = self.table.seal("B", "cold", *INTERVAL)
        self.assertEqual(count_b, 3)
        self.assertEqual(self.table.archive_page("B", None, 32),
                         [(K0, BODY0), (KD, BODYD), (K1, BODY1)])

        _n, independent_a = digest_from_pages(self.table, "A")
        self.assertEqual(self.table.retire("A", independent_a), 2)
        self.assertEqual(self.table.read(KD, KD + 1), [])
        self.assertEqual(self.table.read(K1, K1 + 1), [(K1, BODY1)])

        self.assertEqual(self.table.insert(K0, BODY0), "cold")
        reopened = Table(self.path)
        self.assertEqual(
            reopened.archive_page("B", None, 32),
            [(K0, BODY0), (KD, BODYD), (K1, BODY1)])

        with self.assertRaises(PartitionConflict):
            self.table.retire("B", b"wrong-digest-" + b"0" * 20)
        self.assertEqual(self.table.archive_page("B", None, 32)[-1][0], K1)

        _n, independent_b = digest_from_pages(reopened, "B")
        self.assertEqual(self.table.retire("B", independent_b), 1)
        self.assertEqual(self.table.read(*INTERVAL), [(K0, BODY0)])
        self.assertEqual(self.table.insert(199, b"routed-cold"), "cold")
        self.assertEqual(self.table.read(199, 200), [(199, b"routed-cold")])

    def test_process_exit_in_callback_then_same_name_retry_includes_write(self):
        exit_code = _run_seal_exit(self.path, "C")
        self.assertEqual(exit_code, 7)
        with self.assertRaises(PartitionConflict):
            Table(self.path).archive_page("C", None, 32)
        self.assertFalse(Path(self.path + ".archives", "C.arc").exists())

        self.assertEqual(Table(self.path).insert(K2, BODY2), "cold")
        count, digest = self.table.seal("C", "cold", *INTERVAL)
        records = self.table.archive_page("C", None, 32)
        self.assertEqual(records, [(K0, BODY0), (KD, BODYD),
                                   (K2, BODY2)])
        self.assertEqual(count, 3)
        # Retrying the successful seal returns the original result.
        calls = []
        again = self.table.seal("C", "cold", *INTERVAL,
                                on_cut=lambda: calls.append(1))
        self.assertEqual(again, (count, digest))
        self.assertEqual(calls, [])
        self.assertEqual(self.table.retire("C", digest), 3)

    def test_callback_exception_propagates_and_retry_re_cuts(self):
        class Boom(Exception):
            pass

        def explode():
            raise Boom("cut failed")

        with self.assertRaises(Boom) as caught:
            self.table.seal("D", "cold", *INTERVAL, on_cut=explode)
        self.assertEqual(caught.exception.args, ("cut failed",))
        self.assertFalse(Path(self.path + ".archives", "D.tmp").exists())

        self.assertEqual(self.table.insert(180, b"after-failure"), "cold")
        count, _digest = self.table.seal("D", "cold", *INTERVAL)
        self.assertEqual(count, 3)  # K0, KD and the new key 180
        self.assertEqual(
            [key for key, _ in self.table.archive_page("D", None, 32)],
            [K0, KD, 180])


class DirectoryGrowthTests(unittest.TestCase):
    def test_28_cycles_grow_directory_by_at_most_one_mib(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        directory = Path(folder.name)
        path = str(directory / "growth.db")
        table = Table(path)
        table.stage("cold", [(1, b"K" * 64 * 1024)])
        table.attach("cold", 0, 10)

        def directory_size():
            total = 0
            for root, _dirs, files in os.walk(directory):
                for name in files:
                    total += os.path.getsize(os.path.join(root, name))
            return total

        size_at_round = {}
        for round_number in range(1, 29):
            archive_id = f"grow-{round_number:02d}"
            _count, digest = table.seal(archive_id, "cold", 0, 10)
            _n, page_digest = digest_from_pages(table, archive_id)
            self.assertEqual(table.retire(archive_id, page_digest), 1)
            self.assertEqual(table.insert(1, b"K" * 64 * 1024), "cold")
            if round_number == 4:
                size_at_round[4] = directory_size()
            if round_number == 28:
                size_at_round[28] = directory_size()
        self.assertLessEqual(size_at_round[28] - size_at_round[4], 1024 * 1024)
        self.assertEqual(list(Path(path + ".archives").glob("*.arc")), [])


if __name__ == "__main__":
    unittest.main()
