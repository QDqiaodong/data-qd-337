"""Online attachment scenarios for the default-partition API."""

import multiprocessing
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock
import unittest

from partitions import PartitionConflict, Table

DEFAULT = "default"
CANDIDATE = "candidate"
ONLY = 1034
LARGE_BATCH = 8


def _outside_keys():
    return list(range(1035, 1035 + 8192))


def _same_keys():
    return list(range(10, 1034, 8))


def _default_rows():
    rows = [(key, b"D%05d" % key) for key in _outside_keys()]
    rows.extend((key, b"S%05d" % key) for key in _same_keys())
    rows.append((ONLY, b"O"))
    return rows


def _candidate_rows(tag=b"P"):
    same = set(_same_keys())
    rows = [(key, b"S%05d" % key) for key in same]
    rows.extend((key, tag + b"%05d" % key)
                for key in range(10, 1034) if key not in same)
    return rows


def _build_large(path, tag=b"P"):
    table = Table(path)
    table.stage(DEFAULT, _default_rows())
    table.stage(CANDIDATE, _candidate_rows(tag))
    assert table.set_default(DEFAULT) is None
    return table


def _build_small(path, default_rows=(), candidate_rows=()):
    table = Table(path)
    table.stage(DEFAULT, default_rows)
    assert table.set_default(DEFAULT) is None
    table.stage(CANDIDATE, candidate_rows)
    return table


def _probe_write(path, key, body, neighbour, pipe):
    """A separate process writing a candidate key while an attach pauses."""
    try:
        table = Table(path)
        try:
            name = table.insert(key, body)
        except PartitionConflict:
            pipe.send(("conflict", None, None, None))
            return
        except sqlite3.IntegrityError:
            pipe.send(("duplicate", None, None, None))
            return
        pipe.send(("ok", name, table.read(key, key + 1),
                   table.read(neighbour, neighbour + 1)))
    finally:
        pipe.close()


def _probe(path, key, body, neighbour):
    context = multiprocessing.get_context("fork")
    receiver, sender = context.Pipe(duplex=False)
    process = context.Process(
        target=_probe_write, args=(path, key, body, neighbour, sender))
    process.start()
    sender.close()
    try:
        result = receiver.recv()
    finally:
        receiver.close()
        process.join()
    return result


def _attach_then_exit(path, stop_at, batch=LARGE_BATCH):
    def checkpoint(confirmed):
        if confirmed >= stop_at:
            os._exit(9)

    Table(path).attach_online(CANDIDATE, 10, 1035, batch, checkpoint)


def _cancel_then_exit(path, stop_at, batch=LARGE_BATCH):
    def checkpoint(scanned):
        if scanned >= stop_at:
            os._exit(9)

    Table(path).cancel_attach(CANDIDATE, batch, checkpoint)


def _run(target, *args):
    context = multiprocessing.get_context("fork")
    process = context.Process(target=target, args=args)
    process.start()
    process.join()
    return process.exitcode


def _per_key_counts(rows):
    counts = {}
    for key, _body in rows:
        counts[key] = counts.get(key, 0) + 1
    return counts


class StepCounter:
    """Accumulate VM steps over every connection opened by Table."""

    def __init__(self):
        self.steps = 0

    def handler(self):
        self.steps += 1
        return 0


@contextmanager
def _instrument(counter):
    real_connect = sqlite3.connect

    def connect(*args, **kwargs):
        connection = real_connect(*args, **kwargs)
        connection.set_progress_handler(counter.handler, 1)
        return connection

    with mock.patch.object(sqlite3, "connect", connect):
        yield


class DefaultPartitionTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")

    def test_set_default_publishes_routes_and_orders_default_records(self):
        table = Table(self.path)
        table.stage("plain", [(1, b"live")])
        table.attach("plain", 0, 10)
        table.stage("default", [(11, b"gap"), (20, b"tail")])
        self.assertIsNone(table.set_default("default"))
        self.assertEqual(table.read(10, 21), [(11, b"gap"), (20, b"tail")])
        self.assertEqual(table.insert(12, b"fresh"), "default")
        self.assertEqual(Table(self.path).read(11, 13),
                         [(11, b"gap"), (12, b"fresh")])
        with self.assertRaises(sqlite3.IntegrityError):
            table.insert(11, b"duplicate")

    def test_set_default_rejects_keys_owned_by_a_live_partition(self):
        table = Table(self.path)
        table.stage("plain", [(5, b"live")])
        table.attach("plain", 0, 10)
        table.stage("default", [(5, b"staged")])
        with self.assertRaisesRegex(PartitionConflict, "event 5"):
            table.set_default("default")
        self.assertEqual(table.read(0, 10), [(5, b"live")])

    def test_only_one_default_is_allowed(self):
        table = Table(self.path)
        table.stage("one", [(1, b"one")])
        table.set_default("one")
        table.stage("two", [(2, b"two")])
        with self.assertRaises(PartitionConflict):
            table.set_default("two")

    def test_attach_plain_refuses_to_cover_default_records(self):
        table = Table(self.path)
        table.stage("default", [(15, b"d15")])
        table.set_default("default")
        table.stage("candidate", [(4, b"c")])
        with self.assertRaisesRegex(PartitionConflict, "default event 15"):
            table.attach("candidate", 0, 20)
        self.assertEqual(table.insert(16, b"x"), "default")
        self.assertEqual(table.read(15, 18),
                         [(15, b"d15"), (16, b"x")])

    def test_old_entrypoints_work_without_a_default(self):
        table = Table(self.path)
        table.stage("one", [(9, b"old")])
        self.assertEqual(table.read(0, 20), [])
        table.attach("one", 0, 10)
        with self.assertRaises(Exception):
            table.insert(10, b"unrouted")
        self.assertEqual(table.read(9, 10), [(9, b"old")])

    def test_online_attachment_requires_a_default_partition(self):
        table = Table(self.path)
        table.stage("candidate", [(instance, b"c") for instance in (1, 2)])
        with self.assertRaises(PartitionConflict):
            table.attach_online("candidate", 0, 10, 8, lambda n: None)

    def test_online_attachment_validates_its_arguments(self):
        table = Table(self.path)
        table.stage("default", [(1, b"d")])
        table.set_default("default")
        table.stage("candidate", [(5, b"c")])
        for batch in (0, 33, True, 8.0, "8", None):
            with self.assertRaises(ValueError):
                table.attach_online("candidate", 0, 10, batch, lambda n: None)
        with self.assertRaises(ValueError):
            table.attach_online("candidate", 0, 10, 8, "checkpoint")
        with self.assertRaises(ValueError):
            table.attach_online("candidate", 5, 5, 8, lambda n: None)
        with self.assertRaises(ValueError):
            table.cancel_attach("candidate", 0, lambda n: None)

    def test_online_attachment_checks_staging_range_and_overlap(self):
        table = Table(self.path)
        table.stage("default", [])
        table.set_default("default")
        with self.assertRaises(PartitionConflict):
            table.attach_online("missing", 0, 10, 8, lambda n: None)
        table.stage("outside", [(50, b"x")])
        with self.assertRaisesRegex(PartitionConflict, "event 50"):
            table.attach_online("outside", 0, 10, 8, lambda n: None)
        table.stage("live", [(1, b"live")])
        table.attach("live", 0, 10)
        table.stage("overlap", [(10, b"x")])
        with self.assertRaisesRegex(PartitionConflict, "overlapping"):
            table.attach_online("overlap", 5, 20, 8, lambda n: None)

    def test_online_attachment_rejects_oversized_candidates(self):
        table = Table(self.path)
        table.stage("default", [])
        table.set_default("default")
        table.stage("big", [(key, b"x") for key in range(65537)])
        with self.assertRaisesRegex(PartitionConflict, "65536"):
            table.attach_online("big", 0, 65537, 32, lambda n: None)


class OnlineAttachTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")

    def test_visibility_duplicate_delivery_and_routing(self):
        table = _build_small(
            self.path,
            default_rows=[(1, b"shared"), (20, b"kept")],
            candidate_rows=[(1, b"shared"), (5, b"private"), (20, b"kept")],
        )
        # The default copy of key 1 exposes it before publication, and it is
        # readable while the private candidate of key 5 is not.
        self.assertEqual(table.read(1, 2), [(1, b"shared")])
        self.assertEqual(table.read(5, 6), [])
        table.attach_online("candidate", 1, 21, 2, lambda n: None)
        rows = table.read(1, 21)
        self.assertEqual(rows, [(1, b"shared"), (5, b"private"),
                                (20, b"kept")])
        self.assertEqual(_per_key_counts(rows), {1: 1, 5: 1, 20: 1})
        self.assertEqual(table.insert(10, b"new"), "candidate")
        with self.assertRaises(sqlite3.IntegrityError):
            table.insert(1, b"again")

    def test_differing_candidate_bytes_are_reported_as_a_conflict(self):
        table = _build_small(
            self.path,
            default_rows=[(1, b"default-one")],
            candidate_rows=[(1, b"private-one")],
        )
        with self.assertRaisesRegex(PartitionConflict, "different bytes"):
            table.attach_online("candidate", 1, 2, 1, lambda n: None)
        self.assertEqual(table.read(1, 2), [(1, b"default-one")])

    def test_checkpoints_run_without_a_write_lock_and_foreign_writes_work(self):
        table = _build_small(
            self.path,
            default_rows=[],
            candidate_rows=[(key, b"C%03d" % key) for key in range(100, 140)],
        )
        holds = []

        def checkpoint(confirmed):
            with sqlite3.connect(self.path, timeout=0) as probe:
                probe.execute("BEGIN IMMEDIATE")
                probe.execute("ROLLBACK")
            holds.append(confirmed)

        table.attach_online("candidate", 100, 140, 8, checkpoint)
        self.assertEqual(holds, [8, 16, 24, 32, 40])
        self.assertEqual(table.read(100, 140)[0], (100, b"C100"))

    def test_exception_propagates_and_resume_uses_a_new_batch(self):
        class Boom(Exception):
            pass

        table = _build_small(
            self.path,
            default_rows=[],
            candidate_rows=[(key, b"C%03d" % key) for key in range(20, 60)],
        )
        seen = []

        def explode(confirmed):
            seen.append(confirmed)
            if confirmed >= 16:
                raise Boom("stop")

        with self.assertRaises(Boom) as caught:
            table.attach_online("candidate", 20, 60, 8, explode)
        self.assertEqual(caught.exception.args, ("stop",))
        self.assertEqual(seen, [8, 16])
        resumed = []
        table.attach_online("candidate", 20, 60, 4, resumed.append)
        self.assertEqual(resumed[0], 20)
        self.assertEqual(resumed[-1], 40)
        self.assertEqual(table.read(20, 60)[0], (20, b"C020"))

    def test_cancel_after_an_exception_can_be_reentered(self):
        class Boom(Exception):
            pass

        table = _build_small(
            self.path,
            default_rows=[(100, b"C100")],
            candidate_rows=[(key, b"C%03d" % key) for key in range(100, 140)],
        )
        with self.assertRaises(Boom):
            table.attach_online("candidate", 100, 140, 8,
                                lambda n: (_ for _ in ()).throw(Boom()))
        def explode(scanned):
            if scanned >= 16:
                raise Boom("cancel")

        with self.assertRaises(Boom):
            table.cancel_attach("candidate", 8, explode)
        seen = []
        self.assertIsNone(table.cancel_attach("candidate", 4, seen.append))
        self.assertEqual(seen[0], 20)
        self.assertEqual(seen[-1], 40)
        self.assertEqual(table.read(100, 101), [(100, b"C100")])
        self.assertEqual(table.read(110, 111), [])
        table.attach_online("candidate", 100, 140, 8, lambda n: None)
        self.assertEqual(table.read(110, 111), [(110, b"C110")])

    def test_only_one_attach_is_in_flight_across_processes(self):
        table = _build_small(
            self.path,
            default_rows=[(1000, b"d")],
            candidate_rows=[(key, b"C%03d" % key) for key in range(50, 90)],
        )

        def checkpoint(confirmed):
            if confirmed < 8:
                return
            self.assertEqual(_probe(self.path, 1000, b"d", 1001)[0], "duplicate")
            foreign = _run(_foreign_probe, self.path, "candidate", 50, 90)
            self.assertEqual(foreign, 0)
            raise StopAttach

        class StopAttach(Exception):
            pass

        with self.assertRaises(StopAttach):
            table.attach_online("candidate", 50, 90, 8, checkpoint)
        table.attach_online("candidate", 50, 90, 8, lambda n: None)

    def test_cancel_requires_a_matching_attach(self):
        table = Table(self.path)
        table.stage("default", [])
        table.set_default("default")
        table.stage("candidate", [(1, b"c")])
        with self.assertRaises(PartitionConflict):
            table.cancel_attach("other", 8, lambda n: None)


def _foreign_probe(path, name, lo, hi):
    """Runs in another process during a paused attach callback."""
    from partitions import PartitionConflict, Table

    table = Table(path)
    outcomes = []
    try:
        table.stage("foreign", [(7, b"foreign")])
        outcomes.append(("stage", "ok"))
    except Exception as error:  # pragma: no cover - reported to parent
        outcomes.append(("stage", type(error).__name__))
    try:
        outcomes.append(("insert", table.insert(1000, b"d")))
    except Exception as error:  # pragma: no cover - reported to parent
        outcomes.append(("insert", type(error).__name__))
    outcomes.append(("read", table.read(1000, 1001)))
    for label, action in (
        ("attach", lambda: table.attach(name, lo, hi)),
        ("attach_online",
         lambda: table.attach_online(name, lo, hi, 8, lambda n: None)),
        ("cancel", lambda: table.cancel_attach(name, 8, lambda n: None)),
        ("set_default", lambda: table.set_default(name)),
    ):
        try:
            action()
        except PartitionConflict:
            outcomes.append((label, "conflict"))
        except Exception as error:  # pragma: no cover - reported to parent
            outcomes.append((label, type(error).__name__))
        else:  # pragma: no cover - a rejection is required
            outcomes.append((label, "accepted"))
    assert all(outcome[1] != "accepted" for outcome in outcomes[1:]), outcomes
    assert outcomes[0] == ("stage", "ok"), outcomes
    assert outcomes[2] == ("read", [(1000, b"d")]), outcomes
    return 0


class LargeScenarioTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")

    def test_fixture_sizes_match_the_contract(self):
        self.assertEqual(len(_outside_keys()), 8192)
        self.assertEqual(len(_same_keys()), 128)
        self.assertEqual(len(_candidate_rows()), 1024)
        self.assertEqual(len([k for k in range(10, 1034)]), 1024)
        # 128 matching keys and one default-only key lie in [10, 1035).
        in_range = [k for k, _ in _default_rows() if 10 <= k < 1035]
        self.assertEqual(len(in_range), 129)
        self.assertEqual(sorted(in_range)[-1], ONLY)

    def test_pause_writes_invisibility_and_bytes_switch(self):
        table = _build_large(self.path)

        class StopAttach(Exception):
            pass

        probes = {}

        def checkpoint(confirmed):
            if confirmed == 8:
                probes["confirmed"] = _probe(
                    self.path, 11, b"P00011", 12)
            elif confirmed == 16:
                probes["unconfirmed"] = _probe(
                    self.path, 500, b"P00500", 501)
            elif confirmed >= 32:
                raise StopAttach

        with self.assertRaises(StopAttach):
            table.attach_online(CANDIDATE, 10, 1035, LARGE_BATCH, checkpoint)
        self.assertEqual(probes["confirmed"][0], "ok")
        self.assertEqual(probes["confirmed"][1], DEFAULT)
        self.assertEqual(probes["confirmed"][2], [(11, b"P00011")])
        self.assertEqual(probes["confirmed"][3], [])
        self.assertEqual(probes["unconfirmed"][0], "ok")
        self.assertEqual(probes["unconfirmed"][2], [(500, b"P00500")])
        self.assertEqual(probes["unconfirmed"][3], [])

        # Confirmed and unconfirmed candidate keys accept the same bytes and
        # refuse different bytes.
        for key in (20, 1000):
            with self.assertRaises(PartitionConflict):
                table.insert(key, b"DIFFERENT")
            self.assertEqual(table.insert(key, b"P%05d" % key), DEFAULT)
            self.assertEqual(table.read(key, key + 1),
                             [(key, b"P%05d" % key)])

        self.assertEqual(table.read(12, 13), [])
        self.assertEqual(table.read(1034, 1035), [(1034, b"O")])
        self.assertEqual(table.read(1035, 1036), [(1035, b"D01035")])

        self.assertIsNone(table.attach_online(
            CANDIDATE, 10, 1035, 6, lambda n: None))
        rows = table.read(10, 1035)
        self.assertEqual(len(rows), 1025)
        self.assertEqual(set(_per_key_counts(rows).values()), {1})
        self.assertEqual(table.read(20, 21), [(20, b"P00020")])
        self.assertEqual(table.read(1000, 1001), [(1000, b"P01000")])
        self.assertEqual(table.read(1034, 1035), [(1034, b"O")])
        self.assertEqual(table.read(1035, 1036), [(1035, b"D01035")])
        with self.assertRaises(sqlite3.IntegrityError):
            table.insert(11, b"again")
        with self.assertRaises(sqlite3.IntegrityError):
            table.insert(1034, b"again")
        self.assertEqual(table.insert(11000, b"tail"), DEFAULT)

    def test_changing_only_candidate_bytes_turns_the_same_write_into_a_conflict(self):
        table = _build_large(self.path, tag=b"X")
        probes = {}

        def checkpoint(confirmed):
            if confirmed == 8:
                probes["confirmed"] = _probe(
                    self.path, 11, b"P00011", 12)
            elif confirmed == 16:
                probes["unconfirmed"] = _probe(
                    self.path, 500, b"P00500", 501)

        self.assertIsNone(table.attach_online(
            CANDIDATE, 10, 1035, LARGE_BATCH, checkpoint))
        self.assertEqual(probes["confirmed"][0], "conflict")
        self.assertEqual(probes["unconfirmed"][0], "conflict")
        self.assertEqual(table.read(11, 12), [(11, b"X00011")])
        self.assertEqual(table.read(500, 501), [(500, b"X00500")])
        self.assertEqual(table.read(1034, 1035), [(1034, b"O")])
        self.assertEqual(table.read(1035, 1036), [(1035, b"D01035")])

    def test_process_exit_then_resume_with_a_different_batch(self):
        table = _build_large(self.path)
        self.assertEqual(table.insert(500, b"P00500"), DEFAULT)
        self.assertEqual(table.read(500, 501), [(500, b"P00500")])
        table = None
        self.assertEqual(_run(_attach_then_exit, self.path, 24), 9)

        resumed = []
        table = Table(self.path)
        self.assertEqual(table.read(500, 501), [(500, b"P00500")])
        self.assertEqual(table.read(12, 13), [])
        self.assertIsNone(table.attach_online(
            CANDIDATE, 10, 1035, 5, resumed.append))
        self.assertEqual(resumed[0], 29)
        self.assertEqual(resumed[-1], 1024)
        rows = table.read(10, 1035)
        self.assertEqual(len(rows), 1025)
        self.assertEqual(set(_per_key_counts(rows).values()), {1})
        self.assertEqual(table.read(500, 501), [(500, b"P00500")])
        self.assertEqual(table.read(1034, 1035), [(1034, b"O")])
        self.assertEqual(table.read(1035, 1036), [(1035, b"D01035")])

    def test_process_exit_then_cancel_keeps_writes_and_allows_reattach(self):
        table = _build_large(self.path)
        self.assertEqual(table.insert(500, b"P00500"), DEFAULT)
        self.assertEqual(table.insert(1000, b"P01000"), DEFAULT)
        table = None
        self.assertEqual(_run(_attach_then_exit, self.path, 24), 9)
        self.assertEqual(_run(_cancel_then_exit, self.path, 24), 9)

        table = Table(self.path)
        seen = []
        self.assertIsNone(table.cancel_attach(CANDIDATE, 8, seen.append))
        self.assertEqual(seen[0], 32)
        self.assertEqual(seen[-1], 1024)
        self.assertEqual(table.read(500, 501), [(500, b"P00500")])
        self.assertEqual(table.read(1000, 1001), [(1000, b"P01000")])
        self.assertEqual(table.read(501, 502), [])
        self.assertEqual(table.read(1035, 1036), [(1035, b"D01035")])
        self.assertIsNone(table.attach_online(
            CANDIDATE, 10, 1035, 8, lambda n: None))
        rows = table.read(10, 1035)
        self.assertEqual(len(rows), 1025)
        self.assertEqual(set(_per_key_counts(rows).values()), {1})
        self.assertEqual(table.read(500, 501), [(500, b"P00500")])
        self.assertEqual(table.read(1000, 1001), [(1000, b"P01000")])
        self.assertEqual(table.read(1034, 1035), [(1034, b"O")])
        self.assertEqual(table.read(1035, 1036), [(1035, b"D01035")])


class StepBudgetTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "events.db")

    def test_attach_and_cancel_fit_the_vm_step_budget(self):
        table = _build_large(self.path, tag=b"X")
        counter = StepCounter()
        marks = []
        probe_reads = []
        probes = []

        with _instrument(counter):
            def checkpoint(confirmed):
                entry = counter.steps
                if confirmed == 8:
                    probes.append(_probe(self.path, 11, b"P00011", 12))
                elif confirmed == 16:
                    probes.append(_probe(self.path, 500, b"P00500", 501))
                elif confirmed == 32:
                    for key in (11, 12, 1034, 1035):
                        before = counter.steps
                        table.read(key, key + 1)
                        probe_reads.append((key, counter.steps - before))
                marks.append((confirmed, entry, counter.steps))

            counter.steps = 0
            self.assertIsNone(table.attach_online(
                CANDIDATE, 10, 1035, LARGE_BATCH, checkpoint))
            total = counter.steps

            segments = [marks[0][1]]
            segments.extend(marks[index][1] - marks[index - 1][2]
                            for index in range(1, len(marks)))
            segments.append(total - marks[-1][2])
            cap = 1000 + 128 * LARGE_BATCH
            self.assertEqual(len(marks), 128)
            self.assertEqual(marks[-1][0], 1024)
            self.assertTrue(all(step <= cap for step in segments),
                            (max(segments), cap, segments))

            for key in (11, 500, 1034, 1035, 11000):
                before = counter.steps
                table.read(key, key + 1)
                self.assertLessEqual(counter.steps - before, 1000)

        self.assertEqual([read[0] for read in probe_reads],
                         [11, 12, 1034, 1035])
        self.assertTrue(all(steps <= 1000 for _key, steps in probe_reads),
                        probe_reads)
        self.assertEqual([probe[0] for probe in probes], ["conflict", "conflict"])

    def test_empty_candidate_is_measured_as_one_operation(self):
        table = _build_small(self.path, default_rows=[])
        counter = StepCounter()
        with _instrument(counter):
            counter.steps = 0
            self.assertIsNone(table.attach_online(
                CANDIDATE, 10, 1035, LARGE_BATCH, lambda n: None))
            self.assertLessEqual(counter.steps, 1000 + 128 * LARGE_BATCH)

    def test_cancel_fits_the_vm_step_budget(self):
        table = _build_large(self.path)
        self.assertEqual(_run(_attach_then_exit, self.path, 24), 9)
        counter = StepCounter()
        marks = []
        with _instrument(counter):
            def checkpoint(scanned):
                marks.append((scanned, counter.steps))

            counter.steps = 0
            self.assertIsNone(table.cancel_attach(
                CANDIDATE, LARGE_BATCH, checkpoint))
            total = counter.steps
            segments = [marks[0][1]]
            segments.extend(marks[index][1] - marks[index - 1][1]
                            for index in range(1, len(marks)))
            segments.append(total - marks[-1][1])
            cap = 1000 + 128 * LARGE_BATCH
            self.assertEqual(marks[0][0], LARGE_BATCH)
            self.assertEqual(marks[-1][0], 1024)
            self.assertTrue(all(step <= cap for step in segments),
                            (max(segments), cap, segments))


if __name__ == "__main__":
    unittest.main()
