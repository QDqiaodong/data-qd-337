#!/usr/bin/env python3
"""End-to-end acceptance scenario for key-range subscriptions.

Runs the scenario from the task specification with ``batch=8`` over 2048
single-byte candidates, subscriptions A (all candidates + one out-of-range
32-byte record) and B (first two keys), a cross-process first-batch writer
and a killed attach process, the A-quota rejection, ack-A re-entry, and the
archive-driven eviction / reinsertion sequence.

Also instruments every SQLite connection opened by the re-entry and the
successful publication to record measured VM step counts (the progress
handler fires once per VM instruction).  Writes ``vm_steps_record.json``
next to this script and prints a report.

Run:  python3 -B measure_acceptance.py
"""

import json
import multiprocessing
import os
import sqlite3
import sys
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from partitions import Backpressure, Table

CANDIDATE_COUNT = 2048
BATCH = 8
CAND_LO = 0
CAND_HI = CANDIDATE_COUNT          # keys 0..2047
FIRST_KEY = 0
SECOND_KEY = 1
THIRD_KEY = 2
EXTRA_KEY = 3000                   # outside the candidate interval, in A
UNSUBSCRIBED_KEY = 5000
CAND_BODY = b"c"                   # every candidate is one byte
EXTRA_BODY = b"Z" * 32             # the out-of-range 32-byte record
NEW_BODY = b"N"                    # new bytes for the evicted third key

CAP_A = 17 * CANDIDATE_COUNT + 32  # 34848
CAP_B = 34                          # two 1-byte records * (16+1)


class StepRecorder:
    """Count VM steps per instrumented connection and in total."""

    def __init__(self):
        self.total = 0
        self.per_connection = []

    @contextmanager
    def instrument(self):
        recorder = self
        real_connect = sqlite3.connect

        def connect(*args, **kwargs):
            connection = real_connect(*args, **kwargs)
            entry = [len(recorder.per_connection), 0]
            recorder.per_connection.append(entry)

            def _handle():
                recorder.total += 1
                entry[1] += 1
                return 0

            connection.set_progress_handler(_handle, 1)
            return connection

        with mock.patch.object(sqlite3, "connect", connect):
            yield recorder


def _writer_process(path):
    """The 'another process' from the first callback: two writes."""
    table = Table(path)
    name1 = table.insert(FIRST_KEY, CAND_BODY)
    assert name1 == "dflt", name1
    name2 = table.insert(EXTRA_KEY, EXTRA_BODY)
    assert name2 == "dflt", name2


def _run_writer(path):
    ctx = multiprocessing.get_context("fork")
    proc = ctx.Process(target=_writer_process, args=(path,))
    proc.start()
    proc.join()
    assert proc.exitcode == 0, proc.exitcode


def _attach_then_write_and_exit(path):
    """Attach child: at the first callback, spawn the writer and die."""

    def checkpoint(confirmed):
        if confirmed >= BATCH:
            _run_writer(path)
            os._exit(9)

    Table(path).attach_online("cand", CAND_LO, CAND_HI, BATCH, checkpoint)


def _run_attach_child(path):
    ctx = multiprocessing.get_context("fork")
    proc = ctx.Process(target=_attach_then_write_and_exit, args=(path,))
    proc.start()
    proc.join()
    return proc.exitcode


def _drain_key_triple(table, name, target_key):
    """Consume a subscription page by page (acking each page) and collect
    every record whose key equals ``target_key`` in delivery order."""
    found = []
    while True:
        page = table.poll(name, 32)
        if not page:
            break
        for seq, key, body in page:
            if key == target_key:
                found.append((seq, key, body))
        table.ack(name, page[-1][:2])
    return found


def run():
    report = {"scenario": "subscription acceptance", "checks": []}

    def check(label, condition, detail=""):
        report["checks"].append({"check": label, "ok": bool(condition),
                                 "detail": detail})
        print(("PASS" if condition else "FAIL"), label, detail)
        if not condition:
            raise AssertionError(f"failed: {label} {detail}")

    with TemporaryDirectory() as directory:
        path = str(Path(directory) / "events.db")

        # ---- fixture: empty default + 2048 one-byte candidates ----
        setup = Table(path)
        setup.stage("dflt", [])
        assert setup.set_default("dflt") is None
        setup.stage("cand", [(k, CAND_BODY) for k in range(CANDIDATE_COUNT)])
        assert setup.subscribe("A", 0, 4096, CAP_A) is None
        assert setup.subscribe("B", 0, 2, CAP_B) is None

        # ---- first attach run in a separate process, killed at cb #1 ----
        exit_code = _run_attach_child(path)
        check("attach child exits with 9", exit_code == 9, f"exit={exit_code}")

        # ---- reopen: only the two foreign writes are visible to A ----
        table = Table(path)
        page_a = table.poll("A", 32)
        check("A sees exactly the two callback writes",
              [(s, k) for s, k, _ in page_a]
              == [(page_a[0][0], FIRST_KEY), (page_a[1][0], EXTRA_KEY)]
              and page_a[0][2] == CAND_BODY
              and page_a[1][2] == EXTRA_BODY,
              repr([(s, k, len(b) if b is not None else None)
                    for s, k, b in page_a]))
        page_b = table.poll("B", 32)
        check("B sees only the default first-key write",
              len(page_b) == 1 and page_b[0][1] == FIRST_KEY
              and page_b[0][2] == CAND_BODY, repr(page_b))
        seq_first = page_b[0][0]

        # Unsubscribed keys remain writable and produce no delivery.
        routed = table.insert(UNSUBSCRIBED_KEY, b"u")
        check("unsubscribed key still writable", routed == "dflt", routed)
        check("A unchanged after out-of-range write",
              len(table.poll("A", 32)) == 2)
        check("B unchanged after out-of-range write",
              len(table.poll("B", 32)) == 1)

        # ---- re-entry #1 (scan resume + final publish): A quota rejects ----
        recorder1 = StepRecorder()
        marks = []
        rejected = None
        with recorder1.instrument():
            def cb1(confirmed):
                marks.append((confirmed, recorder1.total))

            recorder1.total = 0
            try:
                table.attach_online("cand", CAND_LO, CAND_HI, BATCH, cb1)
            except Backpressure as exc:
                rejected = exc
        reentry1_steps = recorder1.total
        cap = 1000 + 128 * BATCH
        # Segment boundaries mirror test_online.StepBudgetTests.
        seg_first = marks[0][1] if marks else reentry1_steps
        seg_mid = [marks[i][1] - marks[i - 1][1]
                   for i in range(1, len(marks))]
        seg_last = reentry1_steps - marks[-1][1] if marks else 0
        max_scan_segment = max([seg_first] + seg_mid)
        report["vm_reentry_rejected"] = {
            "total_steps": reentry1_steps,
            "callbacks": len(marks),
            "first_segment_steps": seg_first,
            "max_between_segments_steps": max(seg_mid, default=0),
            "last_segment_including_rejected_publish_steps": seg_last,
            "max_scan_segment_steps": max_scan_segment,
            "budget_cap_per_segment": cap,
            "scan_segments_within_budget": max_scan_segment <= cap,
            "per_connection_steps": recorder1.per_connection,
        }
        print("VM re-entry(rejected):",
              json.dumps(report["vm_reentry_rejected"], indent=1))
        check("first re-entry rejected with Backpressure",
              isinstance(rejected, Backpressure), repr(rejected))
        check("scan segments stay within 1000+128*batch",
              max_scan_segment <= cap, f"max={max_scan_segment} cap={cap}")
        # Atomic rollback: B still has only the first key; A still two.
        check("after rejection A still has two records",
              len(table.poll("A", 32)) == 2)
        check("after rejection B still has one record",
              len(table.poll("B", 32)) == 1)
        # Progress survived: job still recorded at confirmed=2048.
        raw = sqlite3.connect(path)
        try:
            job = raw.execute(
                "SELECT confirmed, total, mode FROM attach_job").fetchone()
            parts = raw.execute(
                "SELECT lo FROM parts WHERE name='cand'").fetchone()
        finally:
            raw.close()
        check("check progress preserved at total", job == (2048, 2048, "attach"),
              repr(job))
        check("candidate still not published", parts == (None,), repr(parts))

        # ---- ack only A through its newest cursor ----
        ack_cursor = page_a[-1][:2]
        check("ack A returns None", table.ack("A", ack_cursor) is None)
        check("A queue empty after full-prefix ack",
              table.poll("A", 32) == [])
        check("B remains unacked with first key",
              len(table.poll("B", 32)) == 1)

        # ---- re-entry #2: immediate final publish succeeds ----
        recorder2 = StepRecorder()
        with recorder2.instrument():
            recorder2.total = 0
            result = table.attach_online(
                "cand", CAND_LO, CAND_HI, BATCH, lambda n: None)
        publish_steps = recorder2.total
        report["vm_publish_success"] = {
            "total_steps_including_validation_tx": publish_steps,
            "per_connection_steps": recorder2.per_connection,
        }
        print("VM successful publish:",
              json.dumps(report["vm_publish_success"], indent=1))
        check("second re-entry returns None", result is None)

        # A now has the 2047 remaining candidate records (key 0 collapsed
        # with the earlier default write), all in one commit seq.
        raw = sqlite3.connect(path)
        try:
            a_rows = raw.execute(
                "SELECT seq, COUNT(*), MIN(event_key), MAX(event_key) "
                "FROM sub_events WHERE sub='A' GROUP BY seq "
                "ORDER BY seq").fetchall()
            a_pub = raw.execute(
                "SELECT seq, COUNT(*) FROM sub_events "
                "WHERE sub='A' AND seq > ? GROUP BY seq",
                (ack_cursor[0],)).fetchall()
            b_rows = raw.execute(
                "SELECT seq, event_key, body FROM sub_events "
                "WHERE sub='B' ORDER BY seq, event_key").fetchall()
        finally:
            raw.close()
        check("A publish delivered exactly keys 1..2047 in one seq",
              a_pub == [(a_pub[0][0], 2047)]
              and [r[1] for r in a_pub] == [2047], repr(a_pub))
        pub_seq = a_pub[0][0]
        a_keys = [k for (s, k, b) in table.poll("A", 32)]  # first page only
        check("A first poll page starts at key 1", a_keys[:3] == [1, 2, 3],
              repr(a_keys[:5]))
        check("B has exactly the default first key and publish second key",
              [(s, k) for s, k, _ in b_rows]
              == [(seq_first, FIRST_KEY), (pub_seq, SECOND_KEY)],
              repr([(s, k) for s, k, _ in b_rows]))
        check("B second key shares A's publish seq",
              b_rows[1][0] == pub_seq and b_rows[1][2] == CAND_BODY)
        # Real-time read shows the union once.
        rows = table.read(CAND_LO, CAND_HI)
        check("read sees all 2048 candidate keys once",
              len(rows) == 2048 and len({k for k, _ in rows}) == 2048,
              f"count={len(rows)}")

        # ---- archive eviction of A's unacked third candidate key (key 2) ----
        count, digest = table.seal("evict", "cand", 2, 3)
        check("archive cut fixes one key", count == 1, f"count={count}")
        retired = table.retire("evict", digest)
        check("retire clears exactly the third key", retired == 1,
              f"retired={retired}")
        check("real-time read lacks key 2 after retire",
              table.read(2, 3) == [])
        check("retire retry is a no-op", table.retire("evict", digest) == 0)

        # Write the key back with NEW bytes.
        routed = table.insert(THIRD_KEY, NEW_BODY)
        check("reinsert routes to published cand", routed == "cand", routed)
        check("real-time read sees only the new body",
              table.read(2, 3) == [(THIRD_KEY, NEW_BODY)])

        # ---- reopen and consume A: old body, delete, new body in order ----
        reopened = Table(path)
        triple = _drain_key_triple(reopened, "A", THIRD_KEY)
        seq_old, _k, body_old = triple[0]
        seq_del, _k, body_del = triple[1]
        seq_new, _k, body_new = triple[2]
        check("A delivers exactly old body -> delete -> new body",
              len(triple) == 3
              and triple[0] == (pub_seq, THIRD_KEY, CAND_BODY)
              and body_del is None and seq_del > pub_seq
              and triple[2] == (seq_new, THIRD_KEY, NEW_BODY)
              and seq_new > seq_del,
              repr([(s, k, b) for s, k, b in triple]))
        check("reopened real-time read only new body",
              reopened.read(2, 3) == [(THIRD_KEY, NEW_BODY)])

        # B was never touched by the key-2 eviction/reinsertion.
        b_final = table.poll("B", 32)
        check("B still holds its two unacked records",
              [(s, k) for s, k, _ in b_final]
              == [(seq_first, FIRST_KEY), (pub_seq, SECOND_KEY)],
              repr([(s, k) for s, k, _ in b_final]))

    out = Path(__file__).with_name("vm_steps_record.json")
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print("\nVM step record written to", out)
    print("SUMMARY", json.dumps({
        "reentry_rejected_total": report["vm_reentry_rejected"]["total_steps"],
        "reentry_max_scan_segment":
            report["vm_reentry_rejected"]["max_scan_segment_steps"],
        "budget_cap": cap,
        "publish_success_total":
            report["vm_publish_success"]["total_steps_including_validation_tx"],
    }, indent=2))


if __name__ == "__main__":
    run()
