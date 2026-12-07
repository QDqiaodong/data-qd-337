# Staged table partitions

`Table` provides an integer event keyspace over a local SQLite database. A bulk loader calls `stage(name, rows)` with `(event_id, bytes)` records and then `attach(name, lo, hi)`. Attach publishes a half-open interval after checking for overlap with live intervals and confirming that every staged key belongs. Readers see only published partitions. `insert` routes to the active owner and returns its name. An unowned key raises `NoPartition`.

Stage, attach, and insert each write in a SQLite transaction. An attach rejected for overlap or out-of-range content leaves the live routing and staged rows unchanged. Reads return a consistent ordered range across partition boundaries. All partitions share one database. Keys fit SQLite signed integers, and a key can occur at most once in its partition.

## Default partition

`set_default(name)` publishes a staged partition as the sole default route and returns `None`. Every staged key of the default must be outside the ranges of the live (`attach`ed) partitions, otherwise it raises `PartitionConflict`. Once a default exists:

* `insert(key, body)` for a key with no live owner writes the default partition and returns its name.
* `read(lo, hi)` returns the default records inside the range in ascending key order, even when the range was never published.
* A plain `attach` never covers an existing default record: if a default key lies inside the requested interval the attach is refused with `PartitionConflict`. A default partition can also never be attached itself.
* A second `set_default` call is refused.

Without a default the old entry points behave exactly as before: an unowned key still raises `NoPartition`.

## Online attachment

`attach_online(name, lo, hi, batch, checkpoint)` turns a staged partition into a live range without blocking writes to the default. It requires a default partition and applies the same staged-partition, interval, and overlap checks as `attach`, and the candidate may hold at most 65536 rows. `batch` must be a non-boolean integer in 1..32 and `checkpoint` must be callable.

The candidate is scanned in ascending key order, at most `batch` keys per transaction. For every key the candidate body is compared with a default record of the same key: identical bytes means the two records will be delivered once, differing bytes (or a key outside `[lo, hi)`) raises `PartitionConflict`. After each confirmed batch the progress is stored in its own transaction, then `checkpoint(confirmed)` is called with the cumulative confirmed count while **no write transaction is open**. The callback may therefore take its time; other processes can keep calling `stage`, `insert`, and `read` during the pause. The callback's own work is not part of the scan.

Until publication `read` only shows records that were already visible (published partitions plus the default). During that window `insert` first checks for a duplicate among the visible keys, then compares the new body with a same-key candidate: a duplicate key raises `IntegrityError`, differing candidate bytes raise `PartitionConflict`, and the same bytes (or no candidate key) are written to the default as usual and become readable. Whether that candidate key has already been confirmed does not change the rule.

Publication is one atomic transaction: the range becomes live, `read` sees the union of default and candidate records (identical `(key, bytes)` duplicates delivered once), and later `insert` calls route to the new partition while still rejecting existing keys. Duplicate default records that equal their candidate counterpart remain in the default partition but are collapsed by `read`.

A `checkpoint` exception propagates unchanged. Because progress is durable, a later process may call `attach_online` again with the same name and interval, optionally with a different `batch`, and the scan resumes from the last confirmed count.

Only one attach may be in flight per database, enforced by a `path + ".attach-lock"` advisory file lock across processes. While it runs, another `attach_online`, a plain `attach`, a `set_default`, or a `cancel_attach` raises `PartitionConflict`; `stage`, `insert`, and `read` are not blocked. If the running attach stops (for example the process exits) the job stays recorded.

`cancel_attach(name, batch, checkpoint)` cancels that recorded job when the attach is no longer running. It scans the candidate in batches with the same callback discipline and returns `None` once the job is cleared; re-entry after an exception or process exit resumes from the recorded scan count. While cancellation is in progress the write and read rules are unchanged. After cancellation the staged candidate is still attachable and every default record or successful write stays readable. Cancelling without a matching in-flight job, or starting/cancelling two operations concurrently, raises `PartitionConflict`. Invalid intervals, batches, or callbacks raise `ValueError`.

Every `Table` connection used by the entry methods runs a SQLite progress handler, so a test can count VM steps for every connection opened by an attach or cancellation. The budget per segment (entry to first callback, between callbacks, last callback to return) is `1000 + 128 * batch`; a candidate with no rows is measured as one operation. A single-key `read(k, k + 1)` in a pending or newly attached range stays under 1000 steps.

## Run locally

Python 3.9+ with standard library SQLite. The demo uses synthetic events in a temporary database.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

The full test suite includes `test_online.py`, which exercises the 8192 outside-default-key / 1024 candidate-key scenario with `batch=8`, process-exit resumes and cancellations, and the VM step budget above. Measured on that fixture, attach segments peak at 851 VM steps (cap 2024), cancellation segments at 423, and single-key reads in the pending and newly attached range at 164 steps (cap 1000).
