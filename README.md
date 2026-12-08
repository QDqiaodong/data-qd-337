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

## Key-range change subscriptions

`subscribe(name, lo, hi, capacity)` registers a durable, half-open `[lo, hi)` logical-change subscription and returns `None`. Only changes committed after registration are delivered. `name` is 1–32 ASCII letters, digits or hyphens; `lo`/`hi` are non-boolean SQLite signed integers with `lo < hi`; `capacity` is a non-boolean integer from 16 bytes to 64 MiB. Malformed arguments raise `ValueError`; an unknown subscription, a reused name, more than two distinct names per database (there is no unsubscribe), or registration while an attach/cancel is running or a recorded online-attach job is unresolved raises `PartitionConflict`.

`poll(name, limit)` returns up to `limit` (1–32, non-boolean) records `(seq, key, body)` from the unacknowledged head, ordered by `(seq, key)`. `seq` is a persistent monotonic commit sequence (gaps are allowed); every record produced by one effective commit shares the same `seq` across all subscriptions. New records carry the raw bytes; logical deletions carry `body is None`.

`ack(name, through)` acknowledges the whole prefix through the cursor `(seq, key)` and returns `None`. The cursor must name a delivered record; a repeated or earlier cursor is a no-op, and any other cursor raises `PartitionConflict`. The ack frontier is durable, so reopening a process redelivers the same unacked prefix; delivery bodies are copied into the subscription store, so source rows being retired or a key being reinserted never rewrites an old delivery.

Each unacked record bills `16 + len(body)` bytes (a deletion bills exactly 16). After the legacy validation of an operation passes, if any subscription's current unacked billing plus that operation's net-new records exceeds its `capacity`, the whole transaction raises `Backpressure` (a `PartitionConflict` subclass) and rolls back: the real-time mutation and every subscription queue stay unchanged. A successful `ack` releases only that subscription's quota; writes outside a subscription's range never bill it and keep committing while its consumer is behind. Online attachment judges quota only at the atomic final publication; a rejection leaves the durable scan progress intact, so the same `attach_online` can be re-entered after an `ack`, or the job cancelled through the original `cancel_attach`.

Delivery follows `read`'s logical visibility:

* `stage`, the attach scan checks, and `cancel_attach` deliver nothing.
* `set_default`, plain `attach`, `attach_online` publication and `insert` deliver only keys that become visible for the first time.
* At online publication a candidate key whose same-key, same-byte record was already written to the default (before or during the scan window) is delivered only by that earlier default write; the publication emits no duplicate.
* `seal` delivers nothing; `retire` appends one deletion per logical key that actually disappears (a key with a surviving visible copy emits nothing); a wrong digest or a confirmed-archive retry delivers nothing.

`test_subscriptions.py` covers validation, ordering, prefix acks, restart redelivery, quota atomicity, every visibility rule and the full cross-process acceptance scenario. `measure_acceptance.py` runs the specified `batch=8` / 2048 single-byte candidate acceptance (A covers all with capacity `17*2048+32`, B covers the first two keys with capacity 34; the first callback's other process writes the first key's identical bytes to the default and a 32-byte out-of-candidate record for A, then kills the attach process; the first re-entry is rejected by A's quota `65 + 2047*17 = 34864 > 34848`; acking only A makes the re-entry publish 2047 remaining candidates in one commit while B keeps one first-key record plus the shared-seq second key; an archive retire of the third candidate key followed by a new-byte reinsert yields old body → delete → new body). It writes `vm_steps_record.json`. Measured on the reference machine: resume scan segments peak at 508 VM steps (cap `1000 + 128*8 = 2024`) with both subscriptions registered; the rejected final-publish connection costs 10533 steps; the successful publish call totals 64023 steps (189 for its validation transaction and 63834 for the fan-out publication transaction).

## Cold archives and per-instance retirement

A cold receiver pages a fixed cut of one published partition and confirms the full receipt by digest; the source then retires exactly the cut instances while the partition keeps routing new writes.

* `seal(archive_id, part, lo, hi, *, on_cut=None)` fixes one visible cut of the half-open interval `[lo, hi)`, which must be nonempty and fully contained in the published range of `part`. The cut includes the named partition's rows and the visible records left in the default partition inside the interval; identical `(key, bytes)` physical copies (for example a default copy and its online-attached counterpart) are delivered and counted once. It returns `(count, digest)` where `digest` is the raw 32-byte SHA-256 of the records in ascending key order, each encoded as `struct.pack('>qI', key, len(body))` followed by the raw body. A zero-record gap hashes the empty concatenation. An archive holds at most 1024 keys and each body at most 64 KiB.
* The archive payload is a streaming frame file `<db>.archives/<archive_id>.arc` containing exactly those digest frames; metadata and per-copy instance tokens live in `archives` and `archive_copies`. The cut is read through the `events_key` index in key order, so a full 1024 x 64 KiB archive is streamed without holding bodies in memory.
* `on_cut()` runs exactly once, after the cut is fixed and before the archive becomes readable, with no SQLite connection or write lock held; other processes may `insert` and `read` meanwhile. An exception propagates unchanged and leaves no readable archive; if the process exits inside the callback the deterministic `.tmp` staging file is left behind but no archive row is committed, so retrying the same archive id re-takes the cut (and therefore includes writes that landed in between). A successful seal retried with the same `(archive_id, part, lo, hi)` returns the stored `(count, digest)` without calling `on_cut` again.
* `archive_page(archive_id, after, limit)` returns at most `limit` `(key, body)` pairs with `key > after` in ascending order; `after=None` starts at the beginning and `limit` is a non-boolean integer from 1 to 32. Sealed archives are immutable and reopenable from another process with stable paging even after live rows are retired or reinserted.
* `retire(archive_id, digest)` checks the receiver-computed raw digest against the sealed digest (a mismatch raises `PartitionConflict` and changes nothing), atomically revokes the archive's paging qualification, and deletes the cut physical instances that are still alive — every live visible copy of the same logical instance (the partition row and any identical default copy) — matched by the per-row instance token captured at the cut. It returns the number of distinct logical keys actually cleared. A retry with the same digest after confirmation returns 0. An instance already dead is never deleted again: a key reinserted with identical bytes after its cut instance was retired is a new generation with a new token and survives a later archive's retirement. Keys written after the cut are always retained, and retirement never changes partition ranges or write routing. The payload file is reclaimed at retirement, keeping the database directory bounded across seal/retire/reinsert cycles.
* Archive ids are 1–32 ASCII letters, digits or hyphens. A database uses at most 4096 archive ids over its lifetime (confirmed tombstones count), at most 4 archives may be unconfirmed (`sealed`) at once, and a confirmed (retired) id can never be sealed again; reusing a sealed id with different parameters is a conflict. Malformed ids, intervals, cursors or limits (including boolean values and out-of-SQLite-integer-range numbers) raise `ValueError`; range-not-owned, over-limit, id conflict, unreadable archive and digest mismatch raise `PartitionConflict`.
* A separate `<db>.archive-lock` advisory lock serializes one `seal` or `retire` at a time across processes (a concurrent one raises `PartitionConflict`). `archive_page`, `read`, `insert`, `stage` and the attach locks are not blocked by it.

## Run locally

Python 3.9+ with standard library SQLite. The demo uses synthetic events in a temporary database.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

The full test suite includes `test_online.py`, which exercises the 8192 outside-default-key / 1024 candidate-key scenario with `batch=8`, process-exit resumes and cancellations, and the VM step budget above. Measured on that fixture, attach segments peak at 851 VM steps (cap 2024), cancellation segments at 423, and single-key reads in the pending and newly attached range at 164 steps (cap 1000).
