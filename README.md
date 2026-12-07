# Staged table partitions

`Table` provides an integer event keyspace over a local SQLite database. A bulk loader calls `stage(name, rows)` with `(event_id, bytes)` records and then `attach(name, lo, hi)`. Attach publishes a half-open interval after checking for overlap with live intervals and confirming that every staged key belongs. Readers see only published partitions. `insert` routes to the active owner and returns its name. An unowned key raises `NoPartition`.

Stage, attach, and insert each write in a SQLite transaction. An attach rejected for overlap or out-of-range content leaves the live routing and staged rows unchanged. Reads return a consistent ordered range across partition boundaries. All partitions share one database. Keys fit SQLite signed integers, and a key can occur at most once in its partition. There is no default route or detach operation.

## Run locally

Python 3.9+ with standard library SQLite. The demo uses synthetic events in a temporary database.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
before_attach=[]
refused=event 9 lies outside [0, 9) visible=[]
routed_to=ready
reopened=[(8, b'live'), (9, b'backfill')]
```
