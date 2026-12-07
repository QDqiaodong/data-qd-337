from pathlib import Path
from tempfile import TemporaryDirectory

from partitions import PartitionConflict, Table


with TemporaryDirectory() as directory:
    path = Path(directory) / "events.db"
    table = Table(path)
    table.stage("ready", [(9, b"backfill")])
    print(f"before_attach={table.read(0, 20)}")
    try:
        table.attach("ready", 0, 9)
    except PartitionConflict as exc:
        print(f"refused={exc} visible={table.read(0, 20)}")
    table.attach("ready", 0, 10)
    print(f"routed_to={table.insert(8, b'live')}")
    print(f"reopened={Table(path).read(0, 20)}")
