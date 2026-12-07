from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from partitions import NoPartition, PartitionConflict, Table


class PartitionTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "events.db"
        self.table = Table(self.path)

    def test_attach_controls_visibility_and_write_routing_after_reopen(self):
        self.table.stage("one", [(9, b"old")])
        self.table.stage("two", [(10, b"boundary")])
        self.assertEqual(self.table.read(0, 20), [])
        self.table.attach("one", 0, 10)
        with self.assertRaises(NoPartition):
            self.table.insert(10, b"unrouted")
        self.table.attach("two", 10, 20)
        self.assertEqual(self.table.insert(12, b"new"), "two")
        self.assertEqual(Table(self.path).read(9, 13),
                         [(9, b"old"), (10, b"boundary"), (12, b"new")])

    def test_failed_attachment_preserves_routing_and_staged_rows(self):
        self.table.stage("existing", [(5, b"live")])
        self.table.attach("existing", 0, 10)
        self.table.stage("candidate", [(19, b"staged")])
        with self.assertRaisesRegex(PartitionConflict, "overlapping"):
            self.table.attach("candidate", 5, 20)
        with self.assertRaisesRegex(PartitionConflict, "event 19"):
            self.table.attach("candidate", 10, 19)
        self.assertEqual(self.table.read(0, 30), [(5, b"live")])
        with self.assertRaises(NoPartition):
            self.table.insert(19, b"outside")
        self.table.attach("candidate", 10, 20)
        with self.assertRaises(sqlite3.IntegrityError):
            self.table.insert(19, b"duplicate")
        self.assertEqual(self.table.read(10, 20), [(19, b"staged")])
