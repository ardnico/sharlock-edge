"""Regression checks for period handoff and bounded archive hashing."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from sherlock_edge.cycle import PERIOD, STORE
from sherlock_edge.restore import backup, prepare
from sherlock_edge.storage import Budget, Writer
from .test_cycle import Clock
from .test_storage import sample


class StorageHandoff(unittest.TestCase):
    def test_previous_period_progress_callback_cannot_cancel_new_storage(self):
        clock = Clock()
        with TemporaryDirectory() as temp, Writer(Path(temp)/"live.db", boot="boot", now=clock) as writer:
            previous = Budget(STORE, clock)
            first = sample(writer)
            self.assertEqual(writer.save_current(first, previous).persistence, "committed")
            # Fire the previous callback on the first VM step so this does
            # not depend on statement-cache and SQLite opcode counts.
            writer.con.set_progress_handler(lambda: int(clock() >= previous.deadline), 1)
            clock.ns = PERIOD
            entry = sample(writer, 1)
            current = Budget(clock() + STORE, clock)
            receipt = writer.save_current(entry, current)
            self.assertEqual(receipt.persistence, "committed", receipt)
            self.assertEqual(writer._lookup(entry.id), entry.body)

    def test_archive_and_restore_do_not_read_entire_database_as_bytes(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            with Writer(folder/"live.db", boot="boot"):
                pass
            archive = folder/"archive.db"
            candidate = folder/"candidate.db"
            with patch.object(Path, "read_bytes", side_effect=AssertionError("whole file read")):
                manifest = backup(folder/"live.db", archive)
                generation = prepare(archive, candidate, manifest, approved=True)
            self.assertNotEqual(generation, manifest["generation"])
