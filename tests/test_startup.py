"""Protection and cleanup checks for cold-start read-ahead."""
from contextlib import closing
import fcntl
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from sherlock_edge import storage
from .cases import compare, fixtures
from .test_cycle import Clock
from .test_journal import BOOT, TARGET, Harness, fixture_case as journal_fixture
from .test_storage import budget, sample, fixture_case as storage_fixture


class Startup(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name)/"data.sqlite3"
        with storage.Writer(self.path, boot=BOOT) as writer:
            item = sample(writer)
            self.assertEqual(writer.save_current(item,budget()).persistence,"committed")

    def capture_sql(self):
        connect = sqlite3.connect
        statements = []
        handles = []

        def observed(*args, **kwargs):
            connection = connect(*args, **kwargs)
            connection.set_trace_callback(statements.append)
            handles.append(connection)
            return connection

        return patch.object(storage.sqlite3, "connect", observed), statements, handles

    def test_read_ahead_preserves_integrity_order_and_bytes(self):
        original = sha256(self.path.read_bytes()).hexdigest()
        recorder, statements, _ = self.capture_sql()
        with recorder, patch.object(storage, "PREFETCH_MIN", 1):
            # Even a failed performance hint must leave SQLite's checks intact.
            with patch.object(storage.os, "posix_fadvise", side_effect=OSError("synthetic hint failure")) as rejected:
                with storage.Writer(self.path, boot=BOOT):
                    pass
            rejected.assert_called_once()
        self.assertLess(statements.index("PRAGMA quick_check"), statements.index("PRAGMA foreign_key_check"))
        self.assertEqual(sha256(self.path.read_bytes()).hexdigest(),original)

    def test_small_database_does_not_prefetch(self):
        with patch.object(storage.os, "posix_fadvise") as advice:
            with storage.Writer(self.path, boot=BOOT):
                pass
            advice.assert_not_called()

    def test_sqlite_checks_still_reject_corrupted_data_page(self):
        with closing(sqlite3.connect(self.path)) as con:
            page_size, = con.execute("PRAGMA page_size").fetchone()
            page, = con.execute("SELECT rootpage FROM sqlite_schema WHERE name='observations'").fetchone()
        with self.path.open("r+b") as stream:
            stream.seek((page-1)*page_size)
            stream.write(b"\x00")
        recorder, statements, _ = self.capture_sql()
        with recorder, patch.object(storage, "PREFETCH_MIN",1):
            with self.assertRaises((storage.StorageError,sqlite3.DatabaseError)):
                storage.Writer(self.path,boot=BOOT)
        self.assertIn("PRAGMA quick_check",statements)

    def test_journal_cursor_mismatch_is_still_rejected(self):
        journal = Harness(self.path.parent)
        with journal.writer:
            journal.baseline()
            journal.writer.con.execute("UPDATE journal_progress SET cursor='invalid'")
        with patch.object(storage, "PREFETCH_MIN", 1):
            with self.assertRaisesRegex(storage.StorageError,"journal_checkpoint_integrity"):
                storage.Writer(journal.path,boot=BOOT,journal_subject=TARGET.key)

    def test_prefetch_timeout_releases_connection_file_and_writer_lock(self):
        clock = Clock()
        fdopen = storage.os.fdopen
        source_handles = []

        class SlowFile:
            def __init__(self, descriptor, *args, **kwargs):
                self.handle = fdopen(descriptor,*args,**kwargs)
                source_handles.append(self.handle)

            def __enter__(self):
                return self

            def __exit__(self, *_):
                self.handle.close()

            def fileno(self):
                return self.handle.fileno()

            def readinto(self, buffer):
                count = self.handle.readinto(buffer)
                clock.ns = storage.RECOVERY + 1
                return count

        recorder, statements, handles = self.capture_sql()
        with recorder, patch.object(storage,"PREFETCH_MIN",1), patch.object(storage.os,"fdopen",SlowFile):
            with self.assertRaisesRegex(TimeoutError,"storage deadline"):
                storage.Writer(self.path,boot=BOOT,now=clock)
        self.assertNotIn("PRAGMA quick_check",statements)
        self.assertEqual(len(source_handles),1)
        self.assertTrue(source_handles[0].closed)
        self.assertEqual(len(handles),1)
        with self.assertRaises(sqlite3.ProgrammingError):
            handles[0].execute("SELECT 1")
        with self.path.with_suffix(".sqlite3.writer").open("ab") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        with storage.Writer(self.path,boot=BOOT) as reopened:
            self.assertEqual(reopened.con.execute("PRAGMA quick_check").fetchone(),("ok",))

    def test_reopen_after_abnormal_exit_and_after_restore_with_prefetch(self):
        cases = fixtures()
        with patch.object(storage, "PREFETCH_MIN", 1):
            for case, replay in (("DB-06", storage_fixture), ("DB-07", journal_fixture)):
                with self.subTest(case=case):
                    expect = cases[case]["expect"]
                    observed = replay(case, cases[case]["input"])
                    self.assertTrue(compare(observed, expect), observed)
