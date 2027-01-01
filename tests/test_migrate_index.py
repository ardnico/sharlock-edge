"""Use closed synthetic DBs to exercise the product migration path."""
from argparse import Namespace
from contextlib import closing
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from sherlock_edge import cli, migrate_index, restore, storage
from .test_storage import T1, T2, UTC, budget, sample


class HistoryIndexTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.source = self.root / "source.sqlite3"
        with storage.Writer(self.source, boot="demo") as writer:
            self.generation = writer.generation
            for seq in range(8):
                for target in (T1, T2):
                    receipt = writer.save_current(sample(writer, seq, target, failed=seq % 2 == 1),
                                                  budget())
                    self.assertEqual(receipt.persistence, "committed")
        with closing(sqlite3.connect(self.source)) as con:
            con.execute("DROP INDEX " + storage.HISTORY_INDEX)
        self.digest = restore._digest(self.source)

    def destination(self, name):
        directory = self.root / name
        directory.mkdir()
        return directory / "prepared.sqlite3"

    def test_legacy_readable_and_offline_migration_preserves_rows(self):
        with self.assertRaisesRegex(storage.StorageError, "history_index_migration_required"):
            storage.Writer(self.source, boot="demo", create=False)
        dest = self.destination("candidate")
        self.assertEqual(migrate_index.prepare(self.source, dest), self.generation)
        again = self.destination("reindexed")
        self.assertEqual(migrate_index.prepare(dest, again), self.generation)
        with closing(sqlite3.connect(self.source)) as old, closing(sqlite3.connect(dest)) as new:
            for table in ("metadata", "observations", "events", "checkpoints"):
                sql = f"SELECT rowid,* FROM {table} ORDER BY rowid"
                self.assertEqual(old.execute(sql).fetchall(), new.execute(sql).fetchall())
        for cmd in ("history", "events"):
            for limit in (1, 3, 1000):
                for start, end in (("2026-12-31T23:59:59.000000Z", UTC),
                                   (UTC, "2027-01-01T00:00:01.000000Z")):
                    values = []
                    for db in (self.source, dest, again):
                        args = Namespace(command=cmd, limit=limit, db=db, source=T1.key[0],
                                         target=T1.key[1], scope=T1.key[2], start=start, end=end)
                        value = cli.query(args, {}, "demo")
                        self.assertEqual(value["status"], "ok")
                        values.append(cli.wire(value))
                    self.assertEqual(len(set(values)), 1)
        self.assertEqual(restore._digest(self.source), self.digest)

    def test_no_overwrite_sidecars_or_active_write_lock(self):
        dest = self.destination("checks")
        dest.write_bytes(b"existing")
        with self.assertRaisesRegex(storage.StorageError, "new_destination_required"):
            migrate_index.prepare(self.source, dest)
        self.assertEqual(dest.read_bytes(), b"existing")
        dest.unlink()
        sidecar = self.source.with_suffix(".sqlite3-journal")
        sidecar.touch()
        with self.assertRaisesRegex(storage.StorageError, "sqlite_sidecar_present"):
            migrate_index.prepare(self.source, dest)
        sidecar.unlink()
        ready = self.destination("indexed")
        migrate_index.prepare(self.source, ready)
        with storage.Writer(ready, boot="demo", create=False):
            with self.assertRaises(BlockingIOError):
                migrate_index.prepare(ready, dest)
        self.assertFalse(dest.exists())
        self.assertEqual(restore._digest(self.source), self.digest)

    def test_cutoff_before_candidate_exposure_and_retry(self):
        dest = self.destination("interrupted")
        run = """import os, sys
from sherlock_edge import migrate_index
migrate_index.os.link = lambda *_: os._exit(73)
migrate_index.prepare(sys.argv[1],sys.argv[2])"""
        proc = subprocess.run([sys.executable, "-B", "-c", run, self.source, dest], timeout=20)
        self.assertEqual(proc.returncode, 73)
        self.assertFalse(dest.exists())
        self.assertEqual(migrate_index.prepare(self.source, dest), self.generation)
        self.assertEqual(restore._digest(self.source), self.digest)

    def test_wrong_index_or_unknown_version_refused(self):
        for reason, sql in (("history_index_mismatch",
                             f"CREATE INDEX {storage.HISTORY_INDEX} ON observations(target)"),
                            ("schema_version", "PRAGMA user_version=2"),
                            ("rollback_journal_required", "PRAGMA journal_mode=WAL")):
            original = self.root / (reason + ".db")
            restore.backup(self.source, original)
            with closing(sqlite3.connect(original)) as con:
                con.execute(sql)
            digest = restore._digest(original)
            dest = self.destination(reason)
            with self.assertRaisesRegex(storage.StorageError, reason):
                migrate_index.prepare(original, dest)
            self.assertFalse(dest.exists())
            self.assertEqual(restore._digest(original), digest)

    def test_product_limits_and_expected_index(self):
        fresh = self.destination("fresh")
        self.assertEqual((storage.MAX_DB, storage.MAX_STATE), (1 << 30, 3 << 30))
        with storage.Writer(fresh, boot="demo") as writer:
            storage.check_history_index(writer.con)
            page, = writer.con.execute("PRAGMA page_size").fetchone()
            pages, = writer.con.execute("PRAGMA max_page_count").fetchone()
            self.assertEqual(page * pages, storage.MAX_DB)
            self.assertEqual(writer.save_current(sample(writer), budget()).persistence, "committed")
        with patch("sherlock_edge.migrate_index.shutil.disk_usage", return_value=SimpleNamespace(free=0)):
            dest = self.destination("full")
            with self.assertRaisesRegex(storage.StorageError, "migration_headroom"):
                migrate_index.prepare(self.source, dest)
            self.assertFalse(dest.exists())
