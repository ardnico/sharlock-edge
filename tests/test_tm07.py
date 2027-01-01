"""Production recovery path, using disposable databases and deterministic faults."""

from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import json
import sqlite3
import unittest

from sherlock_edge import cli, recovery_store
from sherlock_edge.collection import Collection
from sherlock_edge.contract import Scope
from sherlock_edge.cycle import PERIOD, SECOND, Target
from sherlock_edge.restore import backup, prepare
from sherlock_edge.storage import Budget, Writer
from .test_cycle import Clock, Input
from .test_retention_recovery import DAY, stamp
from .test_storage import T1, T2, error, sample


class Job:
    def __init__(self, root, targets=(T1,), generation=None):
        self.root = root
        self.clock = Clock()
        state = root/"state"
        (root/"runtime").mkdir()
        state.mkdir()
        self.path = state/"db.sqlite3"
        if generation:
            with Writer(self.path, boot="test-boot", now=self.clock) as initial:
                initial.con.execute("UPDATE metadata SET generation=?", (generation,))
        self.source = Input(self.clock, [])
        self.collection = Collection.open(self.path, root/"runtime"/"status", boot="test-boot",
            now=self.clock, targets=targets, anchor=0, source=self.source, create=True)
        self.writer = self.collection.writer

    def budget(self):
        return Budget(self.clock.ns + 2*SECOND, self.clock)

    def records(self, statement="SELECT id,marker,body FROM recovery_events ORDER BY serial"):
        with sqlite3.connect(self.path) as observer:
            return observer.execute(statement).fetchall()

    def count(self):
        return self.records("SELECT count(*) FROM observations")[0][0]

    def seed(self, target=T1, seq=0):
        return self.writer.save_current(sample(self.writer, seq, target), self.budget())

    def fail(self, target=T1, seq=1, stage="before_commit"):
        self.clock.ns = seq*PERIOD

        def inject(point, _):
            if point == stage:
                raise error(sqlite3.SQLITE_IOERR)

        self.writer.hook = inject
        receipt = self.seed(target, seq)
        self.writer.hook = lambda *_: None
        return receipt


class CommitFailure:
    def __init__(self, connection):
        self.connection = connection

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def commit(self):
        raise error(sqlite3.SQLITE_IOERR)


def fixture_case(data):
    target = Target(Scope("read_systemd", data["source_id"], (data["target_id"],),
                          data["scope_revision"], "demo-clock"), data["target_id"])
    with TemporaryDirectory() as temp:
        job = Job(Path(temp), (target,), generation=data["restore_generation"])
        with job.writer:
            assert job.seed(target).persistence == "committed"
            before = job.writer.recovery_points[target.key]
            assert job.fail(target).reason == "io_error"
            observed_before = job.count()
            with patch("sherlock_edge.storage.utc_now", return_value=stamp(PERIOD)):
                job.collection.recover()
            committed = job.records()
            assert committed and len(committed) == 1 and not job.source.calls
            record_id, marker_id, _ = committed[0]
            marker = json.loads(marker_id)
            event = json.loads(record_id)
            assert event == [data["restore_generation"], "recovery", marker,
                             "collector", "1", data["recovery_kind"], 0]
            assert marker[4:6] == [before, None]
            # Re-submit the same typed marker against the durable store.
            body = json.loads(committed[0][2])
            item = recovery_store.Marker(marker[0], target.key, before, None, body["confirmed_at"],
                body["confirmed_mono_ns"], body["run_id"], body["boot_id"])
            receipt = recovery_store.RecoveryBatch(item.generation, item.run, (item,))
            for _ in range(data["same_marker_attempts"]):
                assert job.writer.save(receipt, job.budget()).duplicate
            return dict(trigger_kind=event[1], trigger_id=[*marker[:4], data["last_checkpoint_id"],
                        data["next_checkpoint_id"], marker[6]], events_committed=len(job.records()),
                        observation_created=job.count() != observed_before)


class RecoveryMarkerTests(unittest.TestCase):
    def job(self, targets=(T1,)):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        job = Job(Path(temp.name), targets)
        self.addCleanup(job.writer.close)
        return job

    def test_unknown_reconciles_committed_or_absent_with_no_new_observation(self):
        for already_committed in (False, True):
            with self.subTest(already_committed=already_committed):
                job = self.job()
                self.assertEqual(job.seed().persistence, "committed")
                previous = job.writer.recovery_points[T1.key]
                self.assertEqual(job.fail().reason, "io_error")
                seen_before, seen_after, ambiguous = [], [], []
                would_fail = True
                real = job.writer.recover

                def fault(stage, con):
                    nonlocal would_fail
                    if stage == "before_recovery_commit":
                        seen_before.append(len(job.records()))
                        if not already_committed and would_fail:
                            would_fail = False
                            job.writer.con = CommitFailure(con)
                    if stage == "after_recovery_commit":
                        seen_after.append(len(job.records()))
                        if already_committed and would_fail:
                            would_fail = False
                            raise error(sqlite3.SQLITE_IOERR)

                def lookup(budget):
                    if job.writer.pending is not None:
                        ambiguous.append(job.writer.pending)
                        self.assertEqual(job.seed(seq=2).reason, "reconciliation_required")
                    return real(budget)

                job.writer.hook = fault
                with patch.object(job.writer, "recover", side_effect=lookup):
                    job.collection.recover()
                self.assertFalse(job.collection.recovery_pending())
                self.assertEqual(job.count(), 1)
                self.assertEqual(job.source.calls, [])
                self.assertEqual(len(job.records()), 1)
                self.assertEqual(len(ambiguous), 1)
                self.assertEqual(ambiguous[0].markers[0].previous, previous)
                self.assertEqual(seen_before, [0] if already_committed else [0, 0])
                self.assertEqual(seen_after, [1])
                self.assertTrue(job.writer.save(ambiguous[0], job.budget()).duplicate)
                self.assertEqual(job.count(), 1)
                different = replace(ambiguous[0].markers[0], confirmed_at=stamp(2*PERIOD))
                conflict = replace(ambiguous[0], markers=(different,))
                receipt = job.writer.save(conflict, job.budget())
                self.assertEqual(receipt.reason, "conflict")
                self.assertEqual(job.count(), 1)
                self.assertEqual(len(job.records()), 1)

    def test_unknown_original_commit_supplies_both_checkpoint_ids(self):
        job = self.job()
        first = sample(job.writer)
        self.assertEqual(job.writer.save_current(first, job.budget()).persistence, "committed")
        self.assertEqual(job.fail(stage="after_commit").persistence, "commit_unknown")
        second = job.writer.pending
        job.collection.recover()
        marker = json.loads(job.records()[0][1])
        self.assertEqual(marker[4:6], [first.id, second.id])
        self.assertEqual(job.count(), 2)
        self.assertFalse(job.collection.recovery_pending())

    def test_restart_and_next_confirmed_observation_refine_without_rewriting(self):
        job = self.job()
        self.assertEqual(job.seed().persistence, "committed")
        job.fail()
        with patch("sherlock_edge.storage.utc_now", return_value=stamp(PERIOD)):
            job.collection.recover()
        original, = job.records()
        job.writer.close()
        job.clock.ns = 2*PERIOD
        with Writer(job.path, boot="test-boot", now=job.clock) as restarted:
            Collection(restarted, job.root/"runtime"/"status", (T1,), 2*PERIOD, job.source)
            next_observation = sample(restarted, 2, utc=stamp(job.clock.ns))
            self.assertEqual(restarted.save_current(next_observation, job.budget()).persistence, "committed")
        first, refinement = job.records()
        self.assertEqual(first, original)
        self.assertEqual(json.loads(refinement[2])["refines"], json.loads(original[0]))
        marker = json.loads(refinement[1])
        self.assertEqual(marker[4], json.loads(original[1])[4])
        self.assertEqual(marker[5], next_observation.id)
        self.assertEqual(job.count(), 2)

    def test_cli_scope_range_and_legacy_database(self):
        job = self.job((T1, T2))
        self.assertEqual(job.seed(T1).persistence, "committed")
        self.assertEqual(job.seed(T2).persistence, "committed")
        job.fail()
        with patch("sherlock_edge.storage.utc_now", return_value=stamp(PERIOD)):
            job.collection.recover()

        def query(target, start, end, limit=100):
            args = cli.parse(["--config", "demo", "events", "--source", target.key[0],
                              "--target", target.key[1], "--scope", target.key[2],
                              "--start", stamp(start), "--end", stamp(end), "--limit", str(limit)])
            args.db = job.path
            return cli.query(args, {}, "test-boot", now=job.clock)

        for target in (T1, T2):
            with self.subTest(target=target):
                result = query(target, 0, 2*PERIOD, 1)
                self.assertTrue(result["truncated"])
                self.assertEqual(result["recovery_time_basis"], "confirmed_at")
                event, = result["rows"]
                self.assertEqual(event["kind"], "storage_recovered")
                self.assertEqual(tuple(event["body"]["subject"]), target.key)
                self.assertIsNone(event["observation"])
                self.assertEqual(len(query(target, 0, PERIOD)["rows"]), 1)
        with sqlite3.connect(job.path) as legacy:
            legacy.execute("DROP TABLE recovery_events")
        self.assertEqual(len(query(T1, 0, 2*PERIOD)["rows"]), 1)
        job.writer.close()
        with Writer(job.path, boot="test-boot", now=job.clock):
            self.assertEqual(len(query(T1, 0, 2*PERIOD)["rows"]), 1)

    def test_restore_has_new_generation_and_old_marker_cannot_advance_it(self):
        job = self.job()
        self.assertEqual(job.seed().persistence, "committed")
        job.fail()
        with patch("sherlock_edge.storage.utc_now", return_value=stamp(PERIOD)):
            job.collection.recover()
        history = job.records()
        archive, candidate = job.root/"archive", job.root/"restored"
        manifest = backup(job.path, archive)
        generation = prepare(archive, candidate, manifest, approved=True)
        marker = json.loads(history[0][1])
        body = json.loads(history[0][2])
        entry = recovery_store.Marker(marker[0], T1.key, marker[4], None, body["confirmed_at"],
                                       body["confirmed_mono_ns"], body["run_id"], body["boot_id"])
        self.assertNotEqual(generation, entry.generation)
        with Writer(candidate, boot="test-boot", now=job.clock) as restored:
            self.assertEqual(restored.con.execute("SELECT count(*) FROM recovery_events").fetchone(), (1,))
            batch = recovery_store.RecoveryBatch(entry.generation, entry.run, (entry,))
            self.assertEqual(restored.save(batch, job.budget()).reason, "invalid_entry")
        self.assertEqual(job.records(), history)

    def test_clock_error_spares_marker_and_comparable_seven_days_allow_expiry(self):
        job = self.job()
        self.assertEqual(job.seed().persistence, "committed")
        job.fail()
        with patch("sherlock_edge.storage.utc_now", return_value=stamp(PERIOD)):
            job.collection.recover()

        def retain(tick, wall):
            job.clock.ns = tick
            return job.writer.retain(stamp(wall), job.budget(), clock_domain="test-domain")

        self.assertEqual(retain(PERIOD, PERIOD), 0)
        self.assertEqual(retain(2*PERIOD, 8*DAY), 0)
        self.assertEqual(len(job.records()), 1)
        self.assertEqual(retain(3*PERIOD, 8*DAY+PERIOD), 0)
        self.assertEqual(retain(2*PERIOD+7*DAY+1_000, 15*DAY+1_000), 1)
        self.assertEqual(job.records(), [])
        self.assertEqual(job.count(), 1)
