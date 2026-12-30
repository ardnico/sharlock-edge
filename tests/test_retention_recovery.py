"""Independent wall/monotonic clocks and recovery outside the normal budget."""

from dataclasses import replace
from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from sherlock_edge import storage
from sherlock_edge.collection import Collection
from sherlock_edge.cycle import Batch, Outcome, PERIOD, SECOND, STORE
from sherlock_edge.runtime import read
from sherlock_edge.storage import Budget, Writer
from .test_cycle import Clock, Input
from .test_storage import T1, UTC, counts, error, sample

DAY = 86400 * SECOND


def stamp(ns):
    dt = datetime.fromisoformat(UTC) + timedelta(microseconds=ns // 1000)
    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z")


class RetentionRecovery(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.status = root / "runtime" / "status"
        self.status.parent.mkdir()
        self.clock = Clock()
        self.writer = Writer(root / "db", boot="boot", now=self.clock)
        self.addCleanup(self.writer.close)

    def job(self, wall_times):
        source = Input(self.clock, [(0, 0, "ok", True, stamp(t)) for t in wall_times])
        return Collection(self.writer, self.status, [T1], 0, source)

    def step(self, job, mono, wall):
        self.clock.ns = mono
        with patch("sherlock_edge.collection.utc_now", return_value=stamp(wall)):
            return job.scheduler.step()

    def seed(self):
        for seq in range(2):
            entry = sample(self.writer, seq, utc=stamp(seq * PERIOD))
            receipt = self.writer.save_current(entry, Budget(STORE, self.clock))
            self.assertEqual(receipt.persistence, "committed")

    def retain(self, mono, wall):
        self.clock.ns = mono
        return self.writer.retain(stamp(wall), Budget(mono + STORE, self.clock),
                                  clock_domain=T1.scope.clock_domain)

    def test_jump_and_following_cycles_keep_history(self):
        wall = [0, PERIOD, 2*PERIOD] + [8*DAY+i*PERIOD for i in range(3, 7)]
        job = self.job(wall)
        for seq, t in enumerate(wall):
            batch = self.step(job, seq*PERIOD, t)
            self.assertEqual(batch.storage, "committed")
            self.assertEqual(counts(self.writer.con)[0], seq+1)
            state = read(self.status, "boot", self.clock)
            self.assertTrue(state["writable"])
            if seq == 3:
                self.assertEqual(state["failure"], "retention_utc_jump")
                self.assertEqual(state["collector_state"], "degraded")
        self.assertIsNone(self.writer.retention.reason)

    def test_reverse_and_stalled_clocks_freeze_even_eligible_rows(self):
        self.seed()
        self.assertEqual(self.retain(9*DAY, 9*DAY), 0)
        self.assertEqual(self.retain(9*DAY+PERIOD, 8*DAY), 0)
        self.assertEqual(self.writer.retention.reason, "utc_reversed")
        self.assertEqual(self.retain(9*DAY+2*PERIOD, 8*DAY), 0)
        self.assertEqual(self.retain(9*DAY, 8*DAY+PERIOD), 0)
        self.assertEqual(self.writer.retention.reason, "monotonic_reversed")
        self.assertEqual(self.retain(9*DAY+PERIOD, 8*DAY+2*PERIOD), 1)

    def test_unknown_stamp_rebaseline_and_true_expiry(self):
        self.seed()
        self.retain(0, 0)
        for bad in (None, "bad", "0000-01-01T00:00:00.000000Z"):
            self.assertEqual(self.writer.retain(bad, Budget(STORE, self.clock),
                                                clock_domain=T1.scope.clock_domain), 0)
            self.assertEqual(self.writer.retention.reason, "clock_unknown")
        self.assertEqual(self.retain(8*DAY, 8*DAY), 0)
        self.assertEqual(self.retain(8*DAY+PERIOD, 8*DAY+PERIOD), 1)
        self.assertEqual(counts(self.writer.con)[0], 1)

    def test_boot_break_requires_witnessed_age(self):
        self.seed()
        self.retain(0, 0)
        self.writer.boot = None
        self.assertEqual(self.retain(8*DAY, 8*DAY), 0)
        self.assertEqual(self.writer.retention.reason, "boot_unknown")
        self.writer.boot = "boot"
        self.retain(9*DAY, 9*DAY)
        self.writer.boot = "second"
        self.assertEqual(self.retain(0, 9*DAY), 0)
        self.assertEqual(self.writer.retention.reason, "boot_changed")
        self.assertEqual(self.retain(PERIOD, 9*DAY+PERIOD), 0)
        self.assertEqual(self.retain(7*DAY, 16*DAY), 0)
        self.assertEqual(self.retain(7*DAY+PERIOD+1000, 16*DAY+PERIOD+1000), 1)

    def test_small_drift_never_shortens_seven_days(self):
        self.seed()
        self.retain(0, 0)
        self.assertEqual(self.retain(PERIOD, PERIOD+50_000_000), 0)
        self.assertIsNone(self.writer.retention.reason)
        self.assertEqual(self.retain(7*DAY, 7*DAY+50_000_000), 0)
        self.assertEqual(self.retain(7*DAY+1000, 7*DAY+50_001_000), 1)

    def test_exact_boundary_and_one_microsecond_past(self):
        self.seed()
        self.retain(0, 0)
        self.assertEqual(self.retain(7*DAY, 7*DAY), 0)
        self.assertEqual(self.retain(7*DAY+999, 7*DAY+999), 0)
        self.assertEqual(self.retain(7*DAY+1000, 7*DAY+1000), 1)
        self.assertEqual(counts(self.writer.con), [1, 0, 1])

    def test_capacity_during_clock_fault(self):
        job = self.job([0, PERIOD, 8*DAY, 8*DAY+PERIOD])
        self.step(job, 0, 0)
        self.step(job, PERIOD, PERIOD)
        with patch.object(self.writer, "_space", return_value=False):
            batch = self.step(job, 2*PERIOD, 8*DAY)
        self.assertEqual(batch.storage, "not_saved")
        state = read(self.status, "boot", self.clock)
        self.assertFalse(state["writable"])
        self.assertEqual(state["failure"], "capacity")
        self.assertEqual(counts(self.writer.con)[0], 2)
        self.step(job, 3*PERIOD, 8*DAY+PERIOD)
        self.assertEqual(counts(self.writer.con)[0], 3)

    def suspend(self):
        def io(stage, con):
            if stage == "before_commit":
                raise error(sqlite3.SQLITE_IOERR)
        self.writer.hook = io
        self.assertEqual(self.writer.save_current(sample(self.writer),
                         Budget(STORE, self.clock)).reason, "io_error")
        self.writer.hook = lambda *_: None

    def test_store_never_opens_or_scans(self):
        self.suspend()
        job = self.job([])
        batch = Batch(0, [Outcome(T1, "not_run_budget", "budget")], range(0), STORE)
        with patch.object(self.writer, "_open") as scan:
            self.assertEqual(job.store(batch, STORE), "not_saved")
            scan.assert_not_called()

    def test_slow_integrity_scan_once_then_normal(self):
        self.suspend()
        job = self.job([PERIOD])
        verify = storage.check_points

        def slow(con):
            self.assertEqual(read(self.status, "boot", self.clock)["failure"], "storage_recovery")
            self.clock.ns += 3*SECOND
            verify(con)

        with patch.object(storage, "check_points", side_effect=slow) as scan:
            batch = job.scheduler.step()
            self.assertEqual(batch.storage, "committed")
            self.assertEqual(batch.deadline_ns, 30*SECOND)
            self.assertEqual(batch.outcomes[0].reason, "storage_recovery")
            self.assertEqual(job.scheduler.source.calls, [])
            self.assertIsNone(job.scheduler.step())
            self.assertEqual(self.step(job, PERIOD, PERIOD).storage, "committed")
            self.assertEqual(len(job.scheduler.source.calls), 1)
            self.assertEqual(scan.call_count, 1)
        event, = self.writer.con.execute("SELECT body FROM events ORDER BY rowid").fetchone()
        self.assertEqual(json.loads(event)["cause"], "storage_recovery")

    def test_recovery_timeout_latches_instead_of_repeating(self):
        self.suspend()
        job = self.job([])
        def stall(con):
            self.clock.ns += 65*SECOND
        with patch.object(storage, "check_points", side_effect=stall) as scan:
            batch = job.scheduler.step()
            self.assertEqual(list(batch.missed_starts), [0, PERIOD, 2*PERIOD])
            self.assertEqual(batch.storage, "not_saved")
            self.assertEqual(read(self.status, "boot", self.clock)["coverage"][0]["missed"], 3)
            for seq in range(3, 6):
                self.clock.ns = seq*PERIOD
                self.assertEqual(job.scheduler.step().storage, "not_saved")
                self.assertEqual(read(self.status, "boot", self.clock)["failure"], "recovery_timeout")
            self.assertEqual(scan.call_count, 1)
            self.assertIsNone(self.writer.con)
            self.assertEqual(job.scheduler.source.calls, [])

    def test_recovery_gap_failure_does_not_trigger_another_scan(self):
        self.suspend()
        job = self.job([])
        def fail(stage, con):
            if stage == "after_commit":
                raise error(sqlite3.SQLITE_IOERR)
        self.writer.hook = fail
        with patch.object(self.writer, "_open", wraps=self.writer._open) as scan:
            for seq in range(3):
                self.clock.ns = seq*PERIOD
                self.assertEqual(job.scheduler.step().storage, "commit_unknown")
            self.assertEqual(scan.call_count, 1)
            self.assertIsNotNone(self.writer.pending)

    def test_second_failure_before_normal_commit_latches(self):
        self.suspend()
        job = self.job([PERIOD])
        with patch.object(self.writer, "_open", wraps=self.writer._open) as scan:
            self.assertEqual(job.scheduler.step().storage, "committed")
            def error_on_write(stage, con):
                if stage == "before_commit":
                    raise error(sqlite3.SQLITE_IOERR)
            self.writer.hook = error_on_write
            self.assertEqual(self.step(job, PERIOD, PERIOD).storage, "not_saved")
            self.clock.ns = 2*PERIOD
            self.assertEqual(job.scheduler.step().storage, "not_saved")
            self.assertEqual(scan.call_count, 1)
            self.assertEqual(job.recovery_stop, "recovery_repeated")

    def test_new_clock_domain_on_same_boot_never_compares_old_ticks(self):
        self.seed()
        path = self.writer.path
        self.writer.close()
        target = replace(T1, scope=replace(T1.scope, clock_domain="new-clock"))
        anchor = 8*DAY
        self.clock.ns = anchor
        with Writer(path, boot="boot", now=self.clock) as writer:
            times = [anchor, anchor+PERIOD, anchor+2*PERIOD]
            source = Input(self.clock, [(0, 0, "ok", True, stamp(t)) for t in times])
            job = Collection(writer, self.status, [target], anchor, source)
            for wall in times:
                self.assertEqual(self.step(job, wall, wall).storage, "committed")
            self.assertEqual(counts(writer.con)[0], 5)
            self.assertEqual(writer.retain(stamp(17*DAY), Budget(18*DAY, self.clock)), 0)
            self.assertEqual(writer.retention.reason, "clock_unknown")

    def test_transient_utc_reversal_at_timeout_does_not_age_new_row(self):
        self.retain(0, 0)
        self.retain(8*DAY, 8*DAY)
        start = 8*DAY+PERIOD
        source = Input(self.clock, [(0, 0, "timeout", True, stamp(start)),
                                    (0, 0, "ok", True, stamp(start+PERIOD))])
        job = Collection(self.writer, self.status, [T1], start, source)
        with patch("sherlock_edge.storage.utc_now", return_value=stamp(PERIOD)):
            self.step(job, start, start)
        self.step(job, start+PERIOD, start+PERIOD)
        self.assertEqual(counts(self.writer.con), [2, 2, 1])
        # The next hourly mark sees this row. Only that mark plus >7d
        # makes the failed attempt eligible, regardless of the skewed UTC.
        mark = 8*DAY+3600*SECOND
        self.assertEqual(self.retain(mark, mark), 0)
        self.assertEqual(self.retain(mark+7*DAY, mark+7*DAY), 0)
        self.assertEqual(self.retain(mark+7*DAY+1000, mark+7*DAY+1000), 1)
        self.assertEqual(counts(self.writer.con), [1, 1, 1])

    def test_empty_status_update_never_sweeps_or_degrades(self):
        job = self.job([])
        batch = Batch(0, [], range(0), STORE)
        with patch.object(self.writer, "retain") as sweep:
            self.assertEqual(job.store(batch, STORE), "committed")
            sweep.assert_not_called()
        self.assertEqual(read(self.status, "boot", self.clock)["collector_state"], "running")
