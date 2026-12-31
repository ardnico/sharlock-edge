"""Exercise the CLI against a temporary SQLite writer and independent status."""

from contextlib import redirect_stderr
from dataclasses import replace
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from time import monotonic_ns
import unittest

from sherlock_edge import cli
from sherlock_edge.cycle import Outcome, PERIOD
from sherlock_edge.storage import Writer, Entry, canonical
from .test_cycle import Clock
from .test_retention_recovery import stamp
from .test_storage import T1, budget, sample


def fixture_case(data):
    assert data["lock_wait_limit_ms"] == cli.LOCK_MS
    assert data["read_total_limit_ms"] == cli.READ_MS
    assert data["query_complete"] is False
    test = Reader("test_progress_cancellation_and_close")
    test.setUp()
    try:
        actual = test.deadline_probe(data["synthetic_clock_after_read_ms"] * cli.MS)
        test.test_locked_db_returns_busy_and_releases_connection()
        return actual
    finally:
        test.doCleanups()


class Reader(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)/"db"
        self.writer = Writer(self.path, boot="test", run="run-demo")
        self.addCleanup(self.writer.close)
        self.health = dict(coverage=[dict(subject=list(T1.key), missed=0, reason=None,
                                         persistence="committed")], updated_mono_ns=PERIOD,
                           restore_generation=self.writer.generation, run_id="run-demo")
        self.seed()

    def seed(self):
        for index in range(2):
            result = self.writer.save_current(sample(self.writer,index,utc=stamp(index*PERIOD)),budget())
            self.assertEqual(result.persistence,"committed")

    def args(self, action, *options):
        value=cli.parse(["--config","missing",action,
                          "--source",T1.key[0],"--target",T1.key[1],"--scope",T1.key[2],*options])
        value.db=self.path
        return value

    def latest(self, health, age, *, boot="test", domain=T1.scope.clock_domain):
        args=self.args("latest")
        args.clock_domain=domain
        args.freshness_ms=30000
        clock=Clock()
        clock.ns=PERIOD+age
        return cli.query(args,health,boot,now=clock,wall=lambda:stamp(clock.ns))

    def test_freshness_and_clock_domains(self):
        self.assertEqual(self.latest(self.health,PERIOD)["observed_state"],"normal")
        self.assertEqual(self.latest(self.health,PERIOD+1)["observed_state"],"stale")
        self.assertEqual(self.latest(self.health,1,boot="other")["observed_state"],"unknown")
        self.assertIsNone(self.latest(self.health,1,domain="other")["age_ms"])

    def test_uncommitted_coverage_never_promotes_last_success(self):
        bad = {**self.health,"coverage":[dict(self.health["coverage"][0],missed=1,
                                                  persistence="not_saved")]}
        data=self.latest(bad,1)
        self.assertEqual(data["observed_state"],"unknown")
        self.assertEqual(data["last_committed_success"]["persistence"],"committed")
        self.assertEqual(self.latest({},1)["observed_state"],"unknown")

    def test_history_bounds_and_null_time_gaps(self):
        item=Entry.outcome(self.writer.generation,self.writer.run,2,2*PERIOD,4*PERIOD,
                           Outcome(T1,"not_run_overrun","missed_cycle"),self.writer.boot)
        self.assertEqual(self.writer.save_current(item,budget()).persistence,"committed")
        result=cli.query(self.args("history","--start",stamp(0),"--end",stamp(2*PERIOD),
                                   "--limit","1"),{},"test")
        self.assertTrue(result["truncated"])
        self.assertEqual(len(result["rows"]),1)
        self.assertEqual(result["rows"][0]["planned"],PERIOD)
        result=cli.query(self.args("unplaced","--start-ns",str(3*PERIOD),"--end-ns",
                                   str(4*PERIOD),"--run",self.writer.run),{},"test")
        self.assertEqual(result["rows"][0]["body"]["scheduled_count"],3)
        self.assertIsNone(result["rows"][0]["observation"]["acquired_at"])
        events=cli.query(self.args("events","--start",stamp(0),"--end",stamp(2*PERIOD)),{},"test")
        self.assertEqual(events["rows"][0]["kind"],"gap")
        self.assertEqual(self.latest(self.health,1)["observed_state"],"unknown")

    def test_no_db_mutation_or_operation_dispatch(self):
        before=sha256(self.path.read_bytes()).digest()
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            cli.parse(["--config","missing","store_state"])
        data=cli.query(self.args("history","--start",stamp(0),"--end",stamp(2*PERIOD)),{},"test")
        self.assertEqual(data["status"],"ok")
        self.assertEqual(sha256(self.path.read_bytes()).digest(),before)

    def test_locked_db_returns_busy_and_releases_connection(self):
        seen=[]
        def connect(*args,**kwargs):
            self.assertTrue(args[0].endswith("?mode=ro"))
            self.assertTrue(kwargs["uri"])
            seen.append(sqlite3.connect(*args,**kwargs))
            return seen[-1]

        self.writer.con.execute("BEGIN EXCLUSIVE")
        try:
            start=monotonic_ns()
            data=cli.query(self.args("history","--start",stamp(0),"--end",stamp(2*PERIOD)),
                           {},"test",connect=connect)
            self.assertEqual(data,dict(status="unavailable",reason="busy"))
            self.assertLess(monotonic_ns()-start,500_000_000)
        finally:
            self.writer.con.rollback()
        with self.assertRaises(sqlite3.ProgrammingError):
            seen[0].execute("SELECT 1")

    def test_progress_cancellation_and_close(self):
        actual = self.deadline_probe(500_000_000)
        self.assertEqual(actual, dict(cancellation_requested=True,
            reader_connection_closed_after_cancellable_return=True,cli_write_count=0))

    def deadline_probe(self, deadline):
        before=sha256(self.path.read_bytes()).digest()
        clock=Clock()
        seen=[]
        observed=[]
        class Timed(sqlite3.Connection):
            def set_progress_handler(self, callback, steps):
                def progress():
                    expired=callback()
                    observed.append(expired)
                    return expired
                return super().set_progress_handler(progress, steps)

            def execute(self, sql, parameters=()):
                if sql.startswith("PRAGMA user_version"):
                    clock.ns=deadline
                    return super().execute("""WITH RECURSIVE r(x) AS
                        (VALUES(0) UNION ALL SELECT x+1 FROM r WHERE x<5000)
                        SELECT sum(x) FROM r""")
                return super().execute(sql,parameters)

        def connect(*args,**kwargs):
            seen.append(sqlite3.connect(*args,**kwargs,factory=Timed))
            return seen[-1]

        data=cli.query(self.args("history","--start",stamp(0),"--end",stamp(2*PERIOD)),
                       {},"test",now=clock,connect=connect)
        self.assertEqual(data["reason"],"timeout")
        self.assertIn(True,observed)
        with self.assertRaises(sqlite3.ProgrammingError):
            seen[0].execute("SELECT 1")
        return dict(cancellation_requested=True, reader_connection_closed_after_cancellable_return=True,
                    cli_write_count=int(sha256(self.path.read_bytes()).digest()!=before))

    def test_cli_byte_cap_with_large_rows(self):
        for i in range(2,21):
            item=sample(self.writer,i,utc=stamp(i*PERIOD))
            body=json.loads(item.body)
            body["padding"]="x"*60000
            result=self.writer.save_current(replace(item,body=canonical(body)),budget())
            self.assertEqual(result.persistence,"committed")
        data=cli.query(self.args("history","--start",stamp(0),"--end",stamp(22*PERIOD)),{},"test")
        self.assertTrue(data["truncated"])
        self.assertGreater(len(data["rows"]),0)
        self.assertLess(len(cli.wire(data)),cli.MAX_OUTPUT)


    def test_cpu_delta_from_durable_pair(self):
        for index in range(2):
            item = sample(self.writer,index,utc=stamp(index*PERIOD))
            body = json.loads(item.body)
            body["result"]["records"][0].update(payload_type="cpu",
                payload=dict(cpu_set=[0],counters=[10+10*index,0,0,20+10*index,0,0,0,0]))
            body["state"]="unknown"
            # Dedicated scope and identity for the CPU sample.
            body["result"].update(source_id="cpu-src",target_id="machine",scope_revision="one")
            result = self.writer.save_current(replace(item,subject=("cpu-src","machine","one"),
                                                       body=canonical(body)),budget())
            self.assertEqual(result.persistence,"committed")
        args=cli.parse(["--config","missing","latest","--source","cpu-src",
                        "--target","machine","--scope","one"])
        args.db=self.path
        args.clock_domain=T1.scope.clock_domain
        args.freshness_ms=90000
        clock=Clock()
        clock.ns=PERIOD
        value=cli.query(args,{},"test",now=clock,wall=lambda: stamp(clock.ns))
        self.assertEqual(value["cpu_delta"]["non_idle_bp"],5000)
        self.assertEqual(value["observed_state"],"unknown")
