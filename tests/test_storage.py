"""Storage tests use temporary files and synthetic input only."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic_ns
import unittest

from sherlock_edge.collection import Collection
from sherlock_edge.cycle import Batch, Outcome, PERIOD
from sherlock_edge.restore import backup, prepare
from sherlock_edge.runtime import read
from sherlock_edge.storage import Budget, Entry, StorageError, Writer, capacity
from .test_cycle import Clock, Input, systemd

T1, T2 = systemd(["example-alpha.service","example-beta.service"])
UTC = "2027-01-01T00:00:00.000000Z"
FUTURE = "2027-01-01T00:02:00.000000Z"


def budget():
    return Budget(monotonic_ns()+1_900_000_000)


def sample(writer, seq=0, target=T1, utc=UTC, planned=None, failed=False):
    ns = seq*PERIOD if planned is None else planned
    acquisition = "timeout" if failed else "ok"
    payload = dict(load_state="loaded",active_state="active",sub_state="running")
    result = dict(schema_version=1, kind="adapter_result", request_id=f"request-{seq}",
                  scope_revision=target.scope.revision, source_id=target.scope.source_id,
                  target_id=target.name, journal_checkpoint=None, quality="unknown" if failed else "usable",
                  acquired_at=utc, read_started_mono_ns=ns, read_finished_mono_ns=ns,
                  clock_domain=target.scope.clock_domain, acquisition=acquisition,
                  reason_code="timeout" if failed else None, records=[] if failed else [
                      dict(payload_type="systemd", observed_at=utc, payload=payload,time_quality="verified")])
    out = Outcome(target,acquisition,result["reason_code"],time_quality=None if failed else "verified",
                  result=result)
    return Entry.outcome(writer.generation,writer.run,seq,ns,ns,out,writer.boot)


def error(code):
    exc=sqlite3.OperationalError("synthetic SQLite fault")
    exc.sqlite_errorcode=code
    return exc


def counts(con):
    return [con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            for t in ("observations","events","checkpoints")]


def fixture_case(name,data):
    with TemporaryDirectory() as tmp:
        path=Path(tmp)/"obs.sqlite3"
        if name=="DB-08":
            values=data["limits_mib"]
            unit=1024**2
            assert list(values.values())==[1024,3072,32]
            return dict(write_admitted=[capacity(v["next_db_mib"]*unit,v["state_after_mib"]*unit,
                 v["available_before_mib"]*unit,v["required_headroom_mib"]*unit) for v in data["variants"]],
                 unplanned_deletions=int(path.exists()))
        if name=="DB-06":
            return abrupt(path,data)
        if name=="DB-10":
            rows=[]
            for n,variant in enumerate(data["variants"]):
                variant_path=path.with_name(f"variant-{n}.sqlite3")
                if variant["schema_version"] is not None:
                    with Writer(variant_path,boot="boot-demo"):
                        pass
                    if variant["integrity_check"]=="not_ok":
                        variant_path.write_bytes(b"invalid SQLite")
                    else:
                        with closing(sqlite3.connect(variant_path)) as con:
                            con.execute(f"PRAGMA user_version={variant['schema_version']}")
                else:
                    variant_path.write_bytes(b"")
                runtime = path.with_name("runtime")
                runtime.mkdir(exist_ok=True)
                status_path = runtime/"status.json"
                try:
                    job = Collection.open(variant_path,status_path,boot="boot-demo",
                                          targets=[],anchor=0,source=None)
                    job.writer.close()
                    rows.append(dict(writer_restarted=True))
                except (StorageError,sqlite3.Error):
                    state = read(status_path,"boot-demo")
                    rows.append(dict(writer_restarted=False,
                                     readability="unavailable" if state["readable"] is False else "unknown",
                                     collector_state=state["collector_state"]))
            return dict(all_variants=rows)
        with Writer(path,boot="boot-demo") as writer:
            return replay(writer,path,name,data)


def replay(writer,path,name,data):
    if name=="DB-02":
        beta = sample(writer,0,T2,data["last_confirmed_beta"],data["known_beta_mono_ns"][0])
        assert writer.save_current(beta,budget()).persistence=="committed"
        alpha=sample(writer,1)
        outcome=writer.save_current(alpha,budget()).persistence
        def full(stage,_):
            if stage=="before_commit":
                raise error(sqlite3.SQLITE_FULL)
        writer.hook=full
        failed=sample(writer,1,T2,planned=beta.seq*PERIOD+5*PERIOD)
        assert writer.save_current(failed,budget()).reason=="full"
        failed_absent=writer._lookup(failed.id) is None
        writer.close()
        missing=read(path.with_suffix(".json"),"boot-demo")["collector_state"]
        with Writer(path,boot="boot-demo") as restarted:
            next_sample=sample(restarted,0,T2,data["first_confirmed_beta_after_recovery"],
                               data["known_beta_mono_ns"][1])
            assert restarted.save_current(next_sample,budget()).persistence=="committed"
            event=json.loads(restarted.con.execute("SELECT body FROM events WHERE observation=? AND kind='gap'",
                                                  (next_sample.id,)).fetchone()[0])
        return dict(alpha_committed=outcome=="committed",beta_failed_value_saved=not failed_absent,
                    beta_gap_bounds=event["bounds"],beta_gap_cause=event["cause"],runtime_state=missing)
    if name=="DB-03":
        with closing(sqlite3.connect(path,isolation_level=None)) as other:
            other.execute("BEGIN IMMEDIATE")
            calls=[]
            base=writer._limit
            def observe(b):
                base(b)
                calls.append(writer.con.execute("PRAGMA busy_timeout").fetchone()[0])
            writer._limit=observe
            b=Budget(monotonic_ns()+data["cycle_remaining_ms"]*1_000_000)
            receipt=writer.save_current(sample(writer),b)
            assert receipt.reason=="busy" and max(calls)<=data["per_wait_upper_ms"]
            return dict(same_cycle_retries=len(calls)-1,max_total_lock_wait_ms=sum(calls),
                        persistence=receipt.persistence,checkpoint_advanced=bool(counts(writer.con)[2]))
    if name in ("DB-04","DB-05"):
        entry=sample(writer)
        def lose(stage, _):
            cut="after_commit" if name=="DB-04" else "before_commit"
            if stage==cut:
                raise error(sqlite3.SQLITE_IOERR)
        if name=="DB-05":
            # Simulate an unacknowledged COMMIT that was rolled back before return.
            absent=simulate_missing(writer,entry)
            conflict=sample(writer,1)
            assert writer.save_current(conflict,budget()).persistence=="committed"
            different=sample(writer,1,utc=FUTURE)
            writer.pending=different
            blocked=writer.recover(budget())
            stored=writer.con.execute("SELECT latest FROM checkpoints").fetchone()[0]
            return dict(absent_action=absent,conflict_action="stop_and_preserve" if
                        blocked.reason=="conflict" and writer.conflict else None,
                        conflict_checkpoint_advanced=stored!=conflict.id)
        writer.hook=lose
        receipt=writer.save_current(entry,budget())
        other=writer.save(sample(writer,1),budget())
        assert other.reason=="reconciliation_required"
        writer.hook=lambda *_: None
        confirmed=writer.recover(budget())
        return dict(initial_persistence=receipt.persistence,final_persistence=confirmed.persistence,
                    repeat_insertions=counts(writer.con)[0]-1,
                    other_writes_before_recheck=int(writer._lookup(sample(writer,1).id) is not None))
    if name=="DB-12":
        observations=[]
        # Supply a matching synthetic monotonic timeline. The UTC boundary
        # and all expected fixture values stay unchanged.
        start = datetime.fromisoformat(data["cutoff_utc"]) - timedelta(days=1)
        for idx,row in enumerate(data["rows"]):
            target=T2 if row["pinned"] else T1
            delta = datetime.fromisoformat(row["acquired_at"]) - start
            planned = delta // timedelta(microseconds=1) * 1000
            entry=sample(writer,idx,target,row["acquired_at"],planned=planned)
            assert writer.save_current(entry,budget()).persistence=="committed"
            observations.append((row["id"],entry))
        ceiling=datetime.fromisoformat(data["cutoff_utc"]).timestamp()+7*86400
        now=datetime.fromtimestamp(ceiling,timezone.utc).isoformat(timespec="microseconds").replace("+00:00","Z")
        # The fixture checks retention selection independent of VM load.
        clock = Clock()
        original_clock = writer.now
        try:
            writer.now = clock
            baseline = start.isoformat(timespec="microseconds").replace("+00:00", "Z")
            assert writer.retain(baseline, Budget(1_900_000_000,clock), clock_domain=T1.scope.clock_domain) == 0
            clock.ns = 8 * 86400 * 10**9
            assert writer.retain(now, Budget(clock()+1_900_000_000,clock), clock_domain=T1.scope.clock_domain)<=data["max_candidates_per_cycle"]
        finally:
            writer.now = original_clock
        present=[name for name,entry in observations if writer._lookup(entry.id)]
        removed=[name for name,entry in observations if not writer._lookup(entry.id)]
        cp=writer.con.execute("SELECT latest FROM checkpoints ORDER BY target").fetchall()
        receipt=writer.save(observations[0][1],budget())
        return dict(deletion_candidates=removed,retained=present,unplanned_compaction=False,
                    replay_after_retention=receipt.reason,
                    checkpoint_advanced_after_replay=cp!=writer.con.execute(
                        "SELECT latest FROM checkpoints ORDER BY target").fetchall())
    raise AssertionError(name)


def simulate_missing(writer, entry):
    def lose(stage,con):
        if stage=="before_commit":
            con.set_authorizer(lambda op, arg, *_: sqlite3.SQLITE_DENY
                               if op==sqlite3.SQLITE_TRANSACTION and arg=="COMMIT" else sqlite3.SQLITE_OK)
    writer.hook=lose
    receipt=writer.save_current(entry,budget())
    assert receipt.persistence=="commit_unknown"
    writer.hook=lambda *_:None
    assert writer.recover(budget()).persistence=="committed"
    assert counts(writer.con)[0]==1
    return "retry_same_verified_input_once"


def abrupt(path,data):
    assert data["rollback_journal_requires_writer_on_first_case"]
    result={}
    for idx, v in enumerate(data["variants"]):
        path=path.with_name(f"abrupt-{idx}.sqlite3")
        with Writer(path,boot="boot-demo"):
            pass
        flag="after_commit" if v["durable_commit_marker"] else "before_commit"
        code="""import os,sys
from pathlib import Path
from tests.test_storage import Writer,sample,budget
def hook(stage,c):
    if stage==sys.argv[2]:
        os._exit(27)
with Writer(Path(sys.argv[1]),boot='boot-demo',hook=hook) as w:
    w.save_current(sample(w),budget())
"""
        cmd=[sys.executable,"-B","-c",code,str(path),flag]
        assert subprocess.run(cmd,timeout=10).returncode==27
        if idx==0:
            journal=path.with_name(path.name+"-journal")
            assert journal.is_file()
            with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as reader:
                rows=counts(reader)
            reader_recovered = not journal.is_file()
            with Writer(path,boot="boot-demo") as w:
                assert counts(w.con)==[0,0,0]
            result["first"]=dict(partially_visible_rows=sum(rows),read_only_cli_recovers=reader_recovered)
        else:
            with Writer(path,boot="boot-demo") as w:
                assert counts(w.con)==[1,1,1]
                prior=w.con.execute("SELECT latest FROM checkpoints").fetchone()[0]
                row=w.con.execute("SELECT body FROM observations").fetchone()[0]
                generation,run,seq,*subject=json.loads(prior)
                again=w.save(Entry(generation,run,seq,tuple(subject),row),budget())
                result["second"]=dict(persistence=again.persistence,advance_checkpoint_once=(
                    again.duplicate and counts(w.con)==[1,1,1]))
    return result


class Storage(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base=Path(self.tmp.name)
        self.db=self.base/"db"
        self.db.mkdir()
        self.runtime=self.base/"runtime"
        self.runtime.mkdir()
        self.path=self.db/"obs.sqlite3"

    def test_atomic_observation_event_checkpoint_and_ownership(self):
        with Writer(self.path,boot="boot") as w, closing(sqlite3.connect(
            self.path.as_uri()+"?mode=ro",uri=True)) as reader:
            self.assertEqual(w.con.execute("PRAGMA journal_mode").fetchone(),("delete",))
            def invisible(stage,_):
                if stage=="before_commit":
                    self.assertEqual(counts(reader),[0,0,0])
            w.hook=invisible
            with self.assertRaises(BlockingIOError):
                Writer(self.path,boot="boot")
            item=sample(w)
            self.assertEqual(w.save(item,budget()).reason,"expired_replay")
            self.assertEqual(w.save_current(item,budget()).persistence,"committed")
            self.assertEqual(counts(reader),[1,1,1])

    def test_unstored_read_quality_does_not_taint_durable_point(self):
        with Writer(self.path,boot="boot") as writer:
            bad = sample(writer,0,failed=True)
            self.assertEqual(writer.save_current(bad,budget()).persistence,"committed")
            item=sample(writer,1,utc=FUTURE)
            data=json.loads(item.body)
            data["acquisition_time_quality"]="discontinuous"
            item=Entry(item.generation,item.run,item.seq,item.subject,json.dumps(data))
            self.assertEqual(writer.save_current(item,budget()).persistence,"committed")
            quality=writer.con.execute("SELECT time_quality FROM observations WHERE id=?",
                                       (item.id,)).fetchone()[0]
            self.assertEqual(quality,"verified")
            event=json.loads(writer.con.execute("SELECT body FROM events WHERE observation=?",
                                                (item.id,)).fetchone()[0])
            self.assertEqual(event["bounds"],[None,FUTURE])
            alias=self.path.with_name("alias.sqlite3")
            alias.symlink_to(self.path)
            with self.assertRaises(BlockingIOError):
                Writer(alias,boot="boot")

    def test_sqlite_full_and_ioerr_roll_back_points(self):
        with Writer(self.path,boot="boot") as w:
            w.con.execute("PRAGMA max_page_count="+str(w.con.execute("PRAGMA page_count").fetchone()[0]))
            good=sample(w)
            def full(stage, con):
                if stage=="after_observation":
                    con.execute("UPDATE observations SET body=zeroblob(1000000)")
            w.hook=full
            self.assertEqual(w.save_current(good,budget()).reason,"full")
            self.assertEqual(counts(w.con),[0,0,0])
            def io(stage, _):
                if stage=="after_observation":
                    raise error(sqlite3.SQLITE_IOERR)
            w.hook=io
            self.assertEqual(w.save_current(good,budget()).reason,"io_error")
            self.assertTrue(w.suspended)
            self.assertIsNone(w.recover(budget()))
            self.assertEqual(counts(w.con),[0,0,0])

    def test_restore_new_generation_preserves_original_and_discontinuity(self):
        with Writer(self.path,boot="boot") as w:
            self.assertEqual(w.save_current(sample(w),budget()).persistence,"committed")
        archive=self.base/"archive.sqlite3"
        manifest=backup(self.path,archive)
        different={**manifest,"checkpoints":[]}
        restored=self.db/"different.sqlite3"
        with self.assertRaisesRegex(StorageError,"subject_checkpoint_mismatch"):
            prepare(archive,restored,different,approved=True)
        self.assertFalse(restored.exists())
        path=self.db/"restored.sqlite3"
        with self.assertRaisesRegex(StorageError,"restore_not_approved"):
            prepare(archive,path,manifest,approved=False)
        generation=prepare(archive,path,manifest,approved=True)
        self.assertNotEqual(generation,manifest["generation"])
        with Writer(path,boot="boot") as w:
            result=sample(w,0,utc=FUTURE,planned=4*PERIOD)
            self.assertEqual(w.save_current(result,budget()).persistence,"committed")
            self.assertIn(("discontinuity",),w.con.execute("SELECT kind FROM events").fetchall())
        with Writer(self.path,boot="boot") as w:
            self.assertEqual(counts(w.con),[1,1,1])

    def test_missed_range_runtime_independence_and_common_budget(self):
        clock=Clock()
        path=self.runtime/"status.json"
        with Writer(self.path,boot="boot",now=clock) as w:
            collection=Collection(w,path,[T1,T2],0,Input(clock,[]))
            clock.ns=3*PERIOD+15_000_000_000
            missing=collection.scheduler.step()
            self.assertEqual(list(missing.missed_starts),[i*PERIOD for i in range(4)])
            self.assertEqual(counts(w.con),[2,2,2])
            for raw, in w.con.execute("SELECT body FROM events"):
                self.assertEqual(json.loads(raw)["scheduled_count"],4)
            row=read(path,"boot",clock)
            self.assertEqual([x["missed"] for x in row["coverage"]],[4,4])
            self.assertEqual(read(path,"wrong",clock)["collector_state"],"unknown")
            clock.ns=missing.missed_starts[-1]+2*PERIOD+16_000_000_000
            self.assertEqual(read(path,"boot",clock)["collector_state"],"unknown")
            w.suspended=True
            w._disconnect()
            self.path.unlink()
            batch=Batch(4*PERIOD,[Outcome(T1,"not_run_overrun","missed_cycle")],
                        range(4*PERIOD,5*PERIOD,PERIOD),5*PERIOD)
            start=clock()
            self.assertEqual(collection.store(batch,start+2_000_000_000),"not_saved")
            self.assertEqual(read(path,"boot",clock)["readable"],False)
            self.assertEqual(read(path,"boot",clock)["collector_state"],"degraded")
            self.assertLessEqual(clock()-start,2_000_000_000)

    def test_reconcile_before_starting_another_observation(self):
        clock=Clock()
        inp=Input(clock,[])
        with Writer(self.path,boot="boot",now=clock) as writer:
            item=sample(writer)
            def lose(stage, _):
                if stage=="after_commit":
                    raise error(sqlite3.SQLITE_IOERR)
            writer.hook=lose
            self.assertEqual(writer.save_current(item,Budget(1_900_000_000,clock)).persistence,
                             "commit_unknown")
            writer.hook=lambda *_:None
            job=Collection(writer,self.runtime/"status.json",[T1],0,inp)
            clock.ns=PERIOD
            job.scheduler.next_ns=PERIOD
            batch=job.scheduler.step()
            self.assertEqual(inp.calls,[])
            self.assertEqual(batch.outcomes[0].reason,"storage_recovery")
            self.assertEqual(batch.persistence[0].persistence,"committed")
            self.assertIsNone(writer.pending)
            self.assertEqual(writer.con.execute("SELECT success FROM checkpoints").fetchone(),(item.id,))

    def test_cross_target_checkpoint_disables_start_and_restore(self):
        with Writer(self.path,boot="boot") as writer:
            alpha,beta=sample(writer,0,T1),sample(writer,0,T2)
            self.assertEqual(writer.save_current(alpha,budget()).persistence,"committed")
            self.assertEqual(writer.save_current(beta,budget()).persistence,"committed")
            writer.con.execute("UPDATE checkpoints SET success=? WHERE target=?",(alpha.id,T2.name))
        with self.assertRaisesRegex(StorageError,"checkpoint_subject"):
            Writer(self.path,boot="boot")
        with self.assertRaisesRegex(StorageError,"checkpoint_subject"):
            backup(self.path,self.base/"invalid.sqlite3")

    def test_second_collector_cannot_overwrite_status(self):
        clock=Clock()
        path=self.runtime/"status.json"
        first=Collection.open(self.path,path,boot="boot",targets=[],anchor=0,source=None,
                              now=clock,create=True)
        with first.writer:
            first.scheduler.step()
            original=path.read_bytes()
            with self.assertRaises(BlockingIOError):
                Collection.open(self.path,path,boot="boot",targets=[],anchor=0,source=None,
                                now=clock)
            self.assertEqual(path.read_bytes(),original)

    def test_no_transition_from_effectively_unknown_sample(self):
        with Writer(self.path,boot="boot") as writer:
            for seq, utc in enumerate(("2027-01-01T00:04:00.000000Z",UTC,FUTURE)):
                item=sample(writer,seq,utc=utc)
                if seq==2:
                    data=json.loads(item.body)
                    data["state"]="abnormal"
                    item=Entry(item.generation,item.run,item.seq,item.subject,json.dumps(data))
                self.assertEqual(writer.save_current(item,budget()).persistence,"committed")
            events=writer.con.execute("SELECT kind FROM events").fetchall()
            self.assertIn(("discontinuity",),events)
            self.assertNotIn(("transition",),events)
            rows=writer.con.execute("SELECT observed_state FROM observations ORDER BY planned").fetchall()
            self.assertEqual(rows,[("normal",),("unknown",),("abnormal",)])

    def test_output_reserve_prevents_commit_after_deadline(self):
        clock=Clock()
        with Writer(self.path,boot="boot",now=clock) as w:
            def delay(stage,_):
                if stage=="before_commit":
                    clock.ns+=1_901_000_000
            w.hook=delay
            collection=Collection(w,self.runtime/"status.json",[T1],0,Input(clock,[]))
            batch=Batch(0,[Outcome(T1,"not_run_budget","budget")],range(0),2_000_000_000)
            self.assertEqual(collection.store(batch,2_000_000_000),"not_saved")
            self.assertEqual(counts(w.con),[0,0,0])
            self.assertEqual(read(collection.path,"boot",clock)["coverage"][0]["reason"],"deadline")
