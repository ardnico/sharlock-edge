from datetime import datetime
from pathlib import Path
import os
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from sherlock_edge.adapters import Adapter
from sherlock_edge.collection import Collection
from sherlock_edge.contract import Rejected, Scope, encode
from sherlock_edge.cycle import AdapterInput, Outcome, PERIOD, Scheduler, Target
from sherlock_edge.coverage import Coverage
from sherlock_edge.journal import JournalInput
from sherlock_edge.journal_helper import Invalid, Journal, collect, wire
from sherlock_edge.restore import backup, prepare
from sherlock_edge.storage import Budget, Entry, RECOVERY, Receipt, StorageError, Writer, utc_now

BOOT = "a" * 32
UNIT = "example-alpha.service"
STAMP = "2027-01-01T00:00:02.000000Z"
NOW = 1_798_761_600_000_000
TARGET = Target(Scope("read_journal", "source", ("journal",), "scope", "clock"), "journal")


def row(cursor, *, unit=UNIT, boot=BOOT, stamp=STAMP):
    return dict(payload_type="journal", observed_at=stamp, time_quality="verified",
                payload=dict(cursor=cursor, boot_id=boot, unit=unit, priority=4, message_id=None))


class SyntheticJournal(Journal):
    """Library return values with independent cursor printout and comparison."""

    def __init__(self, *, test_rc=1, new=(), anchor=None, tail=None):
        self.test_rc = test_rc
        self.incoming = list(new)
        self.anchor = anchor or (NOW-1, row("printed-anchor"))
        self.last = tail
        self.current = None
        self.calls = []

    def call(self, operation, *args):
        self.calls.append(operation)
        if operation == "seek_cursor":
            self.current = self.anchor
            return 0
        if operation == "next":
            return int(self.current is not None)
        if operation == "test_cursor":
            from sherlock_edge.journal_helper import checked
            return checked(self.test_rc)
        raise AssertionError(operation)

    def after(self, micros):
        self.calls.append(("seek_realtime_usec", micros))

    def tail(self):
        self.current = self.last
        return bool(self.current)

    def next(self):
        self.current = self.incoming.pop(0) if self.incoming else None
        return bool(self.current)

    def row(self, boot, units):
        if self.current == "invalid":
            raise Invalid()
        return self.current


def params(*, prior="exact-anchor", reset=False, limit=65536, maximum=32):
    return dict(boot=BOOT, units=[UNIT], cursor=prior, reset=reset, limit=limit,
                maximum=maximum, now_usec=NOW)


def budget():
    return Budget(time.monotonic_ns() + RECOVERY, time.monotonic_ns)


class Harness:
    def __init__(self, directory, **options):
        self.path = directory / "test.sqlite3"
        self.writer = Writer(self.path, boot=BOOT, journal_subject=TARGET.key, **options)
        self.seq = 0

    def entry(self, reply=None, *, checkpoint=None, blocked=False, stream="stream", reason=None):
        saved = self.writer.journal
        prior = checkpoint if checkpoint is not None else saved["id"] if saved else None
        proposal = None
        if reply and reply["cursor"]:
            proposal = dict(stream_id=stream, prior_checkpoint_id=prior,
                            candidate_cursor=reply["cursor"], continuity=reply["continuity"])
        records = reply["rows"] if reply else []
        status = "output_limit" if blocked or (reply and reply["state"] == "limited") else "ok"
        quality = ("baseline_required" if reply and reply["state"] == "baseline"
                   else "partial" if status == "output_limit" and records
                   else "unknown" if blocked else "usable")
        result = dict(records=records, journal_checkpoint=proposal, acquired_at=utc_now(),
                      read_started_mono_ns=self.seq*PERIOD+1, read_finished_mono_ns=self.seq*PERIOD+2,
                      reason_code=reason or (status if status != "ok" else None),
                      acquisition=status, quality=quality, clock_domain="clock")
        if reason == "anchor_lost":
            result.update(acquisition="read_error", quality="unknown")
        outcome = Outcome(TARGET, result["acquisition"], result["reason_code"],
                          attempt_ns=result["read_started_mono_ns"], result=result,
                          journal_sample=(stream, blocked))
        if quality in ("usable", "partial") and proposal:
            outcome.time_quality = "verified"
        entry = Entry.outcome(self.writer.generation, self.writer.run, self.seq,
                              self.seq*PERIOD, self.seq*PERIOD, outcome, self.writer.boot)
        self.seq += 1
        return entry

    def save(self, *args, **kwargs):
        return self.writer.save_current(self.entry(*args, **kwargs), budget())

    def baseline(self, cursor="exact-anchor"):
        return self.save(dict(cursor=cursor, continuity="gap", state="baseline", rows=[]))

    def count(self, table, selector=""):
        return self.writer.con.execute(f"SELECT count(*) FROM {table} {selector}").fetchone()[0]


class ClockedInput:
    def __init__(self, timings):
        self.now = 0
        self.timings = timings
        self.trials = []

    def ready(self):
        return True

    def read(self, target, deadline, reap_budget):
        start = self.now
        self.now += self.timings[target.name]
        self.trials.append(target.name)
        journal = target.scope.operation == "read_journal"
        rows = [] if journal else [{"time_quality": "verified", "observed_at": STAMP}]
        checkpoint = {"continuity": "continuous"} if journal else None
        return dict(acquisition="ok", quality="usable", records=rows, journal_checkpoint=checkpoint,
                    reason_code=None, read_started_mono_ns=start, read_finished_mono_ns=self.now,
                    acquired_at=STAMP, clock_domain="clock"), 0


def schedule_fixture(data):
    local = Target(Scope("read_cpu", "source", ("cpu",), "scope", "clock"), "cpu")
    sysd = [item["target"] for item in data["external_cycle"] if item["target"].endswith(".service")]
    service = Scope("read_systemd", "source", tuple(sysd), "scope", "clock")
    journal_name = data["external_cycle"][1]["target"]
    journal = Target(Scope("read_journal", "source", (journal_name,), "scope", "clock"), journal_name)
    source = ClockedInput({"cpu": data["cpu_mem_ms"]*10**6,
                           **{v["target"]: v.get("ms", 0)*10**6 for v in data["external_cycle"]}})
    scheduler = Scheduler([local, Target(service, sysd[0]), journal, Target(service, sysd[1])],
                          0, source, clock=lambda: source.now)
    first = scheduler.step()
    third = first.outcomes[-1]
    source.now = PERIOD
    source.trials.clear()
    scheduler.step()
    next_external = next(n for n in source.trials if n != "cpu")
    return dict(third_acquisition=third.acquisition, next_cycle_first=next_external,
                external_budget_expands=first.external_ns > data["external_budget_ms"]*10**6)


def fixture_case(case, data):
    if case == "SC-08":
        return schedule_fixture(data)
    if case == "ACL-05":
        with patch("subprocess.Popen") as helper:
            try:
                if data["scoped_read_access"]:
                    raise AssertionError("fixture requires no scoped input")
                JournalInput(Path("/") if data["scope"] == "unbounded" else Path(""),
                             tuple(data["approved_scope"]))
            except Rejected as exc:
                return dict(acquisition=exc.code, helper_starts=helper.call_count, escalation_attempts=0)
        raise AssertionError("unsafe scope accepted")
    if case == "JR-01":
        anchor = NOW-1, row(data["resolved_printed_cursor"])
        incoming = [(NOW, row(item["cursor"], stamp=item["observed_at"])) for item in data["rows"]]
        fake = SyntheticJournal(test_rc=data["test_cursor_rc"], anchor=anchor, new=incoming)
        result = collect(fake, params(prior=data["anchor_cursor"]))
        return dict(anchor_matches=result["continuity"] == "continuous",
                    anchor_inserted=anchor[1] in result["rows"], new_rows=len(result["rows"]),
                    advance_to=result["cursor"])
    if case == "JR-03":
        fake = SyntheticJournal(test_rc=data["test_cursor_rc"])
        with tempfile.TemporaryDirectory() as tmp:
            harness = Harness(Path(tmp))
            with harness.writer as writer:
                harness.baseline()
                previous = writer.journal.copy()
                def probe(*_):
                    return collect(fake, params())
                reader = Adapter(journal=JournalInput(Path(tmp), (UNIT,), BOOT))
                req = TARGET.scope.request(TARGET.name, BOOT, None, 3000, "cp1")
                with patch.object(JournalInput, "read", side_effect=probe), patch("os.geteuid", return_value=1000):
                    result = reader.read(TARGET.scope, encode(req), saved=previous)
                return dict(continuity="unknown" if result["journal_checkpoint"] is None else "gap",
                            acquisition=result["acquisition"], checkpoint_id=data["checkpoint_id"]
                            if writer.journal["id"] == previous["id"] else None,
                            new_generation=writer.journal["generation"] != previous["generation"])
    if case == "JR-04":
        incoming = [(NOW, row(f"entry{n}")) for n in range(1, data["complete_entries"]+1)]
        result = collect(SyntheticJournal(new=incoming), params(maximum=data["max_new_records"]))
        left = incoming[len(result["rows"]):]
        resumed = collect(SyntheticJournal(new=left), params(prior=result["cursor"]))
        return dict(max_committed_entries=len(result["rows"]),
                    checkpoint_after_entry=int(result["cursor"][5:]),
                    resume_at_entry=int(resumed["rows"][0]["payload"]["cursor"][5:]))
    if case == "JR-05":
        # The fixture's large prefix is modeled by the encoded anchor's
        # contribution. Each individual cursor remains below the real cap.
        incoming = [(NOW, row(f"entry{n}"+"x"*150)) for n in range(1, 5)]
        initial = collect(SyntheticJournal(new=incoming[:3]), params())
        anchored_size = len(wire(initial | {"state": "limited"})) + initial["anchor_bytes"]
        available = data["stream_bytes_limit"] - data["bytes_used_through_entry3"]
        result = collect(SyntheticJournal(new=incoming), params(limit=anchored_size+available))
        return dict(acquisition="output_limit" if result["state"] == "limited" else "ok",
                    quality="partial" if result["state"] == "limited" and result["rows"] else "usable",
                    checkpoint_after_entry=int(result["cursor"][5]),
                    entry4_inserted=len(result["rows"]) == 4)
    if case == "JR-08":
        result = collect(None, params())
        return dict(continuity=result["continuity"], state="unknown" if result["state"] == "missing" else "ok",
                    new_checkpoint=result["cursor"], records_saved=len(result["rows"]))
    if case == "JR-09":
        now = int(datetime.fromisoformat(data["now_utc"]).timestamp())*1_000_000
        incoming = [(now-v["age_s"]*1_000_000, row(v["id"]))
                    for v in data["entries"] if v["boot"] == data["current_boot"]
                    and v["unit"] == data["configured_unit"]]
        result = collect(SyntheticJournal(new=incoming), params(prior=None) | {"now_usec": now})
        selected = [r["payload"]["cursor"] for r in result["rows"]]
        return dict(selected=selected, discarded=[v["id"] for v in data["entries"]
                                                 if v["id"] not in selected])
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        h = Harness(root)
        with h.writer as writer:
            h.baseline()
            previous = writer.journal.copy()
            if case == "DB-01":
                result = collect(SyntheticJournal(new=[(NOW, row("test-row"))]), params())
                others = sqlite3.connect(h.path, timeout=0)
                def views(connection):
                    return tuple(connection.execute(query).fetchone()[0] for query in (
                        "SELECT count(*) FROM observations",
                        "SELECT count(*) FROM events WHERE kind='journal_entry'",
                        "SELECT count(*) FROM checkpoints WHERE success=latest",
                        "SELECT count(*) FROM journal_batches",
                        "SELECT cursor FROM journal_progress",
                    ))
                try:
                    initial = views(others)
                    during = []
                    def before(stage, _con):
                        if stage == "before_commit":
                            during.append(views(others))
                    writer.hook = before
                    receipt = h.save(result)
                    after = views(others)
                finally:
                    others.close()
                return dict(all_effects_visible_together=(during == [initial] and
                            after == (initial[0]+1, initial[1]+1, 1, initial[3]+1, "test-row")),
                            persistence=receipt.persistence)
            if case in ("DB-07", "DB-11"):
                import copy
                from sherlock_edge.restore import _digest
                archive = root/"archive"
                manifest = backup(h.path, archive)
                original_hash = _digest(h.path)
                if case == "DB-11":
                    variants, reasons = [], []
                    for index, variant in enumerate(data["variants"]):
                        altered = copy.deepcopy(manifest)
                        if not variant["subject_checkpoints_match"]:
                            altered["checkpoints"].clear()
                        if not variant["journal_cursor_matches_checkpoint"]:
                            altered["journal_checkpoints"][0][7] = "altered-cursor"
                        destination = root/f"rejected-{index}"
                        try:
                            prepare(archive, destination, altered, approved=data["restore_approved"])
                        except StorageError as exc:
                            reasons.append(str(exc))
                        variants.append(dict(switch_approved_candidate=destination.exists(),
                                             original_db_unchanged=_digest(h.path) == original_hash))
                    return dict(all_variants=variants, rejection_reasons=reasons)
                destination = root/"restored"
                generation = prepare(archive, destination, manifest, approved=data["restore_approved"])
                with Writer(destination, boot=BOOT, journal_subject=TARGET.key) as restored:
                    current = restored.journal
                    helper = SyntheticJournal(tail=(NOW, row("new-baseline")))
                    result = collect(helper, params(reset=not current["current_restore"]))
                    branch = Harness.__new__(Harness)
                    branch.writer, branch.seq = restored, 1
                    branch.save(result)
                    return dict(old_database_preserved=_digest(h.path) == original_hash,
                                active_generation=data["new_generation"] if generation != writer.generation
                                and restored.generation == generation else None,
                                continuity="discontinuity" if result["continuity"] == "gap" else "continuous",
                                journal_reanchor=restored.journal["generation"] != current["generation"])
            if case == "JR-02":
                fake = SyntheticJournal(test_rc=data["test_cursor_rc"], tail=(NOW, row(data["tail_cursor"])))
                result = collect(fake, params())
                h.save(result)
                bounds = writer.con.execute("SELECT json_extract(body,'$.bounds[0]') FROM events "
                                            "WHERE kind='journal_gap' ORDER BY rowid DESC LIMIT 1").fetchone()
                return dict(continuity=result["continuity"], exact_loss_time=bounds[0],
                            new_generation=writer.journal["generation"] != previous["generation"],
                            tail_is_observation=bool(h.count("events", "WHERE kind='journal_entry'")),
                            cursor=writer.journal["cursor"])
            if case == "JR-06":
                result = collect(SyntheticJournal(new=[(NOW, row("next"))]), params())
                entry = h.entry(result)
                writer.save_current(entry, budget())
                same = writer.save(entry, budget())
                old = h.save(result, checkpoint=previous["id"])
                latest = writer.journal["id"]
                return dict(first="already_committed" if same.duplicate else same.persistence,
                            second=old.reason, new_rows=h.count("events", "WHERE kind='journal_entry'")-1,
                            checkpoint_id=data["incoming"][0]["next"] if latest != previous["id"] else None)
            if case == "JR-07":
                variants = []
                for variant in data["variants"]:
                    destination = root / (variant + ".sqlite3")
                    archive = root / (variant + "-archive.sqlite3")
                    manifest = backup(h.path, archive)
                    if variant == "restored":
                        prepare(archive, destination, manifest, approved=True)
                    else:
                        archive.rename(destination)
                    boot = "b"*32 if variant == "boot_changed" else BOOT
                    with Writer(destination, boot=boot, journal_subject=TARGET.key) as next_writer:
                        saved = next_writer.journal
                        reset = not saved["current_restore"] or boot != BOOT
                        fake = SyntheticJournal(tail=(NOW, row(data["tail_cursor"], boot=boot)))
                        result = collect(fake, params(reset=reset) | {"boot": boot})
                        branch = Harness.__new__(Harness)
                        branch.writer, branch.seq = next_writer, 1
                        branch.save(result, stream="changed" if boot != BOOT else "stream")
                        variants.append(dict(new_generation=next_writer.journal["generation"] != saved["generation"],
                                             tail_is_observation=bool(branch.count("events", "WHERE kind='journal_entry'")),
                                             retroactive_rows=len(result["rows"])))
                assert variants[0] == variants[1]
                return dict(all_variants=variants[0], old_checkpoint_reused=not variants[0]["new_generation"])
            if case == "JR-10":
                counts, stopped = [], None
                for index, step in enumerate(data["scan_steps"], 1):
                    incoming = ["invalid"] if step == "new_row_over_limit" else []
                    result = collect(SyntheticJournal(new=incoming), params())
                    h.save(result, blocked=result["state"] in ("blocked", "blocked_invalid"))
                    counts.append(writer.journal["stalls"])
                    if counts[-1] == 3:
                        stopped = index
                return dict(stall_counts=counts, suspend_after_attempt=stopped,
                            checkpoint_id=data["checkpoint_id"] if writer.journal["id"] == previous["id"] else None,
                            rows_committed=h.count("events", "WHERE kind='journal_entry'"))
    raise AssertionError(case)


class JournalTests(unittest.TestCase):
    def test_fixture_journal(self):
        from .cases import compare, fixtures
        for name, fixture in fixtures().items():
            if name.startswith("JR-"):
                with self.subTest(name=name):
                    actual = fixture_case(name, fixture["input"])
                    self.assertTrue(compare(actual, fixture["expect"]), actual)

    def test_native_bindings_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            journal = Journal()
            with journal.open(str(base), BOOT, [UNIT]) as handle:
                self.assertIsNone(handle)
            link = base / "linked.journal"
            link.symlink_to("/dev/null")
            with self.assertRaises(OSError), journal.open(str(base), BOOT, [UNIT]):
                self.fail("symbolic link reached library")

    def test_wire_validation_before_child(self):
        scope = TARGET.scope
        adapter = Adapter(journal=JournalInput(Path("/synthetic"), (UNIT,), BOOT))
        req = scope.request(TARGET.name, BOOT, None, 3000)
        for field, value in [("schema_version", 2), ("target_id", "unlisted"), ("max_records", 33)]:
            with self.subTest(field=field), self.assertRaises(Rejected), patch.object(adapter.reader, "command") as child:
                try:
                    adapter.read(scope, encode(req | {field: value}))
                finally:
                    child.assert_not_called()
        for boot in ("b"*32, None):
            with self.subTest(boot=boot), patch("os.geteuid", return_value=1000), patch.object(
                    adapter.reader, "command") as child:
                request = scope.request(TARGET.name, boot, None, 3000)
                result = adapter.read(scope, encode(request))
                self.assertEqual(result["acquisition"], "permission_denied")
                self.assertIsNone(result["read_started_mono_ns"])
                child.assert_not_called()
        with patch("os.geteuid", return_value=0), patch.object(adapter.reader, "command") as child:
            self.assertEqual(adapter.read(scope, encode(req))["acquisition"], "permission_denied")
            child.assert_not_called()

    def test_atomic_ambiguous_result_and_replayed_entry(self):
        for stage in ("after_observation", "after_commit"):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as tmp:
                failed = False
                def fault(observed, con):
                    nonlocal failed
                    if observed == stage and not failed:
                        failed = True
                        raise OSError("synthetic write failure")
                h = Harness(Path(tmp))
                with h.writer as writer:
                    self.assertEqual(h.baseline().persistence, "committed")
                    before = writer.journal["id"]
                    result = collect(SyntheticJournal(new=[(NOW, row("new"))]), params())
                    entry = h.entry(result)
                    writer.hook = fault
                    receipt = writer.save_current(entry, budget())
                    self.assertEqual(writer.journal["id"], before)
                    self.assertEqual(writer.save_current(h.entry(result), budget()).persistence, "not_saved")
                    self.assertIn(receipt.persistence, ("not_saved", "commit_unknown"))
                    self.assertEqual(writer.recover(budget()) is not None, stage == "after_commit")
                    if stage == "after_observation":
                        self.assertEqual(h.count("journal_batches"), 1)
                        self.assertEqual(h.count("events", "WHERE kind='journal_entry'"), 0)
                        self.assertEqual(writer.save_current(entry, budget()).persistence, "committed")
                    self.assertTrue(writer.save(entry, budget()).duplicate)
                    self.assertEqual(h.count("journal_batches"), 2)
                    self.assertEqual(h.count("events", "WHERE kind='journal_entry'"), 1)
                    self.assertEqual(writer.journal["cursor"], "new")

    def test_checkpoint_and_database_bounds(self):
        with tempfile.TemporaryDirectory() as tmp:
            h = Harness(Path(tmp))
            with h.writer as writer:
                h.baseline()
                before = writer.journal.copy()
                with patch.object(writer, "_space", return_value=False):
                    receipt = h.save(collect(SyntheticJournal(new=[(NOW, row("next"))]), params()))
                self.assertEqual(receipt.reason, "capacity")
                self.assertEqual(writer.journal, before)
                held = writer.con.execute("SELECT anchor FROM journal_progress").fetchone()[0]
                with self.assertRaises(sqlite3.IntegrityError):
                    writer.con.execute("DELETE FROM observations WHERE id=?", (held,))

    def test_round_robin_and_both_missing_denominators(self):
        names = tuple(f"unit-{i}.service" for i in range(16))
        service = Scope("read_systemd", "source", names, "scope", "clock")
        targets = tuple(Target(service, name) for name in names) + (TARGET,)
        source = ClockedInput({target.name: 3_000_000_000 for target in targets})
        scheduler = Scheduler(targets, 0, source, clock=lambda: source.now)
        coverage = Coverage(targets)
        for index in range(18):
            source.now = index*PERIOD
            batch = scheduler.step()
            batch.persistence = tuple(Receipt("committed") for _ in batch.outcomes)
            coverage.update(batch)
        for target in targets:
            result = coverage.targets[target.key].report(source.now, 9*PERIOD)
            self.assertEqual(result["scheduled"], 18)
            self.assertGreaterEqual(result["attempted"], 2)
            self.assertEqual(result["attempted_missing_rate"], 0)
            self.assertGreater(result["scheduled_missing_rate"], 0)
            self.assertLessEqual(result["max_attempt_interval_ns"], 9*PERIOD+3_000_000_000)
        source.now = 21*PERIOD
        missed = scheduler.step()
        coverage.update(missed)
        journal = coverage.targets[TARGET.key].report(source.now, 20_000_000)
        self.assertEqual(len(missed.missed_starts), 3)
        self.assertEqual(journal["scheduled"], 21)
        self.assertEqual(journal["freshness"], "stale")

    def test_unstarted_journal_refusal_advances_rotation(self):
        service = Scope("read_systemd", "source", (UNIT,), "scope", "clock")
        target = Target(service, UNIT)
        source = ClockedInput({UNIT: 3_000_000_000})
        base_read = source.read
        def read(target, deadline, reap):
            if target == TARGET:
                return dict(acquisition="permission_denied", reason_code="permission_denied",
                            read_started_mono_ns=None, quality="unknown", journal_checkpoint=None), 0
            return base_read(target, deadline, reap)
        source.read = read
        scheduler = Scheduler([TARGET, target], 0, source, clock=lambda: source.now)
        for cycle in range(2):
            source.now = cycle*PERIOD
            batch = scheduler.step()
            self.assertEqual(batch.collector_state, "degraded")
            self.assertEqual([o.acquisition for o in batch.outcomes], ["permission_denied", "ok"])
        self.assertEqual(source.trials, [UNIT, UNIT])

    def test_unverified_journal_history_expires_but_keeps_anchor(self):
        from .test_cycle import Clock
        from .test_retention_recovery import DAY, stamp
        with tempfile.TemporaryDirectory() as tmp:
            clock = Clock()
            h = Harness(Path(tmp), now=clock)
            with h.writer as writer:
                def save(*args):
                    with patch("sherlock_edge.storage.utc_now", return_value=stamp(clock.ns)):
                        return writer.save_current(h.entry(*args), Budget(clock.ns+1_000_000_000, clock))
                self.assertEqual(save().persistence, "committed")
                clock.ns += PERIOD
                anchor = dict(cursor="baseline", continuity="gap", state="baseline", rows=[])
                self.assertEqual(save(anchor).persistence, "committed")
                kept = writer.journal["anchor"]
                clock.ns += PERIOD
                self.assertEqual(save().persistence, "committed")
                def retain(tick):
                    clock.ns = tick
                    return writer.retain(stamp(tick), Budget(tick+1_000_000_000, clock), clock_domain="clock")
                self.assertEqual(retain(2*PERIOD), 0)
                self.assertEqual(retain(2*PERIOD+7*DAY+1_000), 1)
                self.assertEqual(h.count("observations"), 2)
                self.assertIsNotNone(writer.con.execute("SELECT id FROM observations WHERE id=?", (kept,)).fetchone())
                self.assertEqual(writer.journal["anchor"], kept)

    def test_empty_after_stall_stays_disabled_without_starting_child(self):
        adapter = Adapter(journal=JournalInput(Path("/synthetic"), (UNIT,), BOOT))
        req = TARGET.scope.request(TARGET.name, BOOT, None, 3000, checkpoint_id="cp")
        saved = dict(id="cp", stream=adapter.journal.stream(req), current_restore=True, stalls=3)
        with patch("os.geteuid", return_value=1000), patch.object(adapter.reader, "command") as child:
            reply = adapter.read(TARGET.scope, encode(req), saved=saved)
            self.assertIsNone(reply["read_started_mono_ns"])
            self.assertEqual(reply["reason_code"], "journal_stalled")
            child.assert_not_called()

    def test_collector_empty_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_dir, status_dir, log_dir = (root / name for name in ("db", "status", "input"))
            for directory in (db_dir, status_dir, log_dir):
                directory.mkdir()
            anchor = time.monotonic_ns()
            source = AdapterInput(BOOT, Adapter(journal=JournalInput(log_dir, (UNIT,), BOOT)))
            if os.geteuid() == 0:
                self.skipTest("native journal adapter deliberately rejects root")
            collect_job = Collection.open(db_dir/"db", status_dir/"status", boot=BOOT, targets=[TARGET],
                                          anchor=anchor, source=source, create=True)
            with collect_job.writer:
                batch = collect_job.step()
                self.assertEqual(batch.outcomes[0].acquisition, "ok")
                self.assertEqual(batch.outcomes[0].result["records"], [])
                self.assertEqual(batch.outcomes[0].result["journal_checkpoint"], None)
                self.assertEqual(batch.persistence[0].persistence, "committed")
                summary = collect_job.coverage.report(time.monotonic_ns(), {TARGET.key: PERIOD})
                self.assertEqual(summary[TARGET.key]["journal_empty"], 1)
                self.assertEqual(summary[TARGET.key]["freshness"], "unknown")
