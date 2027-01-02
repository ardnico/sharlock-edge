"""Single-writer, per-target SQLite transactions for the initial increment."""

from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
from time import monotonic_ns
from uuid import uuid4

from . import journal_store, recovery_store
from .contract import identifier, integer, require, utc
from .cycle import PERIOD
from .normalize import service_state
from .retention import RetentionClock

MS = 1_000_000
MIB = 1024**2
MAX_DB, MAX_STATE, MIN_FREE = 1024*MIB, 3072*MIB, 32*MIB
HISTORY_INDEX = "lookup_subject_acquired"
HISTORY_INDEX_DDL = f"CREATE INDEX {HISTORY_INDEX} ON observations(source,target,scope,acquired)"
MAX_INPUT = 65536
RECOVERY = 30_000*MS
PREFETCH_MIN = 128*MIB
PREFETCH_CHUNK = 2*MIB
PREFETCH_MAX_TIME = 14_000*MS
PREFETCH_CHECK_RESERVE = 12_000*MS
SCHEMA = Path(__file__).with_suffix(".sql")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def capacity(next_db, state_after, available, required=MIN_FREE):
    return (0 <= next_db <= MAX_DB and 0 <= state_after <= MAX_STATE
            and available >= max(MIN_FREE, required))


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


class StorageError(Exception):
    pass


@dataclass
class Budget:
    deadline: int
    now: object = monotonic_ns
    retry: bool = True

    def remaining(self, maximum=250):
        return max(0, min(maximum, (self.deadline - self.now()) // MS))

    def check(self):
        if self.now() >= self.deadline:
            raise TimeoutError("storage deadline")


@dataclass(frozen=True)
class Receipt:
    persistence: str
    reason: str | None = None
    duplicate: bool = False


@dataclass(frozen=True)
class Entry:
    generation: str
    run: str
    seq: int
    subject: tuple[str, str, str]
    body: str

    @property
    def id(self):
        return canonical([self.generation, self.run, self.seq, *self.subject])

    @classmethod
    def outcome(cls, generation, run, seq, planned, last, outcome, boot):
        result = outcome.result
        record = result["records"][0] if result and result["records"] else {}
        journal = outcome.target.scope.operation == "read_journal"
        extra = dict(journal_sample=outcome.journal_sample) if journal else {}
        if journal and outcome.time_quality is not None:
            record = dict(time_quality=outcome.time_quality, observed_at=result["acquired_at"])
        state = "unknown"
        if record.get("payload_type") == "systemd" and record.get("time_quality") == "verified":
            state = service_state(result)
        return cls(generation, run, seq, outcome.target.key, canonical(dict(
            planned=planned, last_planned=last, boot=boot, acquisition=outcome.acquisition,
            reason=outcome.reason, time_quality=record.get("time_quality"),
            acquisition_time_quality=outcome.time_quality, state=state,
            result=result, observed_at=record.get("observed_at"), **extra,
            **(dict(attempt_interval_ns=outcome.attempt_interval_ns,
                    success_interval_ns=outcome.success_interval_ns) if journal else {}),
        )))


def check_history_index(con):
    row = con.execute("SELECT sql FROM sqlite_schema WHERE type='index' AND name=?",
                      (HISTORY_INDEX,)).fetchone()
    if row != (HISTORY_INDEX_DDL,):
        raise StorageError("history_index_migration_required" if row is None else "history_index_mismatch")


def check_points(con):
    if con.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise StorageError("checkpoint_integrity")
    if con.execute("""SELECT 1 FROM checkpoints c
        JOIN observations o ON (o.id=c.latest OR o.id=c.success)
        WHERE (o.source,o.target,o.scope) != (c.source,c.target,c.scope)
           OR (o.id=c.success AND json_extract(o.body,'$.acquisition') IS NOT 'ok'
               AND (json_extract(o.body,'$.result.quality') IS NOT 'partial'
                    OR json_type(o.body,'$.result.journal_checkpoint') IS NOT 'object'))
        LIMIT 1""").fetchone() is not None:
        raise StorageError("checkpoint_subject")
    if not journal_store.valid(con):
        raise StorageError("journal_checkpoint_integrity")


def prefetch_existing(path, budget):
    """Read ahead sequentially within the same startup or recovery deadline."""
    stop = min(budget.now() + PREFETCH_MAX_TIME, budget.deadline - PREFETCH_CHECK_RESERVE)
    if budget.now() >= stop:
        return
    try:
        if path.stat().st_size < PREFETCH_MIN:
            return
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb", buffering=0) as source:
            info = os.fstat(source.fileno())
            if not stat.S_ISREG(info.st_mode) or not PREFETCH_MIN <= info.st_size <= MAX_DB:
                return
            os.posix_fadvise(source.fileno(), 0, 0, os.POSIX_FADV_SEQUENTIAL)
            buffer = memoryview(bytearray(PREFETCH_CHUNK))
            left = info.st_size
            while left and budget.now() < stop:
                count = source.readinto(buffer[:min(left, len(buffer))])
                if not count:
                    break
                left -= count
    except OSError:
        # The SQLite checks remain authoritative even when read-ahead fails.
        pass
    budget.check()


class Writer:
    """One dedicated state directory and one writer instance per DB."""

    def __init__(self, path, *, boot, run=None, now=monotonic_ns, hook=None, create=True, journal_subject=None):
        self.path = Path(path).resolve()
        if self.path.exists() and self.path.stat().st_nlink != 1:
            raise StorageError("database_alias")
        self.journal_subject = journal_subject
        self.journal = None
        self.boot = boot
        self.run = run or uuid4().hex
        identifier(self.run)
        if boot is not None:
            identifier(boot)
        self.now = now
        self.hook = hook or (lambda stage, con: None)
        self.retention = RetentionClock()
        self.pending = None
        self.recovery_points = {}
        self.suspended = False
        self.conflict = False
        self.readable = None
        # The lock survives SQLite reconnects and is released by OS on exit.
        self.lock = self.path.with_suffix(self.path.suffix + ".writer").open("ab")
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.con = None
            self._open(Budget(now() + RECOVERY, now), create=create)
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        try:
            self._disconnect()
        finally:
            self.lock.close()

    def _disconnect(self):
        con = getattr(self, "con", None)
        self.con = None
        if con is not None:
            con.close()

    def _open(self, budget, create=False):
        self._disconnect()
        self.retention.reset("recovery")
        budget.check()
        fresh = not self.path.exists()
        if fresh and not create:
            raise StorageError("database_missing")
        if fresh and not self._space(0):
            raise StorageError("capacity")
        mode = "rwc" if fresh else "rw"
        con = sqlite3.connect(self.path.resolve().as_uri()+"?mode="+mode, uri=True,
                              isolation_level=None, timeout=budget.remaining()/1000)
        self.con = con
        self._limit(budget)
        con.execute("PRAGMA foreign_keys=ON")
        if con.execute("PRAGMA journal_mode").fetchone()[0] != "delete":
            raise StorageError("rollback_journal_required")
        con.execute("PRAGMA synchronous=FULL")
        con.execute("PRAGMA temp_store=MEMORY")
        if fresh:
            generation = uuid4().hex
            con.executescript("BEGIN IMMEDIATE;\n" + SCHEMA.read_text(encoding="utf-8"))
            con.execute("INSERT INTO metadata VALUES(1,?)", (generation,))
            budget.check()
            con.commit()
        if con.execute("PRAGMA user_version").fetchone() != (1,):
            raise StorageError("schema_version")
        check_history_index(con)
        if not fresh:
            prefetch_existing(self.path, budget)
        if con.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise StorageError("database_integrity")
        check_points(con)
        page = con.execute("PRAGMA page_size").fetchone()[0]
        limit = con.execute(f"PRAGMA max_page_count={MAX_DB // page}").fetchone()[0]
        if limit > MAX_DB // page:
            raise StorageError("capacity")
        generation, = con.execute("SELECT generation FROM metadata WHERE singleton=1").fetchone()
        identifier(generation)
        if hasattr(self, "generation") and generation != self.generation:
            raise StorageError("generation_changed")
        budget.check()
        self.generation = generation
        if not recovery_store.installed(con):
            if not self._space(2 * MAX_INPUT):
                raise StorageError("capacity")
            con.executescript("BEGIN IMMEDIATE;\n" + recovery_store.SCHEMA)
            budget.check()
            con.commit()
        self.has_journal = journal_store.installed(con)
        if self.journal_subject is not None:
            if not self.has_journal:
                if not self._space(2 * MAX_INPUT):
                    raise StorageError("capacity")
                journal_store.create(con, budget)
                self.has_journal = True
            self.journal = journal_store.read(con, self.journal_subject, generation)
        budget.check()
        self.readable = True
        self.suspended = False

    def _limit(self, budget):
        budget.check()
        # Install this operation's deadline before executing any SQLite code.
        self.con.set_progress_handler(lambda: int(self.now() >= budget.deadline), 100)
        self.con.execute(f"PRAGMA busy_timeout={budget.remaining()}")
        budget.check()

    def _space(self, required):
        total = sum(p.stat().st_size for p in self.path.parent.iterdir() if p.is_file())
        size = self.path.stat().st_size if self.path.exists() else 0
        return capacity(size, total+required, shutil.disk_usage(self.path.parent).free, required)

    def _lookup(self, key):
        row = self.con.execute("SELECT body FROM observations WHERE id=?", (key,)).fetchone()
        return row[0] if row else None

    def _match(self, entry):
        if isinstance(entry, recovery_store.RecoveryBatch):
            return entry.match(self.con)
        existing = self._lookup(entry.id)
        if existing is None:
            return "absent"
        return "same" if existing == entry.body else "conflict"

    def _point(self, subject, journal):
        if journal:
            if self.journal and self.journal["current_restore"]:
                return self.journal["id"]
            return None
        row = self.con.execute(
            "SELECT success FROM checkpoints WHERE (source,target,scope)=(?,?,?)", subject
        ).fetchone()
        return row[0] if row and row[0] and json.loads(row[0])[0] == self.generation else None

    def track_recovery(self, subjects):
        if self.con is None:
            self.recovery_points = dict.fromkeys(subjects)
        else:
            self._limit(Budget(self.now() + RECOVERY, self.now))
            self.recovery_points = self._points(subjects)

    def _points(self, subjects):
        return {subject: self._point(subject, subject == self.journal_subject) for subject in subjects}

    def record_recovery(self, previous, budget):
        """Use pre-failure receipts and post-reconciliation points, never gap rows."""
        if self.pending is not None or self.suspended or self.conflict:
            return Receipt("not_saved", "recovery_required")
        try:
            self._limit(budget)
            points = self._points(self.recovery_points)
            confirmed_at, confirmed_tick = utc_now(), self.now()
            markers = []
            for subject, old in previous.items():
                new = points[subject]
                following = new if new != old else None
                if old is None and following is None:
                    continue
                earlier = (recovery_store.open_marker(self.con, self.generation, subject, old)
                           if old and following else None)
                marker = recovery_store.Marker(self.generation, subject, old, following,
                    confirmed_at, confirmed_tick, self.run, self.boot, earlier[0] if earlier else None)
                if not recovery_store.known(self.con, marker):
                    markers.append(marker)
            budget.check()
        except (OSError, sqlite3.Error):
            return Receipt("not_saved", "recovery_required")
        if not markers:
            self.recovery_points.update(points)
            return None
        entry = recovery_store.RecoveryBatch(self.generation, self.run, tuple(markers))
        result = self._save(entry, budget, current=True)
        if result.persistence == "committed":
            self.recovery_points.update(points)
        return result

    def _collision(self):
        self.conflict = True
        return Receipt("not_saved", "conflict")

    def save_current(self, entry, budget):
        """Submit an active, validated result from the scheduler, once."""
        return self.save(entry, budget, _current=True)

    def save(self, entry, budget, *, _current=False):
        """Reconcile an existing identity without authorizing new input."""
        if self.conflict:
            return Receipt("not_saved", "conflict")
        if self.pending is not None:
            return Receipt("not_saved", "reconciliation_required")
        if self.suspended:
            return Receipt("not_saved", "recovery_required")
        return self._save(entry, budget, current=_current)

    def _save(self, entry, budget, *, current):
        recovery = isinstance(entry, recovery_store.RecoveryBatch)
        if entry.generation != self.generation:
            return Receipt("not_saved", "invalid_entry")
        if recovery:
            if (not 1 <= len(entry.markers) <= 19 or
                    any(marker.generation != entry.generation or marker.run != entry.run
                        for marker in entry.markers) or
                    sum(len(marker.body.encode("utf-8")) for marker in entry.markers) > MAX_INPUT):
                return Receipt("not_saved", "invalid_entry")
        else:
            if len(entry.body.encode("utf-8")) > MAX_INPUT:
                return Receipt("not_saved", "invalid_entry")
            for part in entry.subject:
                identifier(part)
            integer(entry.seq)
            data = json.loads(entry.body)
            integer(data["planned"])
            integer(data["last_planned"], data["planned"])
            result = data["result"]
            acquired = result["acquired_at"] if result else None
            if acquired is not None:
                utc(acquired)
        while True:
            committing = False
            try:
                self._limit(budget)
                match = self._match(entry)
                if match == "conflict":
                    return self._collision()
                if match == "partial":
                    return Receipt("not_saved", "expired_replay") if not current else self._collision()
                if match == "same":
                    return Receipt("committed", duplicate=True)
                if not current or entry.run != self.run:
                    return Receipt("not_saved", "expired_replay")
                if not self._space(2*MAX_INPUT):
                    return Receipt("not_saved", "capacity")
                self.con.execute("BEGIN IMMEDIATE")
                saved = self.journal
                point = None
                if recovery:
                    entry.insert(self.con)
                else:
                    journal = "journal_sample" in data
                    if journal and entry.subject != self.journal_subject:
                        self.con.rollback()
                        return Receipt("not_saved", "journal_scope")
                    if journal and result and not journal_store.prior_matches(self.journal, result):
                        self.con.rollback()
                        return Receipt("not_saved", "stale_checkpoint")
                    receipt, success = self._insert(entry, data, acquired)
                    if receipt is not None:
                        self.con.rollback()
                        return receipt
                    if journal:
                        def event(kind, body, *, index=0):
                            self._event(entry, kind, body, index=index)
                        saved = journal_store.persist(self.con, entry, data, self.journal, event)
                    if entry.subject in self.recovery_points:
                        point = saved["id"] if journal and saved and saved["current_restore"] else None
                        if not journal and success and json.loads(success)[0] == entry.generation:
                            point = success
                        self._refine_recovery(entry, point)
                self.hook("before_recovery_commit" if recovery else "before_commit", self.con)
                budget.check()
                self._limit(budget)
                committing = True
                self.con.commit()
                self.hook("after_recovery_commit" if recovery else "after_commit", self.con)
                self.journal = saved
                if not recovery and entry.subject in self.recovery_points:
                    self.recovery_points[entry.subject] = point
                return Receipt("committed")
            except (sqlite3.Error, OSError) as error:
                code = getattr(error, "sqlite_errorcode", None)
                primary = code & 255 if code is not None else None
                rolled_back = self._rollback()
                if (committing and primary not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_FULL)
                        or not rolled_back):
                    self.pending = entry
                    self._disconnect()
                    self.readable = None
                    return Receipt("commit_unknown", "recheck_needed")
                if primary == sqlite3.SQLITE_BUSY and budget.retry and budget.remaining() > 0:
                    budget.retry = False
                    continue
                if (primary in (sqlite3.SQLITE_IOERR, sqlite3.SQLITE_CORRUPT,
                                sqlite3.SQLITE_NOTADB, sqlite3.SQLITE_READONLY, sqlite3.SQLITE_CANTOPEN)
                        or (code is None and not isinstance(error, TimeoutError))):
                    self.suspended = True
                    self._disconnect()
                    self.readable = None
                reason = ("busy" if primary == sqlite3.SQLITE_BUSY else
                          "full" if primary == sqlite3.SQLITE_FULL else
                          "deadline" if isinstance(error, TimeoutError) or primary == sqlite3.SQLITE_INTERRUPT
                          else "io_error")
                return Receipt("not_saved", reason)

    def _rollback(self):
        if self.con is None or not self.con.in_transaction:
            return True
        try:
            self.con.set_progress_handler(None, 0)
            self.con.rollback()
            return True
        except sqlite3.Error:
            return False

    def recover(self, budget):
        """Reconnect and reconcile one held input before accepting new work."""
        if self.conflict:
            return Receipt("not_saved", "conflict")
        try:
            self._open(budget)
            entry = self.pending
            if entry is None:
                return None
            match = self._match(entry)
            budget.check()
        except (sqlite3.Error, OSError, StorageError, ValueError):
            self._disconnect()
            self.readable = False
            self.suspended = True
            return Receipt("commit_unknown" if self.pending else "not_saved", "recovery_required")
        if match != "absent":
            self.pending = None
            if match != "same":
                return self._collision()
            return Receipt("committed", duplicate=True)
        if not budget.retry or budget.remaining() == 0:
            return Receipt("commit_unknown", "retry_deferred")
        budget.retry = False
        self.pending = None
        return self._save(entry, budget, current=True)

    def _refine_recovery(self, entry, point):
        previous = self.recovery_points[entry.subject]
        if not previous or not point or point == previous:
            return
        earlier = recovery_store.open_marker(self.con, entry.generation, entry.subject, previous)
        if earlier:
            marker = recovery_store.Marker(entry.generation, entry.subject, previous, point,
                utc_now(), self.now(), self.run, self.boot, earlier[0])
            if not recovery_store.known(self.con, marker):
                marker.insert(self.con)

    def _insert(self, entry, data, acquired):
        checkpoint = self.con.execute(
            "SELECT latest,success FROM checkpoints WHERE (source,target,scope)=(?,?,?)", entry.subject
        ).fetchone()
        if checkpoint:
            latest = json.loads(checkpoint[0])
            last_body = json.loads(self._lookup(checkpoint[0]))
            if latest[:2] == [entry.generation, entry.run] and (
                latest[2] >= entry.seq or last_body["last_planned"] >= data["planned"]
            ):
                return Receipt("not_saved", "expired_replay"), None
        success = checkpoint[1] if checkpoint else None
        quality = data["time_quality"]
        journal = "journal_sample" in data
        difference = (self._difference(entry, data, success)
                      if not journal and success and data["acquisition"] == "ok" else None)
        if difference and difference[0] == "discontinuity":
            quality = "discontinuous"
        # Use the writer's UTC only as the retention timestamp of missing/failed
        # attempts. It never supplies their observation or failure occurrence time.
        retention_at = acquired if quality == "verified" else None
        if self.boot is not None and (data["acquisition"] != "ok" or (journal and quality != "verified")):
            retention_at = utc_now()
        state = data["state"] if quality == "verified" else "unknown"
        self.con.execute("INSERT INTO observations VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                         (entry.id, *entry.subject, data["planned"], data["last_planned"],
                          acquired, int(quality == "verified"), retention_at, quality, state, entry.body))
        self.hook("after_observation", self.con)
        if journal:
            if (data["result"] and data["result"]["quality"] in ("usable", "partial")
                    and data["result"]["journal_checkpoint"] and quality == "verified"):
                success = entry.id
        elif data["acquisition"] == "ok":
            if difference:
                self._event(entry, *difference)
            elif success is None:
                self._event(entry, "gap", dict(bounds=[None, data["observed_at"]], cause="unknown"))
            success = entry.id
        if (data["acquisition"] != "ok" or (journal and quality is None)) and not (
                journal and data["result"] and data["result"]["quality"] == "partial"):
            self._event(entry, "gap", dict(bounds=[None, None], cause=data["reason"],
                        planned_start=data["planned"], planned_end=data["last_planned"],
                        scheduled_count=1+(data["last_planned"]-data["planned"])//PERIOD))
        self.con.execute("""INSERT INTO checkpoints VALUES(?,?,?,?,?)
            ON CONFLICT(source,target,scope) DO UPDATE SET latest=excluded.latest,success=excluded.success""",
                         (*entry.subject, entry.id, success))
        return None, success

    def _difference(self, entry, current, prior_id):
        encoded, prior_state = self.con.execute(
            "SELECT body,observed_state FROM observations WHERE id=?", (prior_id,)).fetchone()
        prior = json.loads(encoded)
        generation, run, *_ = json.loads(prior_id)
        old_result, new_result = prior["result"], current["result"]
        comparable = (generation == self.generation and current["boot"] is not None
                      and current["boot"] == prior["boot"]
                      and old_result["clock_domain"] == new_result["clock_domain"]
                      and prior["time_quality"] == current["time_quality"] == "verified"
                      and prior["observed_at"] is not None and current["observed_at"] is not None
                      and current["observed_at"] >= old_result["acquired_at"]
                      and new_result["read_started_mono_ns"] >= old_result["read_finished_mono_ns"])
        bounds = [prior["observed_at"], current["observed_at"]]
        if not comparable:
            return "discontinuity", dict(bounds=bounds, cause="unknown")
        elif run != entry.run or current["planned"] - prior["last_planned"] > PERIOD:
            return "gap", dict(bounds=bounds, cause="unknown")
        elif {prior_state, current["state"]} == {"normal", "abnormal"}:
            return "transition", dict(before=prior_state, after=current["state"], previous=prior_id)
        return None

    def _event(self, entry, kind, body, *, index=0):
        key = canonical([entry.generation, "observation", json.loads(entry.id),
                         "collector", "1", kind, index])
        self.con.execute("INSERT INTO events VALUES(?,?,?,?)",
                         (key, entry.id, kind, canonical(body)))

    def retain(self, current_utc, budget, *, clock_domain=None):
        if self.pending or self.suspended or self.conflict:
            return 0
        now = self.now()
        local = Budget(min(budget.deadline, now+100*MS), self.now, retry=False)
        try:
            self._limit(local)
            # Under the single writer, the newest row is always pinned as
            # latest. No VACUUM or external writes while this connection lives.
            high, = self.con.execute("SELECT coalesce(max(rowid),0) FROM observations").fetchone()
            recovery_high, = self.con.execute(
                "SELECT coalesce(max(serial),0) FROM recovery_events").fetchone()
            bounds = self.retention.bounds(self.boot, clock_domain, current_utc, now, (high, recovery_high))
            if bounds is None:
                return 0
            # Other boots/domains, restored generations and failures need a
            # full witnessed window for this row, not just an old collector.
            cutoff, mono_cutoff, witnessed = bounds
            observed_through, recovery_through = witnessed or (0, 0)
            if not self._space(2*MAX_INPUT):
                return 0
            self.con.execute("BEGIN IMMEDIATE")
            journal_pin = ("AND NOT EXISTS (SELECT 1 FROM journal_progress WHERE anchor=o.id)"
                           if self.has_journal else "")
            removed_recovery = recovery_store.retain(self.con, cutoff, recovery_through)
            rows = self.con.execute(f"""SELECT id FROM observations o
                WHERE retention_at<?
                AND (CASE WHEN json_extract(body,'$.boot')=?
                         AND json_extract(id,'$[0]')=?
                         AND json_extract(body,'$.result.clock_domain')=?
                         AND verified=1
                         AND json_type(body,'$.result.read_finished_mono_ns')='integer'
                      THEN json_extract(body,'$.result.read_finished_mono_ns') BETWEEN 0 AND ?
                      ELSE o.rowid BETWEEN 1 AND ? END)
                AND NOT EXISTS (SELECT 1 FROM checkpoints WHERE latest=o.id OR success=o.id)
                {journal_pin}
                ORDER BY retention_at,id LIMIT ?""",
                (cutoff, self.boot, self.generation, clock_domain, mono_cutoff-1,
                 observed_through, 128-removed_recovery)).fetchall()
            self.con.executemany("DELETE FROM observations WHERE id=?", rows)
            local.check()
            self._limit(local)
            self.con.commit()
            return len(rows) + removed_recovery
        except (sqlite3.Error, OSError):
            self.retention.reset("interrupted")
            if not self._rollback():
                self.suspended = True
                self._disconnect()
            return 0
        finally:
            if self.con is not None:
                self.con.set_progress_handler(None, 0)
