"""Bridge scheduled v1 outcomes to persistence and a separate health snapshot."""

from pathlib import Path
import sqlite3
from time import monotonic_ns

from .cycle import PERIOD, Scheduler, STORE
from .runtime import publish
from .storage import RECOVERY, Budget, Entry, Receipt, StorageError, Writer, utc_now

STATUS_RESERVE = 100_000_000


class Collection:
    @classmethod
    def open(cls, db, status_path, *, boot, targets, anchor, source, now=monotonic_ns, create=False):
        if Path(db).resolve().parent == Path(status_path).resolve().parent:
            raise ValueError("runtime status needs a separate state directory")
        try:
            writer = Writer(db, boot=boot, now=now, create=create)
        except BlockingIOError:
            # Do not replace the live owner's status snapshot.
            raise
        except (OSError, sqlite3.Error, StorageError, ValueError):
            try:
                publish(status_path, dict(schema_version=1, boot_id=boot, run_id="startup",
                    restore_generation=None, updated_at=utc_now(), updated_mono_ns=now(),
                    collector_state="degraded", readable=False, writable=False,
                    failure="storage_open_failed", coverage=[], omitted=False), Budget(now()+STORE, now))
            except (OSError, ValueError):
                pass
            raise
        try:
            return cls(writer, status_path, targets, anchor, source)
        except BaseException:
            writer.close()
            raise

    def __init__(self, writer, status_path, targets, anchor, source):
        self.writer = writer
        self.path = Path(status_path)
        if self.path.resolve().parent == writer.path.resolve().parent:
            raise ValueError("runtime status needs a separate state directory")
        self.anchor = anchor
        self.recovery_stop = None
        self.awaiting_normal = False
        self.scheduler = Scheduler(targets, anchor, source, writer.now, store=self.store,
                                   on_missed=self.store, recovery_pending=self.recovery_pending,
                                   recover=self.recover)

    def recovery_pending(self):
        return self.writer.pending is not None or self.writer.suspended or self.writer.conflict

    def recover(self):
        """One automatic attempt per incident. A failed attempt requires intervention."""
        writer = self.writer
        start = writer.now()
        deadline = start + RECOVERY
        if self.recovery_stop or writer.conflict:
            return start
        if self.awaiting_normal:
            self.recovery_stop = "recovery_repeated"
            return start
        self.awaiting_normal = True
        try:
            publish(self.path, dict(schema_version=1, boot_id=writer.boot, run_id=writer.run,
                restore_generation=None, updated_at=utc_now(), updated_mono_ns=start,
                collector_state="degraded", readable=None, writable=False,
                failure="storage_recovery", coverage=[], omitted=False), Budget(start+STATUS_RESERVE, writer.now))
        except (OSError, ValueError):
            pass
        result = writer.recover(Budget(deadline, writer.now))
        if writer.now() >= deadline:
            self.recovery_stop = "recovery_timeout"
        elif result and result.persistence != "committed":
            self.recovery_stop = result.reason
        if self.recovery_stop:
            writer.suspended = True
            writer.readable = False
            writer._disconnect()
        return deadline

    def store(self, batch, deadline):
        writer = self.writer
        budget = Budget(deadline-STATUS_RESERVE, writer.now)
        status_budget = Budget(deadline, writer.now)
        recovering = any(o.reason == "storage_recovery" for o in batch.outcomes)
        first = batch.planned_ns
        last = batch.missed_starts[-1] if batch.missed_starts else first
        seq = (first-self.anchor)//PERIOD
        count = 1+(last-first)//PERIOD
        receipts = []
        coverage = []
        for outcome in batch.outcomes:
            entry = Entry.outcome(writer.generation, writer.run, seq, first, last, outcome, writer.boot)
            receipt = (writer.save_current(entry, budget) if writer.now() < budget.deadline
                       else Receipt("not_saved", "deadline"))
            receipts.append(receipt)
            missed = 0 if outcome.acquisition == "ok" and receipt.persistence == "committed" else count
            coverage.append(dict(subject=list(outcome.target.key), missed=missed,
                                 reason=receipt.reason or outcome.reason, persistence=receipt.persistence))
        reason = next((r.reason for r in receipts if r.persistence != "committed"), None)
        if recovering and self.recovery_pending() and not self.recovery_stop:
            self.recovery_stop = reason or "recovery_required"
        reason = self.recovery_stop or reason
        if self.recovery_pending() and not reason:
            reason = "recovery_required"
        if reason:
            batch.collector_state = "degraded"
        stamp = utc_now()
        retention_failure = None
        if not reason and not recovering and receipts:
            if not batch.missed_starts:
                self.awaiting_normal = False
            domains = {o.target.scope.clock_domain for o in batch.outcomes}
            if len(domains) != 1 or any(
                o.acquisition == "ok" and (o.time_quality != "verified" or not o.result
                    or o.result.get("clock_domain") != o.target.scope.clock_domain)
                for o in batch.outcomes
            ):
                writer.retention.reset("observation_clock")
            else:
                writer.retain(stamp, budget, clock_domain=domains.pop())
            if writer.suspended:
                batch.collector_state = "degraded"
                retention_failure = "recovery_required"
            elif writer.retention.reason not in (None, "baseline"):
                retention_failure = "retention_" + writer.retention.reason
                batch.collector_state = "degraded"
        elif reason and not self.recovery_pending():
            writer.retention.reset("storage_failure")
        try:
            publish(self.path, dict(schema_version=1, boot_id=writer.boot, run_id=writer.run,
                restore_generation=writer.generation if writer.readable else None,
                updated_at=stamp, updated_mono_ns=writer.now(),
                collector_state=batch.collector_state, readable=False if writer.suspended else writer.readable,
                writable=not (reason or writer.suspended), failure=reason or retention_failure,
                coverage=coverage, omitted=False), status_budget)
        except (OSError, ValueError):
            batch.collector_state = "degraded"
        batch.persistence = tuple(receipts)
        if any(r.persistence == "commit_unknown" for r in receipts) or writer.pending:
            return "commit_unknown"
        if reason:
            return "not_saved"
        return "committed"
