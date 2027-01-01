"""One caller advances a monotonic schedule using step(). No DB implementation."""
from dataclasses import dataclass
from threading import Lock
from time import monotonic_ns

from .adapters import Adapter
from .contract import EXTERNAL_OPS, Scope, encode, require
from .normalize import current_state

SECOND = 1_000_000_000
PERIOD = 30 * SECOND
LOCAL = SECOND
EXTERNAL = 6 * SECOND
REAP = SECOND
STORE = 2 * SECOND
CYCLE = LOCAL + EXTERNAL + REAP + STORE
READ = 3 * SECOND


@dataclass(frozen=True)
class Target:
    scope: Scope
    name: str

    def __post_init__(self):
        require(self.name in self.scope.targets)

    @property
    def key(self):
        return (self.scope.source_id, self.name, self.scope.revision)


@dataclass
class Outcome:
    target: Target
    acquisition: str
    reason: str | None = None
    attempt_ns: int | None = None
    attempt_interval_ns: int | None = None
    success_interval_ns: int | None = None
    success_ns: int | None = None
    time_quality: str | None = None
    result: dict | None = None
    journal_sample: tuple[str, bool] | None = None


@dataclass
class Batch:
    planned_ns: int
    outcomes: list[Outcome]
    missed_starts: range
    deadline_ns: int
    external_ns: int = 0
    reap_ns: int = 0
    collector_state: str = "running"
    storage: str = "not_run"
    persistence: tuple = ()


class AdapterInput:
    """Local scheduling metadata stays outside the v1 request/response."""

    def __init__(self, boot_id, adapter=None):
        self.boot_id = boot_id
        self.adapter = Adapter() if adapter is None else adapter
        self.journal_state = None

    def ready(self):
        return self.adapter.reader.ready()

    def read(self, target, deadline, reap_budget):
        reader = self.adapter.reader
        reader.reap_budget_ns = reap_budget
        reader.reap_spent_ns = 0
        remaining_ms = max(1, (deadline - monotonic_ns() + 999_999) // 1_000_000)
        saved = None
        if target.scope.operation == "read_journal" and self.journal_state is not None:
            saved = self.journal_state(target.key)
        req = target.scope.request(target.name, self.boot_id, deadline, remaining_ms,
                                   saved["id"] if saved else None)
        if target.scope.operation == "read_journal":
            result = self.adapter.read(target.scope, encode(req), saved=saved)
        else:
            result = self.adapter.read(target.scope, encode(req))
        return result, reader.reap_spent_ns


class Scheduler:
    def __init__(self, targets, start_ns, source, clock=monotonic_ns, store=None,
                 on_missed=None, recovery_pending=None, recover=None):
        require(recover is None or (recovery_pending is not None and store is not None))
        self.targets = tuple(targets)
        self.local = tuple(t for t in self.targets if t.scope.operation not in EXTERNAL_OPS)
        self.external = tuple(t for t in self.targets if t.scope.operation in EXTERNAL_OPS)
        require(sum(t.scope.operation == "read_systemd" for t in self.external) <= 16)
        require(sum(t.scope.operation == "read_journal" for t in self.external) <= 1)
        require(len({t.key for t in self.targets}) == len(self.targets))
        require(len({t.scope.operation for t in self.local}) == len(self.local))
        self.next_ns = start_ns
        self._last_finish_ns = start_ns
        self.source = source
        self.now = clock
        self.store = store
        self.on_missed = on_missed
        self.recovery_pending = recovery_pending
        self.recover = recover
        self.cursor = 0
        self.attempts = {}
        self.successes = {}
        self._lock = Lock()

    def step(self):
        """At most one cycle. Late calls report missed starts and wait for the next boundary."""
        if not self._lock.acquire(blocking=False):
            raise RuntimeError("cycle already running")
        try:
            return self._step()
        finally:
            self._lock.release()

    def _step(self):
        now = self.now()
        planned = self.next_ns
        if now < planned:
            return None
        pending = self.recovery_pending is not None and self.recovery_pending()
        if self.recover is not None and pending:
            # Recovery owns the scheduler lock. No ordinary read or store
            # deadline covers the integrity scan. Fold crossed starts once.
            deadline = self.recover()
            finish = self.now()
            slots = max(1, (finish - planned + PERIOD - 1) // PERIOD)
            self.next_ns += slots * PERIOD
            report = Batch(planned, [Outcome(t, "not_run_budget", "storage_recovery")
                                     for t in self.targets],
                           range(planned, self.next_ns, PERIOD), deadline,
                           collector_state="degraded")
            report.storage = self.store(report, finish + STORE)
            self._last_finish_ns = self.now()
            return report
        # A boundary crossed while the previous cycle was still running is
        # missed even if its own ten-second window has not expired.
        busy_slots = max(0, (self._last_finish_ns - planned + PERIOD - 1) // PERIOD)
        expired_slots = max(0, (now - planned - CYCLE) // PERIOD + 1)
        missed_slots = max(busy_slots, expired_slots)
        if missed_slots:
            self.next_ns += missed_slots * PERIOD
            report = Batch(planned, [Outcome(t, "not_run_overrun", "missed_cycle")
                                     for t in self.targets],
                           range(planned, self.next_ns, PERIOD), planned + CYCLE,
                           collector_state="degraded")
            if self.on_missed is not None:
                report.storage = self.on_missed(report, min(now + STORE, self.next_ns + CYCLE))
                self._last_finish_ns = max(self._last_finish_ns, self.now())
            return report

        self.next_ns += PERIOD
        report = Batch(planned, [], range(0), planned + CYCLE)
        if pending:
            report.collector_state = "degraded"
            report.outcomes.extend(
                Outcome(t, "not_run_budget", "storage_recovery") for t in self.targets)
        else:
            local_deadline = planned + LOCAL
            for target in self.local:
                if self.now() >= local_deadline:
                    report.outcomes.append(self._skip(target, report))
                else:
                    result, _ = self.source.read(target, local_deadline, 0)
                    report.outcomes.append(self._outcome(target, result))
            if self.local and self.now() > local_deadline:
                report.collector_state = "degraded"
            self._external(report)
            if self.external and not any(
                o.target.scope.operation in EXTERNAL_OPS and o.attempt_ns is not None
                for o in report.outcomes
            ):
                report.collector_state = "degraded"
        if self.store is not None and self.now() < report.deadline_ns:
            deadline = min(report.deadline_ns, self.now() + STORE)
            try:
                status = self.store(report, deadline)
            except (OSError, TimeoutError):
                report.storage = "mock_error"
            else:
                report.storage = status if status is not None else (
                    "mock_ok" if self.now() <= deadline else "mock_timeout")
        if self.now() > report.deadline_ns or report.storage in ("mock_error", "mock_timeout", "not_saved", "commit_unknown"):
            report.collector_state = "degraded"
        self._last_finish_ns = self.now()
        return report

    def _skip(self, target, report, reason="budget"):
        if self.now() >= report.deadline_ns:
            return Outcome(target, "not_run_overrun", "cycle_budget_expired")
        return Outcome(target, "not_run_budget", reason)

    def _external(self, report):
        count = len(self.external)
        if not count:
            return
        order = self.external[self.cursor:] + self.external[:self.cursor]
        reason = "budget"
        for index, target in enumerate(order):
            started = self.now()
            reap_budget = max(0, REAP - report.reap_ns)
            if not self.source.ready():
                report.collector_state = "degraded"
                reason = "child_unreaped"
                break
            if (EXTERNAL - report.external_ns < READ or not reap_budget
                    or started + READ + reap_budget + STORE > report.deadline_ns):
                break
            result, cleanup = self.source.read(target, started + READ, reap_budget)
            spent = self.now() - started
            require(0 <= cleanup <= spent)
            report.reap_ns += cleanup
            report.external_ns += spent - cleanup
            record = self._outcome(target, result)
            if target.scope.operation == "read_journal":
                record.journal_sample = getattr(getattr(self.source, "adapter", None), "journal_sample", None)
                if record.reason in ("journal_stalled", "anchor_lost") or record.acquisition in (
                        "permission_denied", "disabled", "invalid_input"):
                    report.collector_state = "degraded"
            report.outcomes.append(record)
            if report.reap_ns > REAP or report.external_ns > EXTERNAL:
                report.collector_state = "degraded"
            if (record.attempt_ns is None and target.scope.operation == "read_journal"
                    and record.acquisition in ("permission_denied", "disabled", "invalid_input")):
                self.cursor = (self.cursor + 1) % count
                continue
            if record.attempt_ns is None:
                # Report this target once and leave it at the head for next cycle.
                index += 1
                break
            self.cursor = (self.cursor + 1) % count
            if not self.source.ready():
                report.collector_state = "degraded"
                reason = "child_unreaped"
                index += 1
                break
            if report.reap_ns > REAP or report.external_ns > EXTERNAL:
                index += 1
                break
        else:
            return

        report.outcomes.extend(self._skip(t, report, reason) for t in order[index:])

    def freshness(self, target, last_state, limit_ms, *, latest_ok, clock_comparable):
        """A local observation age. No assumption about database persistence."""
        prior = self.successes.get(target.key)
        end = self.now()
        comparable = (clock_comparable and prior is not None
                      and prior[3] == "verified" and end >= prior[0])
        age = (end - prior[0]) // 1_000_000 if comparable else None
        # Preserve the exact nanosecond boundary, even though display age is in ms.
        if comparable and end - prior[0] > limit_ms * 1_000_000:
            return "stale"
        return current_state(last_state, age, limit_ms, comparable=comparable, latest_ok=latest_ok)

    def _outcome(self, target, result):
        start = result["read_started_mono_ns"]
        record = Outcome(target, result["acquisition"], result["reason_code"], start, result=result)
        if start is not None:
            previous = self.attempts.get(target.key)
            if previous is not None:
                record.attempt_interval_ns = start - previous
            self.attempts[target.key] = start
        if target.scope.operation == "read_journal":
            # Event timestamps may predate the poll. They never replace
            # monotonic polling evidence or imply a current unit state.
            if result["quality"] not in ("usable", "partial") or not result["journal_checkpoint"]:
                return record
            row = {"time_quality": "verified", "observed_at": result["acquired_at"]}
            if any(r["time_quality"] != "verified" for r in result["records"]):
                row["time_quality"] = "discontinuous"
        elif result["acquisition"] == "ok":
            row = result["records"][0]
        else:
            return record
        record.time_quality = row["time_quality"]
        end = result["read_finished_mono_ns"]
        previous = self.successes.get(target.key)
        if previous is not None:
            prev_end, prev_utc, prev_clock, prev_quality = previous
            if (prev_clock != result["clock_domain"] or end < prev_end
                    or (row["observed_at"] is not None and row["observed_at"] < prev_utc)):
                record.time_quality = "discontinuous"
            if record.time_quality == prev_quality == "verified":
                record.success_interval_ns = end - prev_end
        record.success_ns = end
        self.successes[target.key] = (end, result["acquired_at"], result["clock_domain"],
                                      record.time_quality)
        return record
