"""Bounded per-target counters for collection and review evidence."""

from dataclasses import dataclass, field


@dataclass
class TargetCoverage:
    scheduled: int = 0
    attempted: int = 0
    confirmed: int = 0
    last_confirmed_ns: int | None = None
    max_attempt_interval_ns: int | None = None
    max_confirmed_interval_ns: int | None = None
    missing: dict = field(default_factory=dict)
    journal_empty: int = 0
    journal_rows: int = 0
    journal_backlog: str = "unknown"

    def update(self, outcome, receipt, cycles):
        committed = receipt is not None and receipt.persistence == "committed"
        self.scheduled += cycles
        if outcome.attempt_ns is not None:
            self.attempted += 1
        if outcome.attempt_interval_ns is not None:
            self.max_attempt_interval_ns = max(self.max_attempt_interval_ns or 0,
                                               outcome.attempt_interval_ns)
        valid = committed and outcome.success_ns is not None and outcome.time_quality == "verified"
        journal = outcome.target.scope.operation == "read_journal"
        if valid:
            self.confirmed += 1
            if self.last_confirmed_ns is not None:
                interval = outcome.success_ns - self.last_confirmed_ns
                self.max_confirmed_interval_ns = max(self.max_confirmed_interval_ns or 0, interval)
            self.last_confirmed_ns = outcome.success_ns
        else:
            reason = (receipt.reason if receipt else "storage_not_run") or outcome.reason or "unverified"
            self.missing[reason] = self.missing.get(reason, 0) + cycles
        if journal:
            result = outcome.result
            self.journal_backlog = "unknown"
            if committed and result and result["quality"] == "partial":
                self.journal_rows += len(result["records"])
                self.journal_backlog = "at_least_one_unprocessed"
            elif committed and result and result["quality"] == "usable":
                self.journal_rows += len(result["records"])
                self.journal_empty += int(not result["records"])
                self.journal_backlog = "no_more_seen"

    def report(self, now, freshness_ns):
        age = None if self.last_confirmed_ns is None else now - self.last_confirmed_ns
        return dict(scheduled=self.scheduled, attempted=self.attempted, confirmed=self.confirmed,
                    scheduled_missing=self.scheduled - self.confirmed,
                    scheduled_missing_rate=1-self.confirmed/self.scheduled if self.scheduled else None,
                    attempted_missing=self.attempted - self.confirmed,
                    attempted_missing_rate=1-self.confirmed/self.attempted if self.attempted else None,
                    missing_reasons=dict(self.missing), max_attempt_interval_ns=self.max_attempt_interval_ns,
                    max_confirmed_interval_ns=self.max_confirmed_interval_ns,
                    age_ns=age if age is not None and age >= 0 else None,
                    freshness=("unknown" if age is None or age < 0 else
                               "stale" if age > freshness_ns else "fresh"),
                    journal_empty=self.journal_empty, journal_rows=self.journal_rows,
                    journal_backlog=self.journal_backlog)


class Coverage:
    """One instance per run and monotonic clock domain."""

    def __init__(self, targets):
        self.targets = {target.key: TargetCoverage() for target in targets}

    def update(self, batch):
        cycles = len(batch.missed_starts) or 1
        for index, outcome in enumerate(batch.outcomes):
            receipt = batch.persistence[index] if batch.persistence else None
            self.targets[outcome.target.key].update(outcome, receipt, cycles)

    def report(self, now, freshness):
        return {key: state.report(now, freshness[key]) for key, state in self.targets.items()}
