import unittest
from unittest.mock import patch

from sherlock_edge.cycle import (
    Scheduler, Target, SECOND, PERIOD, LOCAL, EXTERNAL, REAP, STORE, CYCLE,
)
from sherlock_edge.contract import Rejected, Scope
from .cases import fixtures, scope_for

MS = 1_000_000
UTC = "2027-01-01T00:00:09.000000Z"


class Clock:
    ns = 0

    def __call__(self):
        return self.ns


class Input:
    def __init__(self, clock, reads):
        self.clock = clock
        self.reads = iter(reads)
        self.calls = []
        self.reaped = True

    def ready(self):
        return self.reaped

    def read(self, target, deadline, remaining_reap):
        start = self.clock()
        self.calls.append((target.name, start, deadline, remaining_reap))
        ms, cleanup, state, self.reaped, utc = next(self.reads)
        self.clock.ns += (ms + cleanup) * MS
        return dict(acquisition=state, reason_code=None if state == "ok" else state,
                    read_started_mono_ns=start, read_finished_mono_ns=self.clock() if self.reaped else None,
                    acquired_at=utc, clock_domain=target.scope.clock_domain,
                    records=[dict(time_quality="verified", observed_at=utc)] if state == "ok" else []), cleanup * MS


def systemd(names):
    scope = scope_for("read_systemd", names)
    return [Target(scope, n) for n in names]


def timed(ms, cleanup=0, status="timeout", reaped=True, utc=UTC):
    return ms, cleanup, status, reaped, utc


def schedule_case(name, data):
    clk = Clock()
    if name == "SC-01":
        source = Input(clk, [])
        sched = Scheduler([], 0, source, clk)
        one = sched.step()
        clk.ns = sched.next_ns
        two = sched.step()
        # Guard remains held for the entire read and store path.
        with patch.object(source, "ready") as ready:
            if not sched._lock.acquire(blocking=False):
                raise AssertionError("unexpected concurrent work")
            try:
                try:
                    sched.step()
                except RuntimeError:
                    pass
                else:
                    raise AssertionError("concurrent cycle admitted")
            finally:
                sched._lock.release()
            ready.assert_not_called()
        assert one.deadline_ns == data["first_deadline_mono_ms"] * MS
        assert two.planned_ns == data["cycle_seconds"] * SECOND
        assert dict(cpu_mem=LOCAL//MS, external=EXTERNAL//MS, reap=REAP//MS,
                    storage_and_status=STORE//MS) == data["sub_budget_ms"]
        return dict(total_sub_budget_ms=(LOCAL+EXTERNAL+REAP+STORE)//MS,
                    second_cycle_start_mono_ms=two.planned_ns//MS, max_concurrent_children=1)
    if name == "SC-02":
        targets = systemd(data["targets"])
        reads = [timed(data["read_ms"], data["total_cleanup_ms_per_cycle"]//2)] * (2*data["cycles"]+2)
        src = Input(clk, reads)
        task = Scheduler(targets, 0, src, clk)
        cycles = []
        for i in range(data["cycles"]+1):
            clk.ns = PERIOD*i
            cycles.append(task.step())
        active = [[o for o in b.outcomes if o.attempt_ns is not None] for b in cycles]
        waits = {o.acquisition for b in cycles for o in b.outcomes if o.attempt_ns is None}
        statuses = {o.acquisition for row in active for o in row}
        return dict(attempt_pairs=[[o.target.name for o in row] for row in active[:-1]],
                    each_attempt=statuses.pop() if len(statuses)==1 else None,
                    remaining_targets_in_each_cycle=waits.pop() if len(waits)==1 else None,
                    next_cycle_first=active[-1][0].target.name,
                    per_source_attempt_spacing_seconds=active[-1][0].attempt_interval_ns//SECOND,
                    guaranteed_success_spacing_seconds=active[-1][0].success_interval_ns)
    if name == "SC-03":
        targets = systemd(data["targets"])
        spent = data["first_cancelled_at_ms"] + data["extra_external_budget_spent_ms"]
        src = Input(clk, [timed(spent)])
        task = Scheduler(targets, 0, src, clk)
        batch = task.step()
        return dict(zip(("first","second","third"), (o.acquisition for o in batch.outcomes))) | {
            "next_cycle_first": task.external[task.cursor].name}
    if name == "SC-05":
        target = systemd(["example-alpha.service"])
        src = Input(clk, [timed(data["previous_cycle_return_ms"])])
        task = Scheduler(target, data["cycle_started_ms"]*MS, src, clk)
        task.step()
        gap = task.step()
        assert task.step() is None and len(src.calls)==1
        return dict(missed_cycle_starts_ms=[n//MS for n in gap.missed_starts],
                    missed_acquisition=gap.outcomes[0].acquisition, next_cycle_start_ms=task.next_ns//MS,
                    max_simultaneous_cycles=1)
    if name == "SC-06":
        targets = systemd([f"test-{i}.service" for i in range(data["other_allowed_targets"]+1)])
        src = Input(clk, [timed(data["read_ms"],data["child_reap_budget_ms"],reaped=data["child_reaped"])])
        task = Scheduler(targets,0,src,clk)
        report = task.step()
        clk.ns = PERIOD
        blocked = task.step()
        assert all(r.reason=="child_unreaped" for r in blocked.outcomes)
        return dict(collector_state=report.collector_state, subsequent_children_started=len(src.calls)-1,
                    hard_realtime_guarantee=False)
    raise AssertionError(name)


class Cycles(unittest.TestCase):
    def test_schedule_fixtures(self):
        for name in ("SC-01","SC-02","SC-03","SC-05","SC-06"):
            data = fixtures()[name]
            with self.subTest(name=name):
                self.assertEqual(schedule_case(name,data["input"]),data["expect"])

    def test_cumulative_reap_and_storage_fence(self):
        clk = Clock()
        src = Input(clk, [timed(500, 400), timed(500, 600), timed(3000,0,"ok"), timed(3000,0,"ok")])
        targets = systemd([f"demo-{i}.service" for i in range(3)])
        deadlines = []
        def store(report, deadline):
            self.assertEqual(report.reap_ns, REAP)
            deadlines.append(deadline-clk())
            clk.ns = deadline
        sched = Scheduler(targets, 0, src, clk, store)
        result = sched.step()
        self.assertEqual([x.acquisition for x in result.outcomes], ["timeout","timeout","not_run_budget"])
        self.assertEqual(result.storage, "mock_ok")
        self.assertEqual(deadlines, [STORE])
        self.assertEqual([x[3] for x in src.calls], [REAP,600*MS])
        clk.ns = PERIOD
        sched.store = None
        sched.step()
        self.assertEqual(src.calls[2][0], targets[2].name)

    def test_local_shared_budget_and_mock_timeout(self):
        clk = Clock()
        src = Input(clk, [timed(1000,0,"ok")])
        targets = [Target(scope_for(op), "machine-demo") for op in ("read_cpu","read_mem")]
        def store(report, deadline):
            clk.ns = deadline+1
        report = Scheduler(targets, 0, src, clk, store).step()
        self.assertEqual([r.acquisition for r in report.outcomes],["ok","not_run_budget"])
        self.assertEqual((report.storage,report.collector_state),("mock_timeout","degraded"))
        self.assertEqual(src.calls[0][2], LOCAL)

    def test_success_intervals_and_utc_reversal(self):
        clk = Clock()
        target, = systemd(["demo.service"])
        src = Input(clk, [timed(1,0,"ok"),timed(0),timed(2,0,"ok"),
                          timed(0,0,"ok",utc="2027-01-01T00:00:08.000000Z")])
        sched = Scheduler([target],0,src,clk)
        first = sched.step().outcomes[0]
        self.assertIsNone(first.attempt_interval_ns)
        self.assertIsNone(first.success_interval_ns)
        clk.ns = first.success_ns + 10*MS
        self.assertEqual(sched.freshness(target,"normal",10,latest_ok=True,clock_comparable=True),"normal")
        clk.ns += 1
        self.assertEqual(sched.freshness(target,"normal",10,latest_ok=False,clock_comparable=True),"stale")
        clk.ns = PERIOD
        self.assertIsNone(sched.step().outcomes[0].success_interval_ns)
        clk.ns = 2*PERIOD
        sample = sched.step().outcomes[0]
        self.assertEqual(sample.attempt_interval_ns,PERIOD)
        self.assertEqual(sample.success_interval_ns,2*PERIOD+MS)
        clk.ns = 3*PERIOD
        reversed_utc = sched.step().outcomes[0]
        self.assertEqual(reversed_utc.time_quality,"discontinuous")
        self.assertIsNone(reversed_utc.success_interval_ns)
        self.assertEqual(sched.freshness(target,"normal",10,latest_ok=True,clock_comparable=True),"unknown")

    def test_overrun_and_global_target_bound(self):
        clk = Clock()
        src = Input(clk, [timed(11000)])
        targets = systemd(["demo-a.service","demo-b.service"])
        sched = Scheduler(targets,0,src,clk)
        result = sched.step()
        self.assertEqual([r.acquisition for r in result.outcomes],["timeout","not_run_overrun"])
        self.assertIsNone(sched.step())
        others = systemd([f"demo-{i}.service" for i in range(16)])
        with self.assertRaises(Rejected):
            Scheduler([*others,*targets],0,src,clk)

    def test_local_stall_degrades_without_external_admission(self):
        clk = Clock()
        src = Input(clk, [timed(5000)])
        targets = [Target(scope_for("read_cpu"), "machine-demo"), *systemd(["demo.service"])]
        report = Scheduler(targets, 0, src, clk).step()
        self.assertEqual([r.acquisition for r in report.outcomes], ["timeout", "not_run_budget"])
        self.assertEqual(report.collector_state, "degraded")
        self.assertEqual(len(src.calls), 1)

    def test_no_catchup_after_35_second_overrun(self):
        clk = Clock()
        src = Input(clk, [timed(35000), timed(0, 0, "ok")])
        sched = Scheduler(systemd(["demo.service"]), 0, src, clk)
        sched.step()
        missed = sched.step()
        self.assertEqual(list(missed.missed_starts), [PERIOD])
        self.assertEqual(missed.outcomes[0].acquisition, "not_run_overrun")
        self.assertIsNone(sched.step())
        self.assertEqual(len(src.calls), 1)
        clk.ns = 2 * PERIOD
        self.assertEqual(sched.step().outcomes[0].acquisition, "ok")
        self.assertEqual(src.calls[1][1], 2 * PERIOD)

    def test_budget_blocked_before_late_start(self):
        clk = Clock()
        clk.ns = 4*SECOND+1
        src = Input(clk, [])
        report = Scheduler(systemd(["demo.service"]),0,src,clk).step()
        self.assertEqual(report.outcomes[0].acquisition,"not_run_budget")
        self.assertEqual(report.collector_state,"degraded")
        clk.ns = 4*SECOND
        src = Input(clk, [timed(3000,1000)])
        report = Scheduler(systemd(["demo.service"]),0,src,clk).step()
        self.assertEqual(report.outcomes[0].acquisition,"timeout")
        self.assertEqual(report.reap_ns,REAP)
