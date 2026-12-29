from copy import deepcopy
import io
import json
import subprocess
import time
import unittest
from unittest.mock import Mock, patch

from sherlock_edge.adapters import Adapter
from sherlock_edge.contract import (
    MAX_INT, Rejected, decode, encode, validate_request, validate_result,
)
from sherlock_edge.linux import LinuxReader
from sherlock_edge.normalize import cpu_delta, current_state, service_state
from .cases import (
    PROPS, SUPPORTED, UNIT, Synthetic, fixtures, read_sample, replay,
    request, scope_for, synthetic_child,
)

MEM = b"MemTotal: 8 kB\nMemAvailable: 2 kB\n"
CPU = b"cpu 1 2 3 4 5 6 7 8 9 0\ncpu0 1 2 3 4 5 6 7 8 9 0\n"


class Contract(unittest.TestCase):
    def setUp(self):
        self.scope = scope_for("read_mem")
        case = fixtures()["ACL-07"]["input"]
        self.req, self.result = case["valid_request"], case["valid_result"]

    def test_fixture_replay(self):
        rows = list(replay())
        self.assertEqual(len(rows), 60)
        self.assertEqual({r["id"] for r in rows if r["status"] == "PASS"}, SUPPORTED)
        self.assertEqual([r for r in rows if r["status"] == "FAIL"], [])

    def test_v1_depth_limit(self):
        self.assertEqual(decode(b'[[[[[1]]]]]'), [[[[[1]]]]])
        for wire in (b'[[[[[[]]]]]]', b'{"a":[{"b":[{"c":[]}]}]}'):
            with self.assertRaises(Rejected):
                decode(wire)

    def test_strict_wire(self):
        for wire in (b'{"a":{"x":1,"x":2}}', b'{"a":NaN}', b'Infinity', b'1.0',
                     b'1e99', b'\xFF', b' ' * 65537, b'[' * 1100 + b']' * 1100):
            with self.subTest(wire=wire[:12]), self.assertRaises(Rejected):
                decode(wire)

    def test_shape_types_and_authorization_before_read(self):
        scope = scope_for("read_systemd")
        reader = Synthetic(PROPS)
        req = request(scope)
        for key, bad in {
            "operation": ["read_journal", "read_mem", "restart", []],
            "target_id": ["", "--help", UNIT + "\n", "x*.service", "x.service", "../abc"],
            "source_id": ["x", None], "scope_revision": ["v2"], "kind": ["adapter_result"],
            "schema_version": [True, "1", 2, None], "request_id": ["", "a/b", "a"*129],
            "clock_domain": [None, "another"], "deadline_mono_ns": [True, -1, MAX_INT+1],
            "remaining_ms": [False, 0, "1000"], "max_output_bytes": [65537, 0],
            "max_records": [False, -1, 0], "extra": [1],
        }.items():
            for value in bad:
                with self.subTest(key=key, value=value), self.assertRaises(Rejected):
                    Adapter(reader).read(scope, encode(req | {key: value}))
        for fields in ({"attributes": []}, {"attributes": ["LoadState"] * 3},
                       {"attributes": [1]}, {"attributes": ["ExecStart"]},
                       {"checkpoint_id": "extra"}, {"boot_id": False}, {"path": "x"}):
            with self.assertRaises(Rejected):
                Adapter(reader).read(scope, encode(req | {"read_scope": req["read_scope"] | fields}))
        self.assertFalse(reader.calls)

    def test_source_configuration(self):
        for targets in ([UNIT] * 2, ["bad*.service"], ["--all.service"], [""], ["x/y.service"]):
            with self.assertRaises(Rejected):
                scope_for("read_systemd", targets)
        scope_for("read_systemd", [f"test-{i}.service" for i in range(16)])
        with self.assertRaisesRegex(Rejected, "disabled"):
            validate_request(scope_for("read_mem", []), self.req)
        with self.assertRaisesRegex(Rejected, "unsupported_version"):
            validate_request(self.scope, self.req | {"schema_version": 2})

    def test_reject_inconsistent_response(self):
        row = self.result["records"][0]
        for key, bad in {
            "records": [[], [row, row], [row | {"extra": 1}], [row | {"observed_at": None}],
                        [row | {"payload_type": "cpu"}], [row | {"time_quality": []}],
                        [row | {"payload": dict(total_bytes=True, available_bytes=0)}],
                        [row | {"payload": dict(total_bytes=2, available_bytes=3)}],
                        [row | {"payload": row["payload"] | {"used_bytes": 1}}]],
            "acquisition": ["timeout", "partial", "not_run_budget", []],
            "quality": ["unknown"], "reason_code": ["read_error"],
            "schema_version": [True, 3], "target_id": ["other"], "clock_domain": ["other"],
            "acquired_at": ["2027-02-30T00:00:00.000000Z", "2027-01-01T00:00:00Z", None],
            "read_started_mono_ns": [-1, None, 10_000_001],
            "read_finished_mono_ns": [None, True, 1_000_000_001],
            "journal_checkpoint": [{}],
        }.items():
            for value in bad:
                with self.subTest(key=key, value=value), self.assertRaises(Rejected):
                    validate_result(self.scope, self.req, self.result | {key: value})
        with self.assertRaises(Rejected):
            validate_result(self.scope, self.req | {"max_output_bytes": 1}, self.result)

    def test_no_implicit_wall_clock_or_domain(self):
        req = self.scope.request(self.scope.targets[0], None, None, 1000)
        self.assertIsNone(req["clock_domain"])
        self.assertIsNone(req["deadline_mono_ns"])
        result = Adapter(Synthetic(MEM)).read(self.scope, encode(req))
        self.assertEqual(result["records"][0]["time_quality"], "unknown")
        self.assertEqual(result["clock_domain"], self.scope.clock_domain)
        self.assertNotEqual(req["request_id"], request(self.scope)["request_id"])

    def test_deadline_and_root_denials_have_no_acquisition_time(self):
        reader = Synthetic(MEM)
        with patch("os.geteuid", return_value=0):
            denied = Adapter(reader).read(self.scope, encode(request(self.scope)))
        expired = Adapter(reader).read(self.scope, encode(self.req | {"deadline_mono_ns": 0}))
        self.assertEqual(denied["acquisition"], "permission_denied")
        self.assertEqual(expired["acquisition"], "not_run_budget")
        self.assertFalse(reader.calls)
        for out in (denied, expired):
            for field in ("acquired_at", "clock_domain", "read_started_mono_ns", "read_finished_mono_ns"):
                self.assertIsNone(out[field])

    def test_after_read_error_classification(self):
        for error, code in [(PermissionError("private"), "permission_denied"),
                            (OSError("private"), "read_error"), (TimeoutError("private"), "timeout")]:
            out = read_sample("read_mem", error)[1]
            self.assertEqual(out["acquisition"], code)
            self.assertEqual(out["records"], [])
            self.assertIsNotNone(out["acquired_at"])
            self.assertNotIn("private", json.dumps(out))

    def test_late_invalid_return_and_output_cutoff(self):
        for raw, expected in [(b"unexpected", "timeout"), (Rejected("output_limit"), "output_limit")]:
            with patch("sherlock_edge.adapters.monotonic_ns", side_effect=[0, 1_000_000_001]):
                result = Adapter(Synthetic(raw)).read(self.scope, encode(self.req))
            self.assertEqual(result["acquisition"], expected)
            self.assertFalse(result["records"])

    def test_budget_uses_stricter_limit(self):
        for remaining, deadline in [(1, 10**9), (3000, 1_000_000)]:
            req = self.req | {"remaining_ms": remaining, "deadline_mono_ns": deadline}
            with patch("sherlock_edge.adapters.monotonic_ns", side_effect=[0, 1_000_001]):
                out = Adapter(Synthetic(MEM)).read(self.scope, encode(req))
            self.assertEqual(out["acquisition"], "timeout")
            self.assertEqual(out["records"], [])


class LinuxObservations(unittest.TestCase):
    def test_fixed_paths_and_inclusive_raw_cap(self):
        reader = LinuxReader()
        for op, raw, name in [("read_cpu", CPU, "/proc/stat"), ("read_mem", MEM, "/proc/meminfo")]:
            with patch("builtins.open", return_value=io.BytesIO(raw)) as opened:
                result = Adapter(reader).read(scope_for(op), encode(request(scope_for(op))))
                self.assertEqual(result["acquisition"], "ok")
                opened.assert_called_once_with(name, "rb", buffering=0)
            with patch("builtins.open", return_value=io.BytesIO(raw)):
                self.assertEqual(reader.read(op, "", len(raw), time.monotonic_ns()+10**9), raw)
            with patch("builtins.open", return_value=io.BytesIO(raw)), self.assertRaisesRegex(
                    Rejected, "output_limit"):
                reader.read(op, "", len(raw)-1, time.monotonic_ns()+10**9)

    def test_bad_proc_and_properties(self):
        for op, raws in {
            "read_mem": [MEM + MEM, MEM.replace(b"kB", b"MB"), MEM.replace(b"2", b"-2")],
            "read_cpu": [b"", b"cpu 1 2", CPU + CPU, CPU.splitlines()[0],
                         CPU + b"cpu1", CPU + b"cpu1 1 2 3 4 5 6 7 unknown",
                         CPU.replace(b"1 2", b"9223372036854775807 2"), CPU.replace(b"1 ", b"-1 ")],
            "read_systemd": [PROPS + PROPS, PROPS + b"Other=bad", b"\xff", b"LoadState=loaded\n",
                             PROPS.replace(b"running", b"running;exec")],
        }.items():
            for raw in raws:
                with self.subTest(op=op, raw=raw):
                    out = read_sample(op, raw)[1]
                    self.assertEqual((out["acquisition"], out["records"]), ("invalid_input", []))

    def test_cpu_baselines_and_floor(self):
        first = read_sample("read_cpu", CPU)
        second = read_sample("read_cpu", CPU.replace(b"4 5", b"6 5").replace(b"7 8", b"7 9"))
        self.assertEqual(cpu_delta(*second, previous=first)["non_idle_bp"], 3333)
        for key, value in [("source_id", "x"), ("target_id", "x"), ("scope_revision", "x"),
                           ("read_scope", {"boot_id": None}), ("read_scope", {"boot_id": "other"})]:
            old = (first[0] | {key: value}, first[1])
            self.assertIsNone(cpu_delta(*second, previous=old)["non_idle_bp"])
        bad = deepcopy(second)
        bad[1]["records"][0]["observed_at"] = "2000-01-01T00:00:00.000000Z"
        self.assertEqual(cpu_delta(*bad, previous=first)["reason"], "clock_discontinuous")

    def test_clock_step_between_sequential_reads(self):
        times = [f"2027-01-01T00:00:00.00000{i}Z" for i in (1, 8, 2, 3)]
        with patch("sherlock_edge.adapters._now", side_effect=times):
            first = read_sample("read_cpu", CPU)
            second = read_sample("read_cpu", CPU.replace(b"1 2", b"2 2"))
        value = cpu_delta(*second, previous=first)
        self.assertEqual(value["quality"], "baseline_required")
        self.assertEqual(value["reason"], "clock_discontinuous")
        self.assertIsNone(value["non_idle_bp"])

    def test_unknown_service_and_freshness_priority(self):
        for raw in (PROPS.replace(b"running", b"exited"), PROPS.replace(b"active", b"inactive")):
            self.assertEqual(service_state(read_sample("read_systemd", raw)[1]), "unknown")
        self.assertEqual(current_state("normal", 91, 90, comparable=False, latest_ok=False), "unknown")
        self.assertEqual(current_state("normal", 91, 90, comparable=True, latest_ok=False), "stale")

    def test_timeout_kills_and_reaps(self):
        scope = scope_for("read_systemd")
        req = request(scope) | {"remaining_ms": 100}
        with synthetic_child("import time\ntime.sleep(10)") as children:
            result = Adapter().read(scope, encode(req))
        self.assertEqual(result["acquisition"], "timeout")
        self.assertEqual(result["records"], [])
        self.assertIsNotNone(children[0].returncode)

    def test_pending_child_blocks_following_attempt(self):
        scope = scope_for("read_systemd")
        reader = LinuxReader()
        reader.pending = Mock()
        reader.pending.poll.return_value = None
        with patch.object(subprocess, "Popen") as spawn:
            result = Adapter(reader).read(scope, encode(request(scope)))
            self.assertEqual(result["acquisition"], "disabled")
            spawn.assert_not_called()
