"""Replay the implemented fixture IDs. Emit input, expectation and measured output."""

from contextlib import contextmanager
from copy import deepcopy
import json
from pathlib import Path
import re
import subprocess
import sys
import time
from unittest.mock import patch

from sherlock_edge.adapters import Adapter
from sherlock_edge.contract import (
    ATTRIBUTES, Rejected, Scope, decode, encode, validate_result,
)
from sherlock_edge.linux import LinuxReader
from sherlock_edge.normalize import cpu_delta, current_state, memory_estimate, service_state, service_view


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
UNIT = "example-alpha.service"
PROPS = b"LoadState=loaded\nActiveState=active\nSubState=running\n"
SUPPORTED = {
    *(f"OB-{i:02d}" for i in range(1, 10)), "TM-01", "TM-07", *(f"SC-{i:02d}" for i in range(1, 8)),
    "ACL-01", "ACL-02", "ACL-03", "ACL-07",
}
STORAGE_CASES = {"DB-02", "DB-03", "DB-04", "DB-05", "DB-06", "DB-08", "DB-09", "DB-10", "DB-12"}
JOURNAL_CASES = {*(f"JR-{i:02d}" for i in range(1, 11)), "ACL-05", "SC-08", "DB-01", "DB-07", "DB-11"}
SUPPORTED.update(STORAGE_CASES | JOURNAL_CASES)
DEFERRED = {
    "TM": "events, recovery or runtime state", "SC": "collector scheduling and supervision",
    "JR": "journal", "DB": "storage", "PF": "performance evaluation",
    "ACL-04": "CLI and storage", "ACL-05": "journal", "ACL-06": "analysis and storage",
}


def fixtures():
    seen = {}
    for path in sorted(FIXTURES.glob("*.json")):
        data = json.loads(path.read_bytes())  # PF inputs include fractional rates.
        if data["fixture_version"] != 1 or data["type"] != "synthetic":
            raise ValueError(path.name)
        for case in data["cases"]:
            name = case["id"]
            if name in seen or not case["input"] or not case["expect"]:
                raise ValueError(name)
            seen[name] = case
    index = (FIXTURES / "CASE-INDEX.md").read_text(encoding="utf-8")
    ids = re.findall(r"^\| ([A-Z]+-[0-9]+) \|", index, re.M)
    if len(seen) != 60 or sorted(ids) != sorted(seen) or not SUPPORTED <= seen.keys():
        raise ValueError("fixture index mismatch")
    return seen


def scope_for(op, targets=None):
    if targets is None:
        targets = [UNIT] if op == "read_systemd" else ["machine-demo"]
    return Scope(op, "memory-demo" if op == "read_mem" else "source-demo",
                 tuple(targets), "scope-demo-1", "clock-demo-a")


def request(scope, boot="boot-demo-a"):
    return scope.request(scope.targets[0], boot, time.monotonic_ns() + 3_000_000_000, 3000)


class Synthetic:
    def __init__(self, output):
        self.output = output
        self.calls = []

    def ready(self):
        return True

    def read(self, op, target, limit, deadline):
        self.calls.append((op, target))
        if isinstance(self.output, Exception):
            raise self.output
        return self.output


def read_sample(op, raw, boot="boot-demo-a"):
    scope = scope_for(op)
    req = request(scope, boot)
    result = Adapter(Synthetic(raw)).read(scope, encode(req))
    validate_result(scope, req, decode(encode(result)))
    return req, result


def cpu(data):
    prior = None
    for i, line in enumerate(data["counter_lines"]):
        cpus = data["cpu_sets"][i] if "cpu_sets" in data else data.get("cpu_set", [0])
        sample = line + "\n" + "".join(f"cpu{n} 0 0 0 0 0 0 0 0\n" for n in cpus)
        pair = read_sample("read_cpu", sample.encode(), data.get("boot_id", "boot-demo-a"))
        result = cpu_delta(*pair, previous=prior)
        prior = pair
    return result


def memory(text):
    return memory_estimate(read_sample("read_mem", text.encode())[1])


@contextmanager
def synthetic_child(script, *args):
    """Substitute the executable only. Exercise real pipes, exit, kill and wait."""
    spawn = subprocess.Popen
    children = []

    def launch(argv, **kw):
        if argv[:5] != ["/usr/bin/systemctl", "--system", "--no-pager", "--no-ask-password", "show"]:
            raise AssertionError("unexpected command")
        if argv[5:] != [*("--property=" + p for p in ATTRIBUTES["read_systemd"]), "--", UNIT]:
            raise AssertionError("unexpected arguments")
        child = spawn([sys.executable, "-I", "-B", "-c", script, *map(str, args)], **kw)
        children.append(child)
        return child

    with patch("sherlock_edge.linux.subprocess.Popen", launch):
        yield children


def external(data):
    reader = LinuxReader()
    scope = scope_for("read_systemd")
    adapter = Adapter(reader)
    statuses, counts, reaped = [], [], []
    for variant in data["variants"]:
        req = request(scope)
        req["max_output_bytes"] = data["max_output_bytes"]
        with synthetic_child(
            "import sys\n"
            "sys.stdout.buffer.write(b'LoadState=loaded\\nActiveState=active\\nSubState=running'"
            ".ljust(int(sys.argv[1])-1)+b'\\n')\n"
            "sys.stderr.buffer.write(b'x'*int(sys.argv[2]))",
            variant["stdout_bytes"], variant["stderr_bytes"],
        ) as children:
            result = adapter.read(scope, encode(req))
            statuses.append(result["acquisition"])
            counts.append(reader.accumulated)
            reaped.append(len(children) == 1 and children[0].returncode is not None)
    return dict(acquisitions=statuses, second_max_accumulated_bytes=counts[1],
                second_child_reaped=reaped[1])


def validation(func, *args):
    try:
        func(*args)
    except Rejected:
        return "rejected"
    return "accepted"


def policy(case, data):
    reader = Synthetic(PROPS)
    adapter = Adapter(reader)
    with patch("sqlite3.connect") as database, patch("builtins.open") as files, \
            patch("subprocess.Popen") as processes:
        if case == "ACL-07":
            scope = scope_for("read_mem")
            req = data["valid_request"]
            valid = data["valid_result"]
            verdict = validation(validate_result, scope, req, valid)
            invalid = []
            for change in data["invalid_variants"]:
                obj = deepcopy(valid)
                if "remove_result_key" in change:
                    del obj[change["remove_result_key"]]
                elif "replace_result_request_id" in change:
                    obj["request_id"] = change["replace_result_request_id"]
                else:
                    obj[change["add_unrecognized_result_key"]] = True
                invalid.append(validation(validate_result, scope, req, obj))
            result = dict(valid=verdict, invalid_variants=invalid,
                          writes_from_adapter=files.call_count + database.call_count)
        elif case == "ACL-03":
            scope = scope_for("read_mem")
            verdicts = [validation(adapter.read, scope, encode(request(scope) | patch_data))
                        for patch_data in data["variants"]]
            result = dict(validation=unanimous(verdicts), adapter_calls=len(reader.calls),
                          database_writes=database.call_count)
        else:
            scope = scope_for(data["operation"], data["allowed_targets"])
            req = request(scope)
            if case == "ACL-01":
                req.update(schema_version=data["schema_version"], target_id=data["target"])
                req["read_scope"]["attributes"] = data["attributes"]
                with patch("os.geteuid", return_value=data["effective_uid"]):
                    response = adapter.read(scope, encode(req))
                result = dict(read_invocations=len(reader.calls),
                              mutation_invocations=database.call_count + files.call_count,
                              validation="accepted" if response["acquisition"] == "ok" else "rejected")
            else:
                calls, verdicts = [], []
                for target in data["variants"]:
                    before = len(reader.calls)
                    verdicts.append(validation(adapter.read, scope, encode(req | {"target_id": target})))
                    calls.append(len(reader.calls) - before)
                result = dict(validation=unanimous(verdicts), read_invocations_by_variant=calls)
        if processes.called or files.called or database.called:
            raise AssertionError("unapproved side effect")
        return result


def unanimous(items):
    if not items or any(item != items[0] for item in items):
        raise AssertionError(items)
    return items[0]


def run(case, data):
    if case == "TM-07":
        from .test_tm07 import fixture_case
        return fixture_case(data)
    if case in JOURNAL_CASES:
        from .test_journal import fixture_case
        return fixture_case(case, data)

    if case == "DB-09":
        from .test_cli import fixture_case
        return fixture_case(data)

    if case in STORAGE_CASES:
        from .test_storage import fixture_case
        return fixture_case(case, data)
    if case in {"OB-01", "OB-02", "OB-03"}:
        return cpu(data)
    if case == "OB-04":
        return dict(all_variants=[cpu(v) for v in data["variants"]])
    if case in {"OB-05", "OB-06"}:
        return memory(data["meminfo"])
    if case == "OB-07":
        return dict(all_variants=[memory("\n".join(v)) for v in data["variants"]])
    if case == "OB-08":
        states = []
        scope = scope_for("read_systemd", [data["target_id"]])
        for values in data["results"]:
            raw = "".join(f"{k}={v}\n" for k, v in zip(data["properties"], values, strict=True))
            response = Adapter(Synthetic(raw.encode())).read(scope, encode(request(scope)))
            if response["acquisition"] != "ok":
                raise AssertionError(response)
            states.append(service_state(response))
        return dict(observed_states=states)
    if case == "OB-09":
        scope = scope_for("read_systemd", [data["target_id"]])
        with synthetic_child("import sys\nsys.exit(int(sys.argv[1]))", data["exit_code"]):
            response = Adapter().read(scope, encode(request(scope)))
        confirmed = data["last_confirmed_state"]
        # PHASE-0-REPORT fixes a comparable, still-fresh previous sample.
        view = service_view(response, confirmed, data["last_confirmed_age_ms"], 90000,
                            comparable=True)
        return dict(acquisition=response["acquisition"], observed_state=view["observed_state"],
                    last_confirmed_unchanged=view["last_confirmed"] == confirmed)
    if case == "TM-01":
        return dict(observed_states=[
            current_state(data["last_confirmed_state"], age, data["freshness_limit_ms"],
                          comparable=data["clock_comparable"], latest_ok=True)
            for age in data["ages_ms"]
        ])
    if case in {"SC-01", "SC-02", "SC-03", "SC-05", "SC-06"}:
        from .test_cycle import schedule_case
        return schedule_case(case, data)
    if case == "SC-04":
        return external(data)
    if case == "SC-07":
        with patch("subprocess.Popen") as start:
            targets = [f"u-{i}.service" for i in range(data["allowed_systemd_targets"])]
            try:
                scope_for("read_systemd", targets)
            except Rejected as exc:
                return dict(result=exc.code, commands_started=start.call_count)
            raise AssertionError("oversized allowlist")
    return policy(case, data)


def compare(actual, expected):
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return all(k in actual and compare(actual[k], v) for k, v in expected.items())
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(map(compare, actual, expected))
    return actual == expected


def replay():
    for name, case in sorted(fixtures().items()):
        entry = dict(id=name, input=case["input"], expect=case["expect"], actual=None)
        if name not in SUPPORTED:
            entry.update(status="BLOCKED", reason=DEFERRED.get(name) or DEFERRED[name.split("-")[0]])
        else:
            try:
                actual = run(name, case["input"])
                expected = case["expect"]
                if "all_variants" in expected and name != "JR-07":
                    expected = {"all_variants": [expected["all_variants"]] * len(case["input"]["variants"])}
                entry.update(actual=actual, status="PASS" if compare(actual, expected) else "FAIL")
            except Exception as exc:
                entry.update(status="FAIL", error=type(exc).__name__)
        yield entry


if __name__ == "__main__":
    results = list(replay())
    print(json.dumps(results, ensure_ascii=False, indent=2))
    sys.exit(int(any(r["status"] == "FAIL" for r in results)))
