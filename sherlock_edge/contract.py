"""Strict v1 wire format for direct and journal reads in EVENT-SCHEMA §6."""

from dataclasses import dataclass
from datetime import datetime
import json
import re
from uuid import uuid4

from .journal_helper import HEX, UNIT, cursor_valid


MAX_INT = 2**63 - 1
MAX_BYTES = 65536
ATTRIBUTES = {
    "read_cpu": ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"),
    "read_mem": ("MemTotal", "MemAvailable"),
    "read_systemd": ("LoadState", "ActiveState", "SubState"),
    "read_journal": ("cursor", "boot_id", "observed_at", "unit", "priority", "message_id"),
}
PAYLOAD_TYPES = {"read_cpu": "cpu", "read_mem": "memory", "read_systemd": "systemd",
                 "read_journal": "journal"}
IDENTITY = ("request_id", "source_id", "target_id", "scope_revision")
REQUEST_KEYS = {
    *IDENTITY, "schema_version", "kind", "operation", "read_scope", "clock_domain",
    "deadline_mono_ns", "remaining_ms", "max_output_bytes", "max_records",
}
RESULT_KEYS = {
    *IDENTITY, "schema_version", "kind", "acquired_at", "clock_domain",
    "read_started_mono_ns", "read_finished_mono_ns", "acquisition", "quality",
    "reason_code", "records", "journal_checkpoint",
}
NOT_STARTED = {"not_run_budget", "not_run_overrun", "disabled", "unsupported_version"}
ERRORS = {"read_error", "permission_denied", "timeout", "output_limit", "invalid_input"}
EXTERNAL_OPS = {"read_systemd", "read_journal"}
STATE_FIELDS = ("load_state", "active_state", "sub_state")


class Rejected(ValueError):
    """A safe classification, never the original input."""

    def __init__(self, code="invalid_input"):
        self.code = code
        super().__init__(code)


def require(condition):
    if not condition:
        raise Rejected()


def integer(value, low=0, high=MAX_INT):
    require(type(value) is int and low <= value <= high)
    return value


def identifier(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value))


def fields(obj, keys):
    require(type(obj) is dict and obj.keys() == set(keys))


def utc(value):
    require(isinstance(value, str) and re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z", value))
    try:
        datetime.fromisoformat(value)
    except ValueError:
        raise Rejected() from None


def _unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result)
        result[key] = value
    return result


def _reject_number(_):
    raise Rejected()


def _check_depth(value, remaining=5):
    # Deepest v1 path: response -> records -> row -> payload -> counters.
    # Interpreter-specific recursion limits are not part of the wire format.
    if isinstance(value, (dict, list)):
        require(remaining > 0)
        for child in value.values() if isinstance(value, dict) else value:
            _check_depth(child, remaining - 1)


def decode(wire):
    """Read bytes before converting to dict so duplicate keys cannot disappear."""
    require(type(wire) is bytes and len(wire) <= MAX_BYTES)
    try:
        data = json.loads(wire.decode("utf-8"), object_pairs_hook=_unique,
                          parse_constant=_reject_number, parse_float=_reject_number)
        _check_depth(data)
        return data
    except (ValueError, RecursionError):
        raise Rejected() from None


def encode(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode("utf-8")


@dataclass(frozen=True)
class Scope:
    """Trusted configuration. Never derive the allowlist from the request."""

    operation: str
    source_id: str
    targets: tuple[str, ...]
    revision: str
    clock_domain: str

    def __post_init__(self):
        require(isinstance(self.operation, str) and self.operation in ATTRIBUTES)
        for value in (self.source_id, self.revision, self.clock_domain):
            identifier(value)
        require(type(self.targets) is tuple and len(self.targets) <= 16)
        for target in self.targets:
            identifier(target)
            if self.operation == "read_systemd":
                require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*\.service", target))
        require(len(set(self.targets)) == len(self.targets))
        if self.operation != "read_systemd":
            require(len(self.targets) <= 1)

    def request(self, target, boot_id, deadline_mono_ns, remaining_ms, checkpoint_id=None):
        data = dict(
            schema_version=1, kind="adapter_request", request_id=uuid4().hex,
            source_id=self.source_id, target_id=target, scope_revision=self.revision,
            operation=self.operation,
            clock_domain=self.clock_domain if deadline_mono_ns is not None else None,
            read_scope=dict(attributes=list(ATTRIBUTES[self.operation]),
                            boot_id=boot_id, checkpoint_id=checkpoint_id),
            deadline_mono_ns=deadline_mono_ns, remaining_ms=remaining_ms,
            max_output_bytes=MAX_BYTES, max_records=32 if self.operation == "read_journal" else 1,
        )
        validate_request(self, data)
        return data


def _header(obj, keys, kind):
    fields(obj, keys)
    if integer(obj["schema_version"]) != 1:
        raise Rejected("unsupported_version")
    require(obj["kind"] == kind)
    for key in IDENTITY:
        identifier(obj[key])


def validate_request(scope, req):
    _header(req, REQUEST_KEYS, "adapter_request")
    require(req["operation"] == scope.operation and req["source_id"] == scope.source_id)
    require(req["scope_revision"] == scope.revision)
    if not scope.targets:
        raise Rejected("disabled")
    if req["target_id"] not in scope.targets:
        raise Rejected("permission_denied")
    read = req["read_scope"]
    fields(read, {"attributes", "boot_id", "checkpoint_id"})
    journal = scope.operation == "read_journal"
    if journal:
        if read["boot_id"] is not None:
            require(isinstance(read["boot_id"], str) and HEX.fullmatch(read["boot_id"].replace("-", "")))
        if read["checkpoint_id"] is not None:
            identifier(read["checkpoint_id"])
    else:
        require(read["checkpoint_id"] is None)
    if read["boot_id"] is not None:
        identifier(read["boot_id"])
    attrs = read["attributes"]
    require(type(attrs) is list and all(isinstance(a, str) for a in attrs))
    require(sorted(attrs) == sorted(ATTRIBUTES[scope.operation]))
    if req["clock_domain"] is None:
        require(req["deadline_mono_ns"] is None)
    else:
        require(req["clock_domain"] == scope.clock_domain)
        integer(req["deadline_mono_ns"])
    integer(req["remaining_ms"], 1)
    integer(req["max_output_bytes"], 1, MAX_BYTES)
    integer(req["max_records"], 1, 32 if journal else MAX_INT)


def validate_payload(kind, data):
    if kind == "cpu":
        fields(data, {"counters", "cpu_set"})
        counters, cpus = data["counters"], data["cpu_set"]
        require(type(counters) is list and len(counters) == 8)
        integer(sum(integer(c) for c in counters))
        require(type(cpus) is list and cpus)
        require(cpus == sorted({integer(n) for n in cpus}))
    elif kind == "memory":
        fields(data, {"total_bytes", "available_bytes"})
        require(integer(data["available_bytes"]) <= integer(data["total_bytes"], 1))
    elif kind == "journal":
        fields(data, {"cursor", "boot_id", "unit", "priority", "message_id"})
        require(cursor_valid(data["cursor"]))
        require(isinstance(data["boot_id"], str) and HEX.fullmatch(data["boot_id"].replace("-", "")))
        require(isinstance(data["unit"], str) and UNIT.fullmatch(data["unit"]))
        integer(data["priority"], 0, 7)
        message_id = data["message_id"]
        require(message_id is None or (isinstance(message_id, str) and HEX.fullmatch(message_id)))
    else:
        require(kind == "systemd")
        fields(data, STATE_FIELDS)
        for state in data.values():
            require(isinstance(state, str) and re.fullmatch(r"[a-z][a-z0-9-]{0,63}", state))


def read_budget_ns(req):
    cap_ms = 3000 if req["operation"] in EXTERNAL_OPS else 1000
    return min(cap_ms, req["remaining_ms"]) * 1_000_000


def validate_result(scope, req, result):
    validate_request(scope, req)
    _header(result, RESULT_KEYS, "adapter_result")
    require(all(req[k] == result[k] for k in IDENTITY))
    rows, status = result["records"], result["acquisition"]
    require(type(rows) is list and len(rows) <= req["max_records"])
    require(isinstance(status, str) and status in NOT_STARTED | ERRORS | {"ok"})
    start, end = result["read_started_mono_ns"], result["read_finished_mono_ns"]
    if start is None:
        require(status in NOT_STARTED | {"invalid_input", "permission_denied"})
        require(end is None and result["acquired_at"] is None and result["clock_domain"] is None)
    else:
        require(status not in NOT_STARTED and result["clock_domain"] == scope.clock_domain)
        utc(result["acquired_at"])
        integer(start)
        if end is None:
            require(status in {"timeout", "read_error", "output_limit"})
        else:
            integer(end, start)
    if scope.operation == "read_journal":
        validate_journal_result(req, result)
        return
    require(result["journal_checkpoint"] is None)
    if status != "ok":
        require(not rows and result["quality"] == "unknown" and result["reason_code"] == status)
        return

    require(end - start <= read_budget_ns(req))
    if req["deadline_mono_ns"] is not None:
        require(start < req["deadline_mono_ns"] and end <= req["deadline_mono_ns"])
    require(result["quality"] == "usable" and result["reason_code"] is None and len(rows) == 1)
    validate_row(scope, req, result, rows[0])
    require(len(encode(result)) <= req["max_output_bytes"])


def validate_row(scope, req, result, row):
    fields(row, {"payload_type", "observed_at", "time_quality", "payload"})
    require(row["payload_type"] == PAYLOAD_TYPES[scope.operation])
    require(row["time_quality"] in ("verified", "unknown", "discontinuous"))
    if row["observed_at"] is None:
        require(row["time_quality"] == "unknown")
    else:
        utc(row["observed_at"])
    if req["read_scope"]["boot_id"] is None:
        require(row["time_quality"] != "verified")
    if row["time_quality"] == "verified":
        require(row["observed_at"] <= result["acquired_at"])
    validate_payload(row["payload_type"], row["payload"])


def validate_journal_result(req, result):
    status, quality, reason = (result[k] for k in ("acquisition", "quality", "reason_code"))
    checkpoint, rows = result["journal_checkpoint"], result["records"]
    if status == "ok":
        require(reason is None and quality in ("usable", "baseline_required"))
        if quality == "baseline_required":
            require(not rows and type(checkpoint) is dict and checkpoint.get("continuity") == "gap")
    elif status == "output_limit" and quality == "partial":
        require(reason == status and rows and checkpoint is not None)
    else:
        expected = {"read_error": {"read_error", "anchor_lost"},
                    "output_limit": {"output_limit", "journal_stalled"},
                    "invalid_input": {"invalid_input", "journal_stalled"},
                    "disabled": {"disabled", "journal_stalled"}}
        require(not rows and checkpoint is None and quality == "unknown"
                and reason in expected.get(status, {status}))
        return
    start, end = result["read_started_mono_ns"], result["read_finished_mono_ns"]
    require(end is not None and end - start <= read_budget_ns(req))
    if req["deadline_mono_ns"] is not None:
        require(start < req["deadline_mono_ns"] and end <= req["deadline_mono_ns"])
    if checkpoint is not None:
        fields(checkpoint, {"stream_id", "prior_checkpoint_id", "candidate_cursor", "continuity"})
        identifier(checkpoint["stream_id"])
        require(checkpoint["prior_checkpoint_id"] == req["read_scope"]["checkpoint_id"])
        require(cursor_valid(checkpoint["candidate_cursor"]))
        require(checkpoint["continuity"] in ("continuous", "gap"))
    require(not rows or checkpoint is not None)
    for row in rows:
        validate_row_for_journal(req, result, row)
    require(len(encode(result)) <= req["max_output_bytes"])


def validate_row_for_journal(req, result, row):
    fields(row, {"payload_type", "observed_at", "time_quality", "payload"})
    require(row["payload_type"] == "journal")
    utc(row["observed_at"])
    require(row["time_quality"] in ("verified", "discontinuous", "unknown"))
    if row["time_quality"] == "verified":
        require(row["observed_at"] <= result["acquired_at"])
    validate_payload("journal", row["payload"])
    require(row["payload"]["boot_id"] == req["read_scope"]["boot_id"])
