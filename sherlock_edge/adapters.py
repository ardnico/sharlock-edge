"""Synchronous, one-shot reads. This module has no scheduling or storage."""

from datetime import datetime, timezone
import os
from time import monotonic_ns

from .contract import (
    EXTERNAL_OPS, IDENTITY, MAX_INT, PAYLOAD_TYPES, Rejected, decode, encode, read_budget_ns,
    validate_payload, validate_request, validate_result,
)
from .linux import LinuxReader, parse


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


class Adapter:
    """Receive a UTF-8 request under an independently configured Scope."""

    def __init__(self, reader=None, *, journal=None):
        self.reader = LinuxReader() if reader is None else reader
        self.journal = journal
        self.journal_sample = None

    def read(self, scope, wire, *, saved=None):
        self.journal_sample = None
        req = decode(wire)
        validate_request(scope, req)
        result = dict(
            **{k: req[k] for k in IDENTITY}, kind="adapter_result", schema_version=1,
            journal_checkpoint=None, records=[], acquired_at=None, clock_domain=None,
            read_started_mono_ns=None, read_finished_mono_ns=None,
        )

        def failure(code):
            result.update(acquisition=code, quality="unknown", reason_code=code, records=[],
                          journal_checkpoint=None)
            validate_result(scope, req, result)
            return result

        op = scope.operation
        if os.geteuid() == 0:
            return failure("permission_denied")
        if op in EXTERNAL_OPS and not self.reader.ready():
            return failure("disabled")
        if op == "read_journal":
            if self.journal is None:
                return failure("disabled")
            try:
                stream = self.journal.stream(req)
            except Rejected as exc:
                return failure(exc.code)
            if (saved and saved["current_restore"] and saved["stream"] == stream
                    and saved["stalls"] >= 3):
                result.update(acquisition="disabled", quality="unknown", reason_code="journal_stalled")
                validate_result(scope, req, result)
                return result
        start = monotonic_ns()
        deadline = min(start + read_budget_ns(req), MAX_INT)
        if req["deadline_mono_ns"] is not None:
            deadline = min(deadline, req["deadline_mono_ns"])
        if deadline <= start:
            return failure("not_run_budget")

        result.update(read_started_mono_ns=start, clock_domain=scope.clock_domain)
        limit = req["max_output_bytes"]
        error = None
        journal_result = None
        try:
            if op == "read_journal":
                journal_result, blocked = self.journal.read(req, self.reader, deadline, saved)
                self.journal_sample = (stream, blocked)
            else:
                raw = self.reader.read(op, req["target_id"], limit, deadline)
                observed = _now()
                if len(raw) > limit:
                    raise Rejected("output_limit")
                payload = parse(op, raw)
                validate_payload(PAYLOAD_TYPES[op], payload)
        except PermissionError:
            error = "permission_denied"
        except TimeoutError:
            error = "timeout"
        except OSError:
            error = "read_error"
        except Rejected as exc:
            error = exc.code
        except (UnicodeError, KeyError, TypeError):
            error = "invalid_input"

        finished = monotonic_ns()
        result.update(read_finished_mono_ns=finished, acquired_at=_now())
        if op in EXTERNAL_OPS and not self.reader.ready():
            result["read_finished_mono_ns"] = None
            return failure(error if error in ("timeout", "output_limit") else "read_error")
        # An output cutoff is established while draining. Its cleanup may
        # finish late. Other late returns (even malformed data) time out.
        if finished > deadline and error != "output_limit":
            self.journal_sample = None
            return failure("timeout")
        if error:
            return failure(error)
        if journal_result is not None:
            result.update(journal_result)
            for row in result["records"]:
                if row["observed_at"] > result["acquired_at"]:
                    row["time_quality"] = "discontinuous"
            try:
                validate_result(scope, req, result)
            except Rejected:
                self.journal_sample = None
                return failure("invalid_input")
            return result
        quality = "verified" if req["read_scope"]["boot_id"] is not None else "unknown"
        if observed > result["acquired_at"]:
            quality = "discontinuous"
        row = dict(payload_type=PAYLOAD_TYPES[op], payload=payload,
                   observed_at=observed, time_quality=quality)
        result.update(acquisition="ok", quality="usable", reason_code=None, records=[row])
        if len(encode(result)) > limit:
            return failure("output_limit")
        validate_result(scope, req, result)
        return result
