"""Binding from a trusted local journal configuration to the v1 adapter."""

from dataclasses import dataclass, field
from hashlib import sha256
import os
from pathlib import Path
import sys

from .contract import Rejected, decode, encode, fields, integer, require
from .journal_helper import HEX, PROTOCOL_LIMIT, UNIT, cursor_valid

_HELPER = Path(__file__).with_name("journal_helper.py").absolute()


def local_boot_id():
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
    except (OSError, UnicodeError):
        return None


@dataclass(frozen=True)
class JournalInput:
    directory: Path
    units: tuple[str, ...]
    boot_id: str | None = field(default_factory=local_boot_id)

    def __post_init__(self):
        if not self.directory.is_absolute() or self.directory == Path("/"):
            raise Rejected("permission_denied")
        require(type(self.units) is tuple and 1 <= len(self.units) <= 16)
        require(all(isinstance(unit, str) and UNIT.fullmatch(unit) for unit in self.units))
        require(len(set(self.units)) == len(self.units))
        if self.boot_id is not None:
            require(isinstance(self.boot_id, str) and HEX.fullmatch(self.boot_id.replace("-", "")))

    def stream(self, req):
        if self.boot_id is None or req["read_scope"]["boot_id"] != self.boot_id:
            raise Rejected("permission_denied")
        return sha256(encode([req["source_id"], req["target_id"], req["scope_revision"],
                              sorted(self.units), req["read_scope"]["boot_id"]])).hexdigest()

    def read(self, req, reader, deadline, saved):
        stream = self.stream(req)
        prior = req["read_scope"]["checkpoint_id"]
        require(prior == (saved["id"] if saved else None))
        same = saved is not None and saved["stream"] == stream and saved["current_restore"]
        limit = req["max_output_bytes"]
        # Bound the helper envelope below the public wire cap. The margin is
        # for the v1 headers, the echoed identities, and the added checkpoint.
        if limit <= 2048:
            raise Rejected("output_limit")
        params = dict(directory=os.fspath(self.directory), boot=self.boot_id.replace("-", ""),
                      units=self.units, cursor=saved["cursor"] if same else None,
                      reset=saved is not None and (saved["id"] is not None or saved.get("reset")) and not same, limit=limit-2048,
                      maximum=req["max_records"])
        payload = encode(params)
        require(len(payload) <= PROTOCOL_LIMIT)
        fd = os.memfd_create("edge-journal-request", os.MFD_CLOEXEC)
        with os.fdopen(fd, "w+b", buffering=0) as request:
            if request.write(payload) != len(payload):
                raise OSError("journal_request")
            request.seek(0)
            raw = reader.command([sys.executable, "-I", "-B", "-S", os.fspath(_HELPER)], limit,
                                 deadline, stdin=request)
        reply = decode(raw)
        if type(reply) is dict and reply.keys() == {"error"}:
            require(reply["error"] in ("read_error", "permission_denied", "invalid_input"))
            raise Rejected(reply["error"])
        fields(reply, {"state", "cursor", "continuity", "rows", "anchor_bytes"})
        state, cursor, continuity, rows, cost = (reply[k] for k in
            ("state", "cursor", "continuity", "rows", "anchor_bytes"))
        require(type(rows) is list and len(rows) <= req["max_records"])
        require(reader.accumulated + integer(cost, 0, limit) <= limit)
        for row in rows:
            require(row["payload"]["unit"] in self.units and row["payload"]["boot_id"] == params["boot"])
            row["payload"]["boot_id"] = req["read_scope"]["boot_id"]
        require(state in ("read", "empty", "baseline", "missing", "limited", "blocked", "blocked_invalid", "error_limit"))
        require(bool(rows) == (state in ("read", "limited")))
        require(cursor is None or cursor_valid(cursor))
        checkpoint = None
        if cursor is not None:
            require(continuity in ("continuous", "gap"))
            checkpoint = dict(stream_id=stream, prior_checkpoint_id=prior,
                              candidate_cursor=cursor, continuity=continuity)
        if state == "error_limit":
            raise Rejected("output_limit")
        if state == "missing":
            return dict(acquisition="read_error", quality="unknown", reason_code="anchor_lost",
                        records=[], journal_checkpoint=None), False
        if state in ("blocked", "blocked_invalid"):
            acquisition = "invalid_input" if state == "blocked_invalid" else "output_limit"
            reason = "journal_stalled" if same and saved["stalls"] >= 2 else acquisition
            return dict(acquisition=acquisition, quality="unknown", reason_code=reason,
                        records=[], journal_checkpoint=None), True
        status = "output_limit" if state == "limited" else "ok"
        quality = {"baseline": "baseline_required", "limited": "partial"}.get(state, "usable")
        return dict(acquisition=status, quality=quality, reason_code=status if state == "limited" else None,
                    records=rows, journal_checkpoint=checkpoint), False
