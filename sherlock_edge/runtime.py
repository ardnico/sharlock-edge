"""Bounded, atomic status file in a directory separate from the database."""

import json
import os
from pathlib import Path
from time import monotonic_ns

from .contract import decode, identifier, integer, require, utc

LIMIT = 8192
MAX_AGE_NS = 60_000_000_000
FIELDS = {"schema_version", "boot_id", "run_id", "restore_generation", "updated_at",
          "updated_mono_ns", "collector_state", "readable", "writable", "failure",
          "coverage", "omitted"}


def publish(path, status, budget):
    path = Path(path)
    tmp = path.with_suffix(path.suffix+".new")
    status = dict(status)
    status["coverage"] = list(status["coverage"])
    while True:
        raw = json.dumps(status, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
        if len(raw) <= LIMIT:
            break
        if not status["coverage"]:
            raise ValueError("runtime_status_size")
        status["coverage"].pop()
        status["omitted"] = True
    budget.check()
    # Single writer and a private directory are deployment requirements.
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW
    fd = os.open(tmp, flags, 0o640)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(raw)
        budget.check()
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def read(path, boot, now=monotonic_ns):
    try:
        with Path(path).open("rb") as source:
            raw = source.read(LIMIT+1)
        require(len(raw) <= LIMIT)
        obj = decode(raw)
        require(type(obj) is dict and obj.keys() == FIELDS)
        require(integer(obj["schema_version"]) == 1 and boot is not None and obj["boot_id"] == boot)
        identifier(obj["boot_id"])
        identifier(obj["run_id"])
        if obj["restore_generation"] is not None:
            identifier(obj["restore_generation"])
        utc(obj["updated_at"])
        require(0 <= now()-integer(obj["updated_mono_ns"]) <= MAX_AGE_NS)
        require(obj["collector_state"] in ("running", "degraded"))
        for key in ("readable","writable"):
            require(obj[key] is None or type(obj[key]) is bool)
        require(obj["failure"] is None or isinstance(obj["failure"], str))
        require(type(obj["coverage"]) is list and len(obj["coverage"]) <= 19)
        require(type(obj["omitted"]) is bool)
        for row in obj["coverage"]:
            require(type(row) is dict and row.keys()=={"subject","missed","reason","persistence"})
            require(type(row["subject"]) is list and len(row["subject"])==3)
            for part in row["subject"]:
                identifier(part)
            integer(row["missed"])
            require(row["reason"] is None or isinstance(row["reason"], str))
            require(row["persistence"] in ("committed","not_saved","commit_unknown"))
        return obj
    except (OSError, ValueError):
        return {"collector_state":"unknown"}
