"""Bounded read-only views of committed observations and collector health."""

import argparse
from contextlib import closing
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
from time import monotonic_ns

from . import recovery_store
from .contract import decode, fields, identifier, integer, require, utc
from .normalize import cpu_delta
from .runtime import read as read_runtime
from .storage import utc_now
from .cycle import PERIOD

MS = 1_000_000
READ_MS = 500
LOCK_MS = 100
MAX_OUTPUT = 512 * 1024
MAX_ROWS = 1000


def timestamp(value):
    utc(value)
    return datetime.fromisoformat(value)


def open_regular(path):
    path = Path(path).resolve(strict=True)
    if not stat.S_ISREG(path.stat().st_mode):
        raise ValueError("regular_file_required")
    return path


def row_view(row):
    key, quality, state, acquired, encoded = row
    body = json.loads(encoded)
    # The derivation and quality in SQL are authoritative over upstream hints.
    return dict(body, id=json.loads(key), time_quality=quality,
                observed_state=state, acquired_at=acquired, persistence="committed")


def cpu_context(view):
    result = view["result"]
    request = {**result, "read_scope": {"boot_id": view["boot"]}}
    return request, result


SELECT = "o.id,o.time_quality,o.observed_state,o.acquired,o.body"
SUBJECT = "o.source=? AND o.target=? AND o.scope=?"


def latest(con, subject, tick, boot, domain, freshness, health, generation, wall):
    row = con.execute("""SELECT latest,success FROM checkpoints
                         WHERE source=? AND target=? AND scope=?""", subject).fetchone()

    def get(key):
        if key is None:
            return None
        return row_view(con.execute(f"SELECT {SELECT} FROM observations o WHERE o.id=?",
                                    (key,)).fetchone())

    recent, success = map(get, row or (None, None))
    age = None
    state = "unknown"
    delta = None
    if success:
        result = success["result"]
        end = result["read_finished_mono_ns"]
        if (success["id"][0] == generation and boot is not None and boot == success["boot"]
                and result["clock_domain"] == domain and success["time_quality"] == "verified"
                and end is not None and 0 <= end <= tick):
            elapsed = tick - end
            wall_elapsed = timestamp(wall) - timestamp(result["acquired_at"])
            wall_ns = wall_elapsed // timedelta(microseconds=1) * 1000
            if wall_ns >= 0 and abs(wall_ns - elapsed) <= 1000 * MS:
                age = elapsed // MS
                coverage = next((r for r in health.get("coverage", [])
                                 if tuple(r["subject"]) == subject), None)
                # The successful snapshot must cover this run and observation.
                covered = (coverage and not coverage["missed"] and coverage["reason"] is None
                           and coverage["persistence"] == "committed"
                           and health["restore_generation"] == generation
                           and health["run_id"] == success["id"][1]
                           and health["updated_mono_ns"] >= end)
                if elapsed > freshness * MS:
                    state = "stale"
                elif covered and recent["id"] == success["id"]:
                    state = success["observed_state"]
        if result["records"] and result["records"][0]["payload_type"] == "cpu":
            prior = con.execute(f"""SELECT {SELECT} FROM observations o WHERE {SUBJECT}
                        AND o.planned=?
                        AND json_extract(o.id,'$[0]')=? AND json_extract(o.id,'$[1]')=?
                        AND json_extract(o.body,'$.acquisition')='ok'
                        ORDER BY o.rowid DESC LIMIT 1""",
                        (*subject, success["planned"]-PERIOD, *success["id"][:2])).fetchone()
            previous = row_view(prior) if prior else None
            pair = (cpu_context(previous) if previous and previous["id"][:2] == success["id"][:2]
                    and previous["time_quality"] == success["time_quality"] == "verified"
                    and previous["planned"] + PERIOD == success["planned"] else None)
            # A historical delta is evidence, not a claim about the current state.
            delta = cpu_delta(*cpu_context(success), previous=pair)
    return dict(latest_committed=recent, last_committed_success=success,
                observed_state=state, age_ms=age, cpu_delta=delta)


def query(args, health, boot, *, now=monotonic_ns, wall=utc_now, connect=sqlite3.connect):
    deadline = now() + READ_MS * MS

    def cancelled():
        return now() >= deadline

    def guard():
        if cancelled():
            raise TimeoutError

    def sqlite_guard(con):
        guard()
        con.execute(f"PRAGMA busy_timeout={max(0, min(LOCK_MS, (deadline-now())//MS))}")
        guard()

    try:
        path = open_regular(args.db)
        guard()
        with closing(connect(path.as_uri() + "?mode=ro", uri=True, timeout=LOCK_MS/1000)) as con:
            con.set_progress_handler(cancelled, 100)
            sqlite_guard(con)
            con.execute("PRAGMA query_only=ON")
            con.execute("PRAGMA trusted_schema=OFF")
            con.execute("BEGIN")
            sqlite_guard(con)
            if con.execute("PRAGMA user_version").fetchone() != (1,):
                return {"status": "unavailable", "reason": "schema_version"}
            generation, = con.execute("SELECT generation FROM metadata WHERE singleton=1").fetchone()
            identifier(generation)
            subject = (args.source, args.target, args.scope)
            sqlite_guard(con)
            if args.command == "latest":
                value = latest(con, subject, now(), boot, args.clock_domain,
                               args.freshness_ms, health, generation, wall())
            else:
                order = "ORDER BY o.acquired DESC,o.rowid DESC"
                if args.command in ("events", "unplaced"):
                    query_text = f"""SELECT e.id,e.kind,e.body,{SELECT}
                        FROM observations o JOIN events e ON e.observation=o.id
                        WHERE {SUBJECT} AND o.acquired>=? AND o.acquired<?
                        {order},e.id LIMIT ?"""
                    def convert(row):
                        key, kind, body, *obs = row
                        return dict(id=json.loads(key), kind=kind, body=json.loads(body),
                                    observation=row_view(obs) if obs[0] is not None else None)

                    if args.command == "events" and recovery_store.installed(con):
                        query_text = f"""SELECT id,kind,body,oid,quality,state,acquired,observation_body
                            FROM (
                                SELECT e.id,e.kind,e.body,o.id AS oid,o.time_quality AS quality,
                                    o.observed_state AS state,o.acquired,o.body AS observation_body,
                                    o.acquired AS reported_at,o.rowid AS row_order
                                FROM observations o JOIN events e ON e.observation=o.id
                                WHERE {SUBJECT} AND o.acquired>=? AND o.acquired<?
                                UNION ALL
                                SELECT r.id,'storage_recovered',r.body,NULL,NULL,NULL,NULL,NULL,
                                    r.confirmed_at,r.serial
                                FROM recovery_events r
                                WHERE (r.source,r.target,r.scope)=(?,?,?)
                                    AND r.confirmed_at>=? AND r.confirmed_at<?
                            )
                            ORDER BY reported_at DESC,row_order DESC,id LIMIT ?"""
                        args_range = (*subject, args.start, args.end)
                        parameters = (*args_range, *args_range, args.limit+1)
                    elif args.command == "events":
                        parameters = (*subject, args.start, args.end, args.limit+1)
                else:
                    query_text = f"""SELECT {SELECT} FROM observations o
                        WHERE {SUBJECT} AND o.acquired>=? AND o.acquired<? {order} LIMIT ?"""
                    convert = row_view
                if args.command == "unplaced":
                    query_text = f"""SELECT e.id,e.kind,e.body,{SELECT}
                        FROM observations o JOIN events e ON e.observation=o.id
                        WHERE {SUBJECT} AND o.acquired IS NULL
                        AND json_extract(o.id,'$[1]')=? AND o.planned<? AND o.last_planned>=?
                        ORDER BY o.planned DESC,o.rowid DESC,e.id LIMIT ?"""
                    parameters = (*subject, args.run, args.end_ns, args.start_ns, args.limit+1)
                elif args.command != "events":
                    parameters = (*subject, args.start, args.end, args.limit+1)
                rows = []
                used = 0
                truncated = False
                for row in con.execute(query_text, parameters):
                    guard()
                    if len(rows) == args.limit:
                        truncated = True
                        break
                    record = convert(row)
                    size = len(wire(record)) + 1
                    if used + size > MAX_OUTPUT - 16384:
                        truncated = True
                        break
                    used += size
                    rows.append(record)
                value = dict(rows=rows, truncated=truncated,
                             time_basis="planned_mono_ns" if args.command == "unplaced" else "acquired_at",
                             excludes_missing_acquisition_time=args.command != "unplaced")
                if args.command == "events" and any(row["observation"] is None for row in rows):
                    value["recovery_time_basis"] = "confirmed_at"
            guard()
        guard()
        return dict(status="ok", restore_generation=generation, **value)
    except sqlite3.Error as error:
        code = getattr(error, "sqlite_errorcode", 0) & 255
        return {"status": "unavailable", "reason": ("timeout" if cancelled() or code == sqlite3.SQLITE_INTERRUPT
                else "busy" if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                else "read_error")}
    except TimeoutError:
        return {"status": "unavailable", "reason": "timeout"}
    except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError):
        return {"status": "unavailable", "reason": "read_error"}


def wire(data):
    return json.dumps(data, ensure_ascii=True, separators=(",", ":"), allow_nan=False).encode()


def boot_id():
    try:
        value = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        identifier(value)
        return value
    except (OSError, ValueError):
        return None


def parse(argv):
    parser = argparse.ArgumentParser(prog="python3 -m sherlock_edge.cli", allow_abbrev=False)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--json", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status", allow_abbrev=False)
    for command in ("latest", "history", "events", "unplaced"):
        spec = sub.add_parser(command, allow_abbrev=False)
        for name in ("source", "target", "scope"):
            spec.add_argument("--" + name, required=True)
        if command == "unplaced":
            spec.add_argument("--run", required=True)
            spec.add_argument("--start-ns", type=int, required=True)
            spec.add_argument("--end-ns", type=int, required=True)
            spec.add_argument("--limit", type=int, default=100)
        elif command != "latest":
            spec.add_argument("--start", required=True)
            spec.add_argument("--end", required=True)
            spec.add_argument("--limit", type=int, default=100)
    a = parser.parse_args(argv)
    try:
        if a.command != "status":
            for part in (a.source, a.target, a.scope):
                identifier(part)
            if a.command != "latest":
                integer(a.limit, 1, MAX_ROWS)
                if a.command == "unplaced":
                    identifier(a.run)
                    integer(a.start_ns)
                    integer(a.end_ns, a.start_ns+1)
                    if a.end_ns-a.start_ns > 7*86400*10**9:
                        raise ValueError
                elif not timedelta(0) < timestamp(a.end) - timestamp(a.start) <= timedelta(days=7):
                    raise ValueError
    except ValueError:
        parser.error("invalid target, time range, database or limit")
    return a


def configure(args):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(args.config, flags), "rb") as handle:
        info = os.fstat(handle.fileno())
        require(stat.S_ISREG(info.st_mode) and info.st_uid == 0 and not info.st_mode & 0o022)
        raw = handle.read(8193)
    require(len(raw) <= 8192)
    data = decode(raw)
    fields(data, ("schema_version", "db", "status_file", "targets"))
    require(integer(data["schema_version"]) == 1)
    paths = []
    for name in ("db", "status_file"):
        require(isinstance(data[name], str) and "\x00" not in data[name])
        path = Path(data[name])
        require(path.is_absolute())
        paths.append(path)
    args.db, args.status_file = paths
    require(type(data["targets"]) is list and 1 <= len(data["targets"]) <= 19)
    targets = {}
    for target in data["targets"]:
        fields(target, ("source", "target", "scope", "clock_domain", "freshness_ms"))
        for name in ("source", "target", "scope", "clock_domain"):
            identifier(target[name])
        key = (target["source"], target["target"], target["scope"])
        require(key not in targets)
        targets[key] = (target["clock_domain"], integer(target["freshness_ms"], 1, 86_400_000))
    if args.command != "status":
        key = (args.source, args.target, args.scope)
        require(key in targets)
        args.clock_domain, args.freshness_ms = targets[key]
    return frozenset(targets)


def main(argv=None):
    args = parse(argv)
    if os.geteuid() == 0:
        print("non-privileged reader required", file=sys.stderr)
        return 2
    try:
        allowed_subjects = configure(args)
    except (OSError, ValueError, RuntimeError):
        print("invalid reader configuration or unauthorized target", file=sys.stderr)
        return 2
    boot = boot_id()
    try:
        health = read_runtime(open_regular(args.status_file), boot)
        if "coverage" in health:
            health = {
                **health,
                "coverage": [row for row in health["coverage"]
                             if tuple(row["subject"]) in allowed_subjects],
            }
    except (OSError, ValueError):
        health = {"collector_state": "unknown"}
    if args.command == "status":
        db = {"status": "not_requested"}
    else:
        db = query(args, health, boot)
    output = dict(runtime=health, database=db)
    raw = wire(output)
    if len(raw)+64 > MAX_OUTPUT:
        db = {"status": "unavailable", "reason": "output_limit"}
        raw = wire(dict(output, database=db))
    if args.json:
        sys.stdout.buffer.write(raw + b"\n")
    else:
        # Keep row representations single-line and escaped in terminal output.
        print(f"Collector {health['collector_state']}")
        print("Runtime " + wire(health).decode())
        print("Database " + wire(db).decode())
    return int(db["status"] == "unavailable")


if __name__ == "__main__":
    raise SystemExit(main())
