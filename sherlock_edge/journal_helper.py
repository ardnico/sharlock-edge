"""Fixed, isolated libsystemd reader. stdin and stdout carry bounded JSON."""

from contextlib import ExitStack, contextmanager
import ctypes as c
from datetime import datetime, timedelta, timezone
import errno
import json
import os
import re
import resource
import stat
import sys
import time

LIMIT = 65536
CURSOR_LIMIT = 2048
PROTOCOL_LIMIT = 8192
FIELDS = ("_BOOT_ID", "_SYSTEMD_UNIT", "PRIORITY", "MESSAGE_ID")
FILE_LIMIT = 128
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
UNIT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\.service")
HEX = re.compile(r"[a-f0-9]{32}")


class Invalid(ValueError):
    pass


def wire(value):
    return json.dumps(value, ensure_ascii=True, separators=(",", ":")).encode("ascii")


def cursor_valid(value):
    return (isinstance(value, str) and 0 < len(value) <= CURSOR_LIMIT
            and all(33 <= ord(ch) <= 126 for ch in value))


def checked(result):
    if result < 0:
        raise OSError(-result, "journal API")
    return result


class Journal:
    def __init__(self):
        self.ref = c.c_void_p()
        lib = c.CDLL("libsystemd.so.0")
        ptr, string, size, micros = c.c_void_p, c.c_char_p, c.c_size_t, c.c_uint64
        signatures = {
            "open_files": (c.c_int, c.POINTER(ptr), c.POINTER(string), c.c_int),
            "close": (None, ptr),
            "add_match": (c.c_int, ptr, string, size),
            "set_data_threshold": (c.c_int, ptr, size),
            "seek_cursor": (c.c_int, ptr, string),
            "test_cursor": (c.c_int, ptr, string),
            "get_cursor": (c.c_int, ptr, c.POINTER(ptr)),
            "seek_realtime_usec": (c.c_int, ptr, micros),
            "get_realtime_usec": (c.c_int, ptr, c.POINTER(micros)),
            "get_data": (c.c_int, ptr, string, c.POINTER(ptr), c.POINTER(size)),
            "next": (c.c_int, ptr), "previous": (c.c_int, ptr), "seek_tail": (c.c_int, ptr),
        }
        self.api = {}
        for name, (restype, *args) in signatures.items():
            function = getattr(lib, "sd_journal_" + name)
            function.restype, function.argtypes = restype, args
            self.api[name] = function
        self.free = c.CDLL(None).free
        self.free.argtypes, self.free.restype = [ptr], None
        self.strnlen = c.CDLL(None).strnlen
        self.strnlen.argtypes, self.strnlen.restype = [ptr, size], size

    def call(self, name, *args):
        return checked(self.api[name](self.ref, *args))

    @contextmanager
    def open(self, directory, boot, units):
        # Open only the explicitly supplied directory. Refuse link traversal on
        # all components and refuse unreadable, replaced or nonregular inputs.
        with ExitStack() as stack:
            def owned(fd):
                stack.callback(os.close, fd)
                return fd

            flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            path = owned(os.open("/", flags))
            for component in directory.split("/")[1:]:
                if component in ("", ".", ".."):
                    raise Invalid()
                path = owned(os.open(component, flags, dir_fd=path))
            descriptors = []
            with os.scandir(path) as listing:
                for count, item in enumerate(listing, 1):
                    if count > FILE_LIMIT:
                        raise Invalid()
                    if not item.name.endswith((".journal", ".journal~")):
                        continue
                    fd = owned(os.open(item.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                                       dir_fd=path))
                    if not stat.S_ISREG(os.fstat(fd).st_mode):
                        raise Invalid()
                    if os.pread(fd, 8, 0) != b"LPKSHHRH":
                        raise Invalid()
                    descriptors.append(fd)
            if not descriptors:
                yield None
                return

            # Bind the library's paths to already-open files so a directory
            # rename or replacement cannot widen the read scope. Version 249
            # is supported through open_files with these stable descriptors.
            names = [f"/proc/self/fd/{fd}".encode("ascii") for fd in descriptors]
            paths = (c.c_char_p * (len(names) + 1))(*names, None)
            checked(self.api["open_files"](c.byref(self.ref), paths, 0))
            stack.callback(self.api["close"], self.ref)
            self.call("set_data_threshold", 257)
            for match in ["_BOOT_ID=" + boot, *("_SYSTEMD_UNIT=" + unit for unit in units)]:
                data = match.encode("ascii")
                self.call("add_match", data, len(data))
            yield self

    def seek(self, cursor):
        self.call("seek_cursor", cursor.encode("ascii"))
        return bool(self.call("next") and self.call("test_cursor", cursor.encode("ascii")))

    def tail(self):
        self.call("seek_tail")
        return bool(self.call("previous"))

    def after(self, micros):
        self.call("seek_realtime_usec", micros)

    def next(self):
        return bool(self.call("next"))

    def cursor(self):
        value = c.c_void_p()
        self.call("get_cursor", c.byref(value))
        try:
            length = self.strnlen(value, CURSOR_LIMIT + 1)
            if length > CURSOR_LIMIT:
                raise Invalid()
            cursor = c.string_at(value, length).decode("ascii")
        finally:
            self.free(value)
        if not cursor_valid(cursor):
            raise Invalid()
        return cursor

    def field(self, key):
        name = key.encode("ascii")
        data, size = c.c_void_p(), c.c_size_t()
        try:
            self.call("get_data", name, c.byref(data), c.byref(size))
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                if key == "MESSAGE_ID":
                    return None
                raise Invalid() from None
            raise
        if size.value > 256:
            raise Invalid()
        raw = c.string_at(data, size.value)
        if not raw.startswith(name + b"="):
            raise Invalid()
        return raw[len(name)+1:].decode("ascii")

    def row(self, boot, units):
        actual_boot, unit, priority, message_id = map(self.field, FIELDS)
        if (actual_boot != boot or unit not in units or priority not in tuple("01234567")
                or (message_id is not None and not HEX.fullmatch(message_id))):
            raise Invalid()
        stamp = c.c_uint64()
        self.call("get_realtime_usec", c.byref(stamp))
        timestamp = (EPOCH + timedelta(microseconds=stamp.value)).isoformat(
            timespec="microseconds").replace("+00:00", "Z")
        return stamp.value, dict(payload_type="journal", observed_at=timestamp, time_quality="verified",
            payload=dict(cursor=self.cursor(), boot_id=boot, unit=unit,
                         priority=int(priority), message_id=message_id))


def collect(journal, request):
    boot, units = request["boot"], request["units"]
    prior, reset = request["cursor"], request["reset"]
    limit, maximum = request["limit"], request["maximum"]
    now = request["now_usec"]
    floor = max(0, now-900_000_000)
    candidate = None
    anchor_bytes = 0
    rows = []

    def response(state, new_cursor, continuity, *, cost=anchor_bytes):
        return dict(state=state, cursor=new_cursor, continuity=continuity, rows=rows,
                    anchor_bytes=cost)

    if prior is not None and not reset:
        if journal and journal.seek(prior):
            _, anchor = journal.row(boot, units)
            candidate = anchor["payload"]["cursor"]
            anchor_bytes = len(wire(anchor))
        else:
            reset = True

    if reset:
        if journal and journal.tail():
            _, anchor = journal.row(boot, units)
            proposal = response("baseline", anchor["payload"]["cursor"], "gap", cost=len(wire(anchor)))
            if len(wire(proposal)) + proposal["anchor_bytes"] <= limit:
                return proposal
            return response("blocked", None, "unknown")
        return response("missing", None, "unknown")
    if journal is None:
        return response("empty", None, "unknown")

    continuity = "continuous" if candidate is not None else "gap"
    if candidate is None:
        journal.after(floor)
    while journal.next():
        if len(rows) >= maximum:
            return response("limited", candidate, continuity, cost=anchor_bytes)
        try:
            stamp, row = journal.row(boot, units)
        except (Invalid, UnicodeError, OverflowError):
            rows.clear()
            return response("blocked_invalid", None, "unknown", cost=anchor_bytes)
        if prior is None and stamp < floor:
            continue
        if stamp > now:
            row["time_quality"] = "discontinuous"
        endpoint = row["payload"]["cursor"]
        rows.append(row)
        # Reserve the longest applicable status in addition to all fields.
        if len(wire(response("limited", endpoint, continuity, cost=anchor_bytes))) + anchor_bytes > limit:
            rows.pop()
            return response("limited" if rows else "blocked", candidate if rows else None,
                            continuity if rows else "unknown", cost=anchor_bytes)
        candidate = endpoint
    if not rows and candidate is None:
        return response("empty", None, "unknown")
    state = "read" if rows else "empty"
    proposal = response(state, candidate, continuity, cost=anchor_bytes)
    if len(wire(proposal)) + anchor_bytes > limit:
        return response("error_limit", None, "unknown")
    return proposal


def main():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    try:
        raw = sys.stdin.buffer.read(PROTOCOL_LIMIT+1)
        if os.geteuid() == 0:
            raise PermissionError()
        if len(raw) > PROTOCOL_LIMIT:
            raise Invalid()
        req = json.loads(raw)
        boot, units, directory = req["boot"], req["units"], req["directory"]
        if not (HEX.fullmatch(boot) and type(units) is list and 1 <= len(units) <= 16
                and all(UNIT.fullmatch(unit) for unit in units)
                and isinstance(directory, str) and directory.startswith("/")
                and type(req["maximum"]) is int and 1 <= req["maximum"] <= 32
                and type(req["limit"]) is int and 1 <= req["limit"] <= LIMIT
                and type(req["reset"]) is bool
                and (req["cursor"] is None or cursor_valid(req["cursor"]))):
            raise Invalid()
        req["now_usec"] = time.time_ns() // 1000
        with Journal().open(directory, boot, units) as journal:
            reply = collect(journal, req)
    except PermissionError:
        reply = {"error": "permission_denied"}
    except (Invalid, UnicodeError, OverflowError, ValueError, TypeError, KeyError):
        reply = {"error": "invalid_input"}
    except (OSError, AttributeError):
        reply = {"error": "read_error"}
    data = wire(reply)
    if len(data) > LIMIT:
        return 1
    sys.stdout.buffer.write(data)
    return 0


if __name__ == "__main__":
    sys.exit(main())
