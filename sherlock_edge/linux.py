"""The only Linux inputs are two fixed proc files and systemctl show."""

import os
import re
import selectors
import subprocess
import time

from .contract import ATTRIBUTES, STATE_FIELDS, Rejected, integer, require

_FILES = {"read_cpu": "/proc/stat", "read_mem": "/proc/meminfo"}
_SHOW = (
    "/usr/bin/systemctl", "--system", "--no-pager", "--no-ask-password", "show",
    "--property=LoadState", "--property=ActiveState", "--property=SubState", "--",
)


def _number(token):
    require(re.fullmatch(rb"[0-9]{1,19}", token))
    return integer(int(token))


def _cpu(lines):
    require(lines)
    first = lines[0].split()
    require(9 <= len(first) <= 11 and first[0] == b"cpu")
    ticks = [_number(x) for x in first[1:]]
    cpus = []
    for line in lines[1:]:
        if line.startswith(b"cpu"):
            fields = line.split()
            require(9 <= len(fields) <= 11)
            for token in fields[1:]:
                _number(token)
            cpus.append(_number(fields[0][3:]))
    # guest / guest_nice are already included in user / nice.
    return dict(counters=ticks[:8], cpu_set=sorted(cpus))


def _memory(lines):
    values = {}
    for line in lines:
        key, _, body = line.partition(b":")
        if key in (b"MemTotal", b"MemAvailable"):
            parts = body.split()
            require(key not in values and len(parts) == 2 and parts[1] == b"kB")
            values[key] = integer(_number(parts[0]) * 1024)
    require(len(values) == 2)
    return dict(total_bytes=values[b"MemTotal"], available_bytes=values[b"MemAvailable"])


def _properties(lines):
    names = dict(zip(ATTRIBUTES["read_systemd"], STATE_FIELDS, strict=True))
    values = {}
    for line in lines:
        key, sep, value = line.decode("ascii").partition("=")
        require(sep and key in names and names[key] not in values)
        values[names[key]] = value.strip(" \t")
    return values


def parse(operation, raw):
    return {"read_cpu": _cpu, "read_mem": _memory, "read_systemd": _properties}[operation](
        raw.splitlines()
    )


def _remaining(deadline):
    ns = deadline - time.monotonic_ns()
    if ns <= 0:
        raise TimeoutError
    return ns / 1e9


class LinuxReader:
    """One sequential collector owns one reader, including the outstanding child."""

    def __init__(self):
        self.pending = None
        self.accumulated = 0
        self.reap_budget_ns = 1_000_000_000
        self.reap_spent_ns = 0

    def ready(self):
        if self.pending is not None and self.pending.poll() is not None:
            self.pending = None
        return self.pending is None

    def read(self, operation, target, limit, deadline):
        _remaining(deadline)
        if operation == "read_systemd":
            return self._show(target, limit, deadline)
        with open(_FILES[operation], "rb", buffering=0) as source:
            data = bytearray()
            while True:
                _remaining(deadline)
                chunk = source.read(min(4096, limit - len(data)) or 1)
                if not chunk:
                    return bytes(data)
                if len(data) == limit:
                    raise Rejected("output_limit")
                data.extend(chunk)

    def _show(self, target, limit, deadline):
        return self.command([*_SHOW, target], limit, deadline)

    def command(self, argv, limit, deadline, stdin=subprocess.DEVNULL):
        require(self.ready())
        _remaining(deadline)
        self.accumulated = 0
        child = subprocess.Popen(
            argv, stdin=stdin, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, bufsize=0, env={"LC_ALL": "C"}, close_fds=True,
        )
        self.pending = child
        output = bytearray()
        read_ok = False
        try:
            with selectors.DefaultSelector() as pipes:
                for stream in (child.stdout, child.stderr):
                    pipes.register(stream, selectors.EVENT_READ)
                while pipes.get_map():
                    for key, _ in pipes.select(_remaining(deadline)):
                        _remaining(deadline)
                        # At the cap only probe for EOF, never append the extra byte.
                        left = limit - self.accumulated
                        block = os.read(key.fd, min(4096, left) or 1)
                        if not block:
                            pipes.unregister(key.fd)
                            continue
                        if not left:
                            raise Rejected("output_limit")
                        self.accumulated += len(block)
                        if key.fileobj is child.stdout:
                            output.extend(block)
            if child.wait(timeout=_remaining(deadline)) != 0:
                raise Rejected("read_error")
            read_ok = True
            return bytes(output)
        except subprocess.TimeoutExpired:
            raise TimeoutError from None
        finally:
            cleanup_started = time.monotonic_ns()
            try:
                child.stdout.close()
                child.stderr.close()
                if child.poll() is None:
                    child.kill()
                    wait_ns = self.reap_budget_ns - (time.monotonic_ns() - cleanup_started)
                    if wait_ns > 0:
                        try:
                            child.wait(timeout=wait_ns / 1e9)
                        except subprocess.TimeoutExpired:
                            pass  # Keep the handle and block the next child.
            finally:
                self.ready()
                self.reap_spent_ns = 0 if read_ok else time.monotonic_ns() - cleanup_started
