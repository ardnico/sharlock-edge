"""Verify the CLI display boundary with a real configuration and runtime file."""

from contextlib import redirect_stdout
from io import BytesIO, TextIOWrapper
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic_ns
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from sherlock_edge import cli
from sherlock_edge.runtime import publish
from sherlock_edge.storage import Budget
from .test_retention_recovery import stamp
from .test_storage import T1


class DisplayCoverage(unittest.TestCase):
    def test_all_commands_and_output_modes_filter_full_subject(self):
        with TemporaryDirectory() as temporary:
            path = Path(temporary)
            status = path / "runtime.json"
            config = path / "reader.json"
            source, target, scope = T1.key
            config.write_text(json.dumps(dict(schema_version=1, db=str(path/"missing"),
                status_file=str(status), targets=[dict(source=source, target=target,
                    scope=scope, clock_domain="local", freshness_ms=30000)])))
            denied = [("private-source", target, scope), (source, "private-target", scope),
                      (source, target, "private-scope")]
            allowed = dict(subject=list(T1.key), missed=0, reason=None, persistence="committed")
            original = [allowed] + [dict(subject=list(key), missed=77,
                reason="private-detail", persistence="not_saved") for key in denied]
            now = monotonic_ns()
            health = dict(schema_version=1, boot_id="test", run_id="run-demo",
                restore_generation="generation", updated_at=stamp(0), updated_mono_ns=now,
                collector_state="degraded", readable=True, writable=False, failure="capacity",
                coverage=original, omitted=True)
            publish(status, health, Budget(now+2_000_000_000))
            before = status.read_bytes()
            subject = ["--source", source, "--target", target, "--scope", scope]
            timerange = ["--start", stamp(0), "--end", stamp(30_000_000_000)]
            options = {"status": [], "latest": subject, "history": subject+timerange,
                       "events": subject+timerange, "unplaced": subject+[
                           "--run", "run-demo", "--start-ns", "0", "--end-ns", "1000"]}
            stat = SimpleNamespace(st_mode=0o100644, st_uid=0)
            for command, tail in options.items():
                for machine_output in (False, True):
                    with self.subTest(command=command, json=machine_output):
                        stream = BytesIO()
                        terminal = TextIOWrapper(stream, encoding="utf-8")
                        flags = ["--json"] if machine_output else []
                        with redirect_stdout(terminal), patch("sherlock_edge.cli.os.geteuid", return_value=1001), \
                             patch("sherlock_edge.cli.os.fstat", return_value=stat), \
                             patch("sherlock_edge.cli.boot_id", return_value="test"):
                            rc = cli.main(["--config", str(config), *flags, command, *tail])
                        terminal.flush()
                        rendered = stream.getvalue().decode()
                        self.assertEqual(rc, int(command != "status"))
                        self.assertNotIn("private-", rendered)
                        public = (json.loads(rendered)["runtime"] if machine_output else
                                  json.loads(rendered.splitlines()[1].removeprefix("Runtime ")))
                        self.assertEqual(public, {**health, "coverage": [allowed]})
                        self.assertEqual(status.read_bytes(), before)
