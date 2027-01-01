"""Optional unprivileged integration smoke using disposable Journal Export data.

Run with: python -m tests.native_journal --importer /path/to/systemd-journal-remote
"""

import argparse
from hashlib import md5
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time

from sherlock_edge.adapters import Adapter
from sherlock_edge.contract import encode
from sherlock_edge.journal import JournalInput
from .test_journal import BOOT, TARGET, UNIT


def export(importer, filename, entries):
    blocks = []
    for stamp, boot, unit, name in entries:
        fields = dict(__REALTIME_TIMESTAMP=stamp, __MONOTONIC_TIMESTAMP=stamp,
                      _MACHINE_ID="d"*32, _BOOT_ID=boot, _SYSTEMD_UNIT=unit,
                      PRIORITY=4, MESSAGE_ID=md5(name.encode(), usedforsecurity=False).hexdigest(),
                      MESSAGE="excluded-demo-content")
        if name == "missing-priority":
            del fields["PRIORITY"]
        blocks.append("".join(f"{key}={value}\n" for key, value in fields.items()) + "\n")
    subprocess.run([importer, "--split-mode=none", f"--output={filename}", "-"],
                   input="".join(blocks).encode(), capture_output=True, check=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--importer", type=Path, required=True)
    args = parser.parse_args()
    if os.geteuid() == 0:
        raise SystemExit("Run as an unprivileged user")
    with TemporaryDirectory(prefix="edge-synthetic-journal-") as tmp:
        directory = Path(tmp)
        adapter = Adapter(journal=JournalInput(directory, (UNIT,), BOOT))

        def poll(saved=None):
            req = TARGET.scope.request(TARGET.name, BOOT, None, 3000,
                                       saved["id"] if saved else None)
            value = adapter.read(TARGET.scope, encode(req), saved=saved)
            assert "excluded-demo-content" not in str(value)
            assert all(r["payload"]["unit"] == UNIT and r["payload"]["boot_id"] == BOOT
                       for r in value["records"])
            return value

        def point(reply):
            cp = reply["journal_checkpoint"]
            return dict(id="synthetic-cp", stream=cp["stream_id"], current_restore=True,
                        cursor=cp["candidate_cursor"], stalls=0)

        def expect(reply, names):
            assert [r["payload"]["message_id"] for r in reply["records"]] == [
                md5(name.encode(), usedforsecurity=False).hexdigest() for name in names], reply["reason_code"]

        def stamp(seconds):
            return now + seconds*1_000_000

        now = time.time_ns()//1000
        first, rotated = directory/"first.journal", directory/"first-rotated.journal"
        export(args.importer, first, [(stamp(-901), BOOT, UNIT, "old"),
              (stamp(-8), BOOT, UNIT, "first"),
              (stamp(-7), "b"*32, UNIT, "other-boot"),
              (stamp(-6), BOOT, "unlisted.service", "other-unit")])
        first_poll = poll()
        expect(first_poll, ["first"])
        first_point = point(first_poll)
        empty = poll(first_point)
        assert empty["acquisition"] == "ok" and empty["journal_checkpoint"]["continuity"] == "continuous"
        expect(empty, [])
        first.rename(rotated)
        later = directory/"later.journal"
        export(args.importer, later, [(stamp(-4), BOOT, UNIT, "second")])
        resumed = poll(first_point)
        expect(resumed, ["second"])
        assert resumed["journal_checkpoint"]["continuity"] == "continuous"
        rotated.unlink()
        missing = poll(first_point)
        expect(missing, [])
        assert missing["quality"] == "baseline_required"
        assert missing["journal_checkpoint"]["continuity"] == "gap"
        new_point = point(missing)
        assert poll(new_point)["records"] == []
        invalid = directory/"invalid-row.journal"
        export(args.importer, invalid, [(stamp(-3), BOOT, UNIT, "missing-priority")])
        bad_row = poll(new_point)
        assert bad_row["reason_code"] == "invalid_input" and bad_row["journal_checkpoint"] is None
        assert adapter.journal_sample[1] is True
        invalid.unlink()
        later.unlink()
        lost_all = poll(new_point)
        assert lost_all["reason_code"] == "anchor_lost" and lost_all["journal_checkpoint"] is None
        (directory/"unreadable.journal").touch(mode=0)
        refused = poll(new_point)
        assert refused["reason_code"] == "permission_denied" and refused["journal_checkpoint"] is None
        (directory/"unreadable.journal").unlink()
        (directory/"broken.journal").write_bytes(b"invalid-binary-format")
        broken = poll(new_point)
        assert broken["reason_code"] in ("invalid_input", "read_error"), broken["reason_code"]
        print(json.dumps(dict(result="PASS", library_path="libsystemd.so.0", initial=["first"],
                              empty=0, rotation=["second"], loss_baseline_rows=0,
                              empty_directory=lost_all["reason_code"], denied=refused["reason_code"],
                              malformed=broken["reason_code"], missing_priority=bad_row["reason_code"],
                              message_field_captured=False)))


if __name__ == "__main__":
    main()
