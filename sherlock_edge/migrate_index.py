"""Prepare an indexed SQLite v1 copy for an explicitly managed offline cutover."""
import argparse
from contextlib import closing, contextmanager
import fcntl
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import sys
from tempfile import TemporaryDirectory

from . import restore, storage


def _offline_file(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
        raise storage.StorageError("offline_database_required")
    if any(os.path.lexists(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm")):
        raise storage.StorageError("sqlite_sidecar_present")
    with path.open("rb") as source:
        header = source.read(20)
    if header[18:20] != b"\x01\x01":
        raise storage.StorageError("rollback_journal_required")


@contextmanager
def _inactive_writer(path):
    lock = path.with_suffix(path.suffix + ".writer")
    try:
        fd = os.open(lock, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        # An exported offline copy may have no product lock.
        yield
        return
    with os.fdopen(fd, "rb"):
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise storage.StorageError("invalid_writer_lock")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def prepare(source, destination):
    """Keep generation, row IDs and checkpoints. Leave the source and deployment untouched."""
    source, destination = Path(source), Path(destination)
    if source.parent.resolve() == destination.parent.resolve() or os.path.lexists(destination):
        raise storage.StorageError("new_destination_required")
    with _inactive_writer(source):
        _offline_file(source)
        return _prepare_copy(source, destination)


def _prepare_copy(source, destination):
    original_bytes = source.stat().st_size
    if original_bytes > storage.MAX_DB:
        raise storage.StorageError("capacity")
    # Require working room for the copy, rollback data and temporary index work.
    if shutil.disk_usage(destination.parent).free < 2 * original_bytes + storage.MIN_FREE:
        raise storage.StorageError("migration_headroom")
    original_hash = restore._digest(source)
    with TemporaryDirectory(prefix=".history-index-", dir=destination.parent) as temp:
        candidate = Path(temp) / "candidate.sqlite3"
        original = restore.backup(source, candidate)
        candidate.chmod(0o600)
        with closing(sqlite3.connect(candidate, timeout=0)) as con:
            if con.execute("PRAGMA journal_mode").fetchone() != ("delete",):
                raise storage.StorageError("rollback_journal_required")
            con.execute("PRAGMA synchronous=FULL")
            page, = con.execute("PRAGMA page_size").fetchone()
            limit, = con.execute(f"PRAGMA max_page_count={storage.MAX_DB // page}").fetchone()
            if limit > storage.MAX_DB // page:
                raise storage.StorageError("capacity")
            with con:
                con.execute("BEGIN IMMEDIATE")
                if not con.execute("SELECT 1 FROM sqlite_schema WHERE name=?",
                                   (storage.HISTORY_INDEX,)).fetchone():
                    con.execute(storage.HISTORY_INDEX_DDL)
                storage.check_history_index(con)
            if restore._verify(con) != (original["generation"], original["checkpoints"]):
                raise storage.StorageError("migration_mismatch")
        _offline_file(source)
        if restore._digest(source) != original_hash:
            raise storage.StorageError("source_changed")
        # Publish only the prepared artifact at a new path, without replacing any file.
        destination_dir = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.link(candidate, destination)
            try:
                os.fsync(destination_dir)
            except OSError:
                destination.unlink()
                raise
        finally:
            os.close(destination_dir)
    return original["generation"]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("offline_source", type=Path)
    parser.add_argument("new_destination", type=Path)
    args = parser.parse_args(argv)
    try:
        prepare(args.offline_source, args.new_destination)
    except (OSError, sqlite3.Error, storage.StorageError) as error:
        # Avoid echoing operational paths or a full SQLite error to stdout.
        reason = str(error) if isinstance(error, storage.StorageError) else type(error).__name__
        print(f"Index preparation failed ({reason})", file=sys.stderr)
        return 1
    print("Indexed candidate prepared")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
