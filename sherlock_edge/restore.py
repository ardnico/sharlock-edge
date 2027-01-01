"""Offline backup verification and generation change. No active-file replacement."""

from contextlib import closing
from hashlib import file_digest
from pathlib import Path
import os
import sqlite3
from tempfile import TemporaryDirectory
from uuid import uuid4

from .journal_store import snapshot
from .storage import StorageError, check_points


def _digest(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def _verify(connection):
    if connection.execute("PRAGMA user_version").fetchone() != (1,):
        raise StorageError("schema_version")
    if connection.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise StorageError("database_integrity")
    check_points(connection)
    return dict(connection.execute("SELECT singleton,generation FROM metadata"))[1], [
        list(row) for row in connection.execute("""SELECT c.source,c.target,c.scope,c.latest,
            c.success,l.body,s.body FROM checkpoints c JOIN observations l ON l.id=c.latest
            LEFT JOIN observations s ON s.id=c.success ORDER BY c.source,c.target,c.scope""")
    ]


def backup(source, destination):
    source, destination = Path(source), Path(destination)
    with destination.open("xb"):
        pass
    with closing(sqlite3.connect(source.resolve().as_uri()+"?mode=ro", uri=True)) as read:
        with closing(sqlite3.connect(destination)) as out:
            read.backup(out)
    with closing(sqlite3.connect(destination.resolve().as_uri()+"?mode=ro", uri=True)) as out:
        generation, checkpoints = _verify(out)
        journals = snapshot(out)
    manifest = dict(sha256=_digest(destination), generation=generation, checkpoints=checkpoints)
    if journals:
        manifest["journal_checkpoints"] = journals
    return manifest


def prepare(archive, destination, manifest, *, approved):
    archive, destination = Path(archive), Path(destination)
    if not approved or destination.exists() or archive.resolve()==destination.resolve():
        raise StorageError("restore_not_approved")
    if _digest(archive) != manifest["sha256"]:
        raise StorageError("archive_digest")
    with TemporaryDirectory(prefix=".restore-", dir=destination.parent) as temp:
        candidate = Path(temp)/"candidate.sqlite3"
        actual = backup(archive, candidate)
        if _digest(archive) != manifest["sha256"]:
            raise StorageError("archive_changed")
        if actual["generation"] != manifest["generation"] or actual["checkpoints"] != manifest["checkpoints"]:
            raise StorageError("subject_checkpoint_mismatch")
        if actual.get("journal_checkpoints", []) != manifest.get("journal_checkpoints", []):
            raise StorageError("journal_cursor_mismatch")
        with closing(sqlite3.connect(candidate)) as con, con:
            generation = uuid4().hex
            con.execute("UPDATE metadata SET generation=? WHERE singleton=1", (generation,))
            if _verify(con)[0] != generation:
                raise StorageError("restore_generation")
        os.link(candidate, destination)
    return generation
