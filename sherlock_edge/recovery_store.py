"""Durable recovery markers that do not depend on an observation row."""

from dataclasses import dataclass
import json

from .contract import encode, integer, utc

KIND = "storage_recovered"
TABLE = "recovery_events"
SCHEMA = """
CREATE TABLE recovery_events (
    serial INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    marker TEXT NOT NULL UNIQUE,
    generation TEXT NOT NULL,
    source TEXT NOT NULL,
    target TEXT NOT NULL,
    scope TEXT NOT NULL,
    previous TEXT,
    following TEXT,
    refines TEXT UNIQUE,
    confirmed_at TEXT NOT NULL,
    body TEXT NOT NULL,
    CHECK(previous IS NOT NULL OR following IS NOT NULL)
);
CREATE INDEX recovery_subject_time ON recovery_events(source,target,scope,confirmed_at);
CREATE INDEX recovery_age ON recovery_events(confirmed_at,serial);
CREATE INDEX recovery_open ON recovery_events(generation,source,target,scope,previous,serial)
    WHERE previous IS NOT NULL AND following IS NULL;
"""


def key(parts):
    return encode(parts).decode("utf-8")


def installed(con):
    return con.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?", (TABLE,)).fetchone() is not None


@dataclass(frozen=True)
class Marker:
    generation: str
    subject: tuple[str, str, str]
    previous: str | None
    following: str | None
    confirmed_at: str
    confirmed_mono_ns: int
    run: str
    boot: str | None
    refines: str | None = None

    @property
    def trigger(self):
        return (self.generation, *self.subject, self.previous, self.following, KIND)

    @property
    def id(self):
        return key([self.generation, "recovery", self.trigger, "collector", "1", KIND, 0])

    @property
    def body(self):
        return key(dict(subject=self.subject, previous=self.previous, following=self.following,
                        refines=json.loads(self.refines) if self.refines else None,
                        confirmed_at=self.confirmed_at, confirmed_mono_ns=self.confirmed_mono_ns,
                        run_id=self.run, boot_id=self.boot, time_quality="unknown",
                        failure_occurred_at=None))

    def insert(self, con):
        utc(self.confirmed_at)
        integer(self.confirmed_mono_ns)
        con.execute("""INSERT INTO recovery_events
            (id,marker,generation,source,target,scope,previous,following,refines,confirmed_at,body)
            VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                    (self.id, key(self.trigger), self.generation, *self.subject,
                     self.previous, self.following, self.refines, self.confirmed_at, self.body))


@dataclass(frozen=True)
class RecoveryBatch:
    generation: str
    run: str
    markers: tuple[Marker, ...]

    def match(self, con):
        matches = 0
        for marker in self.markers:
            saved = con.execute("SELECT body FROM recovery_events WHERE id=?", (marker.id,)).fetchone()
            if saved is not None:
                if saved[0] != marker.body:
                    return "conflict"
                matches += 1
        if matches == len(self.markers):
            return "same"
        return "partial" if matches else "absent"

    def insert(self, con):
        for marker in self.markers:
            marker.insert(con)


def known(con, marker):
    return con.execute("SELECT 1 FROM recovery_events WHERE id=?", (marker.id,)).fetchone() is not None


def open_marker(con, generation, subject, previous):
    return con.execute("""SELECT r.id FROM recovery_events r
        WHERE r.generation=? AND (r.source,r.target,r.scope)=(?,?,?)
          AND r.previous=? AND r.following IS NULL
          AND NOT EXISTS (SELECT 1 FROM recovery_events next WHERE next.refines=r.id)
        ORDER BY r.serial DESC LIMIT 1""", (generation, *subject, previous)).fetchone()


def retain(con, cutoff, witnessed):
    rows = con.execute("""SELECT r.serial FROM recovery_events r
        WHERE r.confirmed_at<? AND r.serial<=?
          AND NOT EXISTS (SELECT 1 FROM recovery_events next WHERE next.refines=r.id)
        ORDER BY r.confirmed_at,r.serial LIMIT 32""", (cutoff, witnessed)).fetchall()
    con.executemany("DELETE FROM recovery_events WHERE serial=?", rows)
    return len(rows)
