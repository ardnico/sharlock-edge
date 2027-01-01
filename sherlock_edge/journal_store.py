"""Journal writes are called inside the ordinary observation transaction."""

from hashlib import sha256
from pathlib import Path
import sqlite3
from uuid import uuid4

SCHEMA = Path(__file__).with_name("journal.sql")


def installed(con):
    tables, = con.execute("""SELECT count(*) FROM sqlite_schema WHERE type='table'
        AND name IN ('journal_progress','journal_batches')""").fetchone()
    if tables == 1:
        raise sqlite3.DatabaseError("incomplete journal schema")
    return tables == 2


def create(con, budget):
    con.executescript("BEGIN IMMEDIATE;\n" + SCHEMA.read_text(encoding="utf-8"))
    budget.check()
    con.commit()


def read(con, subject, generation):
    row = con.execute("""SELECT stream,restore_generation,journal_generation,checkpoint,cursor,anchor,stalls
        FROM journal_progress WHERE (source,target,scope)=(?,?,?)""", subject).fetchone()
    if row is None:
        predecessor = con.execute("""SELECT 1 FROM journal_progress
            WHERE (source,target)=(?,?) AND checkpoint IS NOT NULL LIMIT 1""",
            subject[:2]).fetchone()
        if predecessor:
            return dict(stream=None, current_restore=False, generation=None, id=None,
                        cursor=None, anchor=None, stalls=0, reset=True)
        return None
    stream, restore, journal, checkpoint, cursor, anchor, stalls = row
    return dict(stream=stream, current_restore=restore == generation, generation=journal,
                id=checkpoint, cursor=cursor, anchor=anchor, stalls=stalls)


def snapshot(con):
    if not installed(con):
        return []
    return [list(row) for row in con.execute("""SELECT p.* FROM journal_progress p
            ORDER BY p.source,p.target,p.scope""")]


def valid(con):
    if not installed(con):
        return True
    return con.execute("""SELECT 1 FROM journal_progress p
        JOIN observations o ON o.id=p.anchor
        LEFT JOIN journal_batches b ON b.observation=p.anchor
        WHERE (p.source,p.target,p.scope) != (o.source,o.target,o.scope)
           OR b.checkpoint IS NOT p.checkpoint OR b.stream IS NOT p.stream
           OR b.journal_generation IS NOT p.journal_generation
           OR json_extract(o.id,'$[0]') IS NOT p.restore_generation
           OR json_extract(o.body,'$.result.journal_checkpoint.candidate_cursor') IS NOT p.cursor
        LIMIT 1""").fetchone() is None


def prior_matches(saved, result):
    checkpoint = result["journal_checkpoint"]
    if checkpoint is None:
        return True
    if checkpoint["prior_checkpoint_id"] != (saved["id"] if saved else None):
        return False
    return (checkpoint["continuity"] != "continuous"
            or (saved and saved["current_restore"] and saved["id"] is not None
                and saved["stream"] == checkpoint["stream_id"]))


def persist(con, entry, data, saved, event):
    result = data["result"]
    proposal = result["journal_checkpoint"] if result else None
    sample = data["journal_sample"]
    if proposal is None and sample is None and (
            not saved or not result or result["read_started_mono_ns"] is None):
        return saved
    stream = proposal["stream_id"] if proposal else sample[0] if sample else saved["stream"]
    same = saved and saved["current_restore"] and saved["stream"] == stream
    continuing = (proposal is not None and proposal["continuity"] == "continuous")
    rows = result["records"] if result else []
    if result and result["reason_code"] == "anchor_lost":
        event("journal_gap", gap(con, saved, result))
    # Retain the last real anchor when an attempted reset has no baseline.
    if proposal is None and saved is not None and not same:
        return saved
    cursor = saved["cursor"] if same else None
    checkpoint = saved["id"] if same else None
    anchor = saved["anchor"] if same else None
    generation = saved["generation"] if same else None
    stalls = 0
    if sample and sample[1]:
        stalls = min(3, (saved["stalls"] if same else 0) + 1)
    if proposal and (rows or not continuing):
        if not continuing:
            generation = uuid4().hex
        # Identity derives from the immutable acquisition key, never the cursor.
        checkpoint = sha256(entry.id.encode("utf-8")).hexdigest()
        cursor, anchor = proposal["candidate_cursor"], entry.id
    if generation is None:
        generation = uuid4().hex
    if proposal:
        con.execute("INSERT INTO journal_batches VALUES(?,?,?,?,?,?)",
                    (entry.id, stream, generation, proposal["prior_checkpoint_id"],
                     checkpoint, proposal["continuity"]))
        if not continuing:
            event("journal_gap", gap(con, saved, result))
        for index, row in enumerate(rows):
            event("journal_entry", dict(row_index=index, row=row), index=index)
    if stalls >= 3:
        event("journal_stalled", dict(consecutive_attempts=stalls))
    con.execute("""INSERT INTO journal_progress VALUES(?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(source,target,scope) DO UPDATE SET stream=excluded.stream,
        restore_generation=excluded.restore_generation,journal_generation=excluded.journal_generation,
        checkpoint=excluded.checkpoint,cursor=excluded.cursor,anchor=excluded.anchor,stalls=excluded.stalls""",
        (*entry.subject, stream, entry.generation, generation, checkpoint, cursor, anchor, stalls))
    return dict(stream=stream, current_restore=True, generation=generation, id=checkpoint, cursor=cursor,
                anchor=anchor, stalls=stalls)


def gap(con, saved, result):
    anchor = saved["anchor"] if saved else None
    row = con.execute("SELECT acquired FROM observations WHERE id=?", (anchor,)).fetchone()
    return dict(last_confirmed_at=row[0] if row else None, detected_at=result["acquired_at"],
                bounds=[None, None], cause="unknown")
