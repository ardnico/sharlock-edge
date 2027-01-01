CREATE TABLE journal_progress (
    source TEXT NOT NULL,
    target TEXT NOT NULL,
    scope TEXT NOT NULL,
    stream TEXT NOT NULL,
    restore_generation TEXT NOT NULL,
    journal_generation TEXT NOT NULL,
    checkpoint TEXT,
    cursor TEXT,
    anchor TEXT REFERENCES observations(id),
    stalls INTEGER NOT NULL CHECK(stalls BETWEEN 0 AND 3),
    CHECK((checkpoint IS NULL AND cursor IS NULL AND anchor IS NULL)
       OR (checkpoint IS NOT NULL AND cursor IS NOT NULL AND anchor IS NOT NULL)),
    PRIMARY KEY(source,target,scope)
);
CREATE INDEX journal_anchor ON journal_progress(anchor);
CREATE TABLE journal_batches (
    observation TEXT PRIMARY KEY REFERENCES observations(id) ON DELETE CASCADE,
    stream TEXT NOT NULL,
    journal_generation TEXT NOT NULL,
    prior_checkpoint TEXT,
    checkpoint TEXT NOT NULL,
    continuity TEXT NOT NULL CHECK(continuity IN ('continuous','gap'))
);
