CREATE TABLE metadata (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), generation TEXT NOT NULL);
CREATE TABLE observations (
    id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    target TEXT NOT NULL,
    scope TEXT NOT NULL,
    planned INTEGER NOT NULL,
    last_planned INTEGER NOT NULL CHECK(last_planned >= planned),
    acquired TEXT,
    verified INTEGER NOT NULL CHECK(verified IN (0,1)),
    retention_at TEXT,
    time_quality TEXT CHECK(time_quality IN ('verified','unknown','discontinuous')),
    observed_state TEXT NOT NULL CHECK(observed_state IN ('normal','abnormal','unknown')),
    body TEXT NOT NULL
);
CREATE INDEX retention ON observations(retention_at, id);
CREATE INDEX lookup_subject_acquired ON observations(source,target,scope,acquired);
CREATE TABLE checkpoints (
    source TEXT NOT NULL,
    target TEXT NOT NULL,
    scope TEXT NOT NULL,
    latest TEXT NOT NULL REFERENCES observations(id),
    success TEXT REFERENCES observations(id),
    PRIMARY KEY(source,target,scope)
);
CREATE INDEX checkpoint_latest ON checkpoints(latest);
CREATE INDEX checkpoint_success ON checkpoints(success);
CREATE TABLE events (
    id TEXT PRIMARY KEY,
    observation TEXT NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    body TEXT NOT NULL
);
CREATE INDEX events_observation ON events(observation);
PRAGMA user_version = 1;
