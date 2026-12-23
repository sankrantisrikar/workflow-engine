CREATE TABLE IF NOT EXISTS definitions (
  name    TEXT    NOT NULL,
  version INTEGER NOT NULL,
  body    TEXT    NOT NULL,
  PRIMARY KEY (name, version)
) WITHOUT ROWID;

-- The truth. Everything about a run follows from these rows.
CREATE TABLE IF NOT EXISTS events (
  run_id TEXT    NOT NULL,
  seq    INTEGER NOT NULL,
  body   TEXT    NOT NULL,
  PRIMARY KEY (run_id, seq)
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS events_no_update BEFORE UPDATE ON events
BEGIN SELECT RAISE(ABORT, 'the history is append-only'); END;
CREATE TRIGGER IF NOT EXISTS events_no_delete BEFORE DELETE ON events
BEGIN SELECT RAISE(ABORT, 'the history is append-only'); END;

-- Two lookup tables, calculated from the events. They answer "what is ready?" and
-- "which runs exist?" without reading every history.
CREATE TABLE IF NOT EXISTS open_tasks (
  run_id TEXT    NOT NULL,
  task   TEXT    NOT NULL,
  kind   TEXT    NOT NULL,
  status TEXT    NOT NULL,  -- ready or running
  due    INTEGER NOT NULL,  -- ready: may start from here. running: the lease ends here.
  PRIMARY KEY (run_id, task)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS open_tasks_due ON open_tasks (status, due, run_id, task, kind);

CREATE TABLE IF NOT EXISTS runs (
  run_id     TEXT    PRIMARY KEY,
  workflow   TEXT    NOT NULL,
  version    INTEGER NOT NULL,
  status     TEXT    NOT NULL,
  started_at INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS runs_started ON runs (started_at);
