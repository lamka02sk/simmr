-- One row per turn of a session: timings, how it ended, its tokens and cost.
-- Written by session.turn_started, session.usage_recorded and session.turn_ended.
CREATE TABLE turns (
  host                INTEGER NOT NULL,
  session             BLOB    NOT NULL CHECK (length(session) = 16),
  idx                 INTEGER NOT NULL CHECK (idx >= 0),
  started_ms          INTEGER NOT NULL,
  ended_ms            INTEGER,
  end_reason          TEXT
    CHECK (end_reason IN ('completed', 'interrupted', 'compaction', 'max_turns', 'failed')),
  duration_ms         INTEGER,  -- from the host's monotonic clock
  input_tokens        INTEGER NOT NULL DEFAULT 0,
  output_tokens       INTEGER NOT NULL DEFAULT 0,
  cache_read_tokens   INTEGER NOT NULL DEFAULT 0,
  cache_write_tokens  INTEGER NOT NULL DEFAULT 0,
  reasoning_tokens    INTEGER NOT NULL DEFAULT 0,
  cost                BLOB,     -- MessagePack TurnCost, once recorded
  PRIMARY KEY (host, session, idx),
  FOREIGN KEY (host, session) REFERENCES sessions (host, id),
  CHECK ((ended_ms IS NULL) = (end_reason IS NULL))
) STRICT, WITHOUT ROWID;
