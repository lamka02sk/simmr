-- The journal and the tables that are not projections: they are never rebuilt and never
-- derived from events. Projection tables are created from `projections/*.sql` instead, so a
-- projection change is a rebuild, not a migration.

-- The append-only event log. One row per event, in append order.
CREATE TABLE journal (
  pos         INTEGER PRIMARY KEY AUTOINCREMENT,          -- local append order; never reused
  host        INTEGER NOT NULL CHECK (host >= 0),         -- origin host; 0 = this daemon
  origin_pos  INTEGER NOT NULL CHECK (origin_pos >= 1),   -- pos in the origin's journal
  event_id    BLOB    NOT NULL UNIQUE CHECK (length(event_id) = 16),  -- UUID v7
  at_ms       INTEGER NOT NULL,                           -- origin wall clock, display only
  agg_kind    INTEGER NOT NULL CHECK (agg_kind >= 1),         -- AggKind code
  agg_id      BLOB    NOT NULL CHECK (length(agg_id) = 16),
  agg_seq     INTEGER NOT NULL CHECK (agg_seq >= 1),      -- version of that aggregate
  kind        TEXT    NOT NULL,                           -- 'session.item_completed'
  schema      INTEGER NOT NULL CHECK (schema >= 1),       -- payload schema of that kind
  actor       BLOB    NOT NULL,                           -- MessagePack Actor
  cause       BLOB    CHECK (cause IS NULL OR length(cause) = 16),  -- CommandId
  payload     BLOB    NOT NULL,                           -- MessagePack, named fields
  CHECK (host <> 0 OR origin_pos = pos),
  UNIQUE (host, origin_pos),
  UNIQUE (host, agg_kind, agg_id, agg_seq)
) STRICT;

CREATE INDEX journal_kind ON journal (kind, pos);

-- Daemon-level facts: daemon id, home binding, projection versions, clean shutdown.
CREATE TABLE meta (
  key    TEXT PRIMARY KEY,
  value  ANY  NOT NULL
) STRICT;

-- Agent processes the daemon started, for reaping orphans after a crash.
CREATE TABLE processes (
  pid         INTEGER NOT NULL,
  start_time  INTEGER NOT NULL,   -- from /proc/<pid>/stat, so a reused pid is not mistaken
  pgid        INTEGER NOT NULL,
  session     BLOB    NOT NULL CHECK (length(session) = 16),
  PRIMARY KEY (pid, start_time)
) STRICT;

-- Commands already applied, so a retried request is answered without applying it twice.
CREATE TABLE applied_commands (
  command_id  BLOB    PRIMARY KEY CHECK (length(command_id) = 16),
  at_ms       INTEGER NOT NULL,
  reply       BLOB    NOT NULL    -- MessagePack reply sent the first time
) STRICT;

CREATE INDEX applied_commands_at ON applied_commands (at_ms);

-- Which journal events refer to which blob, for blob garbage collection.
CREATE TABLE blob_refs (
  hash  BLOB    NOT NULL CHECK (length(hash) = 32),
  pos   INTEGER NOT NULL REFERENCES journal (pos) ON DELETE CASCADE,
  PRIMARY KEY (hash, pos)
) STRICT, WITHOUT ROWID;

CREATE INDEX blob_refs_pos ON blob_refs (pos);
