-- user_version = 1

-- table applied_commands
CREATE TABLE applied_commands (
  command_id  BLOB    PRIMARY KEY CHECK (length(command_id) = 16),
  at_ms       INTEGER NOT NULL,
  reply       BLOB    NOT NULL    -- MessagePack reply sent the first time
) STRICT;

-- table blob_refs
CREATE TABLE blob_refs (
  hash  BLOB    NOT NULL CHECK (length(hash) = 32),
  pos   INTEGER NOT NULL REFERENCES journal (pos) ON DELETE CASCADE,
  PRIMARY KEY (hash, pos)
) STRICT, WITHOUT ROWID;

-- table chats
CREATE TABLE chats (
  id             BLOB    PRIMARY KEY CHECK (length(id) = 16),
  title          TEXT    NOT NULL,
  host           INTEGER NOT NULL CHECK (host >= 0),  -- where the chat's agent runs
  config         BLOB    NOT NULL,   -- MessagePack SessionConfig for the next turn
  session_host   INTEGER,            -- the session backing the chat, once attached
  session_id     BLOB    CHECK (session_id IS NULL OR length(session_id) = 16),
  created_ms     INTEGER NOT NULL,
  activity_ms    INTEGER NOT NULL,   -- last message, turn or answer; orders the sidebar
  archived       INTEGER NOT NULL DEFAULT 0 CHECK (archived IN (0, 1)),
  CHECK ((session_host IS NULL) = (session_id IS NULL))
) STRICT;

-- table journal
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

-- table meta
CREATE TABLE meta (
  key    TEXT PRIMARY KEY,
  value  ANY  NOT NULL
) STRICT;

-- table needs_you
CREATE TABLE needs_you (
  host          INTEGER NOT NULL,
  id            BLOB    NOT NULL CHECK (length(id) = 16),
  session_host  INTEGER,
  session       BLOB    CHECK (session IS NULL OR length(session) = 16),
  turn          INTEGER,
  item_idx      INTEGER,   -- its place in the session's transcript
  owner_kind    TEXT    NOT NULL CHECK (owner_kind IN ('chat')),
  owner_id      BLOB    NOT NULL CHECK (length(owner_id) = 16),
  asker         TEXT    NOT NULL,
  raised_ms     INTEGER NOT NULL,
  kind          BLOB    NOT NULL,   -- MessagePack NeedsYouKind
  state         TEXT    NOT NULL CHECK (state IN ('open', 'answered', 'voided')),
  answered_by   BLOB,               -- MessagePack Answerer
  answered_ms   INTEGER,
  answer        BLOB,               -- MessagePack RecordedAnswer; never a secret
  void_reason   BLOB,               -- MessagePack VoidReason
  PRIMARY KEY (host, id),
  CHECK ((session IS NULL) = (session_host IS NULL)),
  CHECK ((session IS NULL) = (turn IS NULL)),
  CHECK ((session IS NULL) = (item_idx IS NULL)),
  CHECK ((state = 'answered') = (answer IS NOT NULL)),
  CHECK ((answer IS NULL) = (answered_by IS NULL)),
  CHECK ((answer IS NULL) = (answered_ms IS NULL)),
  CHECK ((state = 'voided') = (void_reason IS NOT NULL))
) STRICT, WITHOUT ROWID;

-- table permission_rules
CREATE TABLE permission_rules (
  created_by  BLOB    PRIMARY KEY CHECK (length(created_by) = 16),  -- EventId
  host        INTEGER NOT NULL,   -- the host that applies the rule
  scope_kind  TEXT    NOT NULL CHECK (scope_kind IN ('chat')),
  scope_id    BLOB    NOT NULL CHECK (length(scope_id) = 16),
  matcher     BLOB    NOT NULL,   -- MessagePack RuleMatcher
  created_ms  INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

-- table processes
CREATE TABLE processes (
  pid         INTEGER NOT NULL,
  start_time  INTEGER NOT NULL,   -- from /proc/<pid>/stat, so a reused pid is not mistaken
  pgid        INTEGER NOT NULL,
  session     BLOB    NOT NULL CHECK (length(session) = 16),
  PRIMARY KEY (pid, start_time)
) STRICT;

-- table sessions
CREATE TABLE sessions (
  host                INTEGER NOT NULL CHECK (host >= 0),
  id                  BLOB    NOT NULL CHECK (length(id) = 16),
  owner_kind          TEXT    NOT NULL CHECK (owner_kind IN ('chat')),
  owner_id            BLOB    NOT NULL CHECK (length(owner_id) = 16),
  native_id           TEXT,   -- the agent's own session id, once known
  config              BLOB    NOT NULL,  -- MessagePack SessionConfig in effect
  -- SessionState without `starting`, which is never journaled: a session is recorded
  -- once its agent process is up, and the hub reports `starting` from memory before that.
  state               TEXT    NOT NULL
    CHECK (state IN ('ready', 'in_turn', 'waiting', 'suspended', 'lost', 'ended')),
  context_used        INTEGER,
  context_window      INTEGER,
  turns               INTEGER NOT NULL DEFAULT 0,
  messages            INTEGER NOT NULL DEFAULT 0,  -- user messages
  tool_calls          INTEGER NOT NULL DEFAULT 0,
  working_ms          INTEGER NOT NULL DEFAULT 0,  -- sum of turn durations
  input_tokens        INTEGER NOT NULL DEFAULT 0,
  output_tokens       INTEGER NOT NULL DEFAULT 0,
  cache_read_tokens   INTEGER NOT NULL DEFAULT 0,
  cache_write_tokens  INTEGER NOT NULL DEFAULT 0,
  reasoning_tokens    INTEGER NOT NULL DEFAULT 0,
  cost_usd_micros     INTEGER,  -- sum of reported turn costs; NULL until one is reported
  started_ms          INTEGER NOT NULL,
  updated_ms          INTEGER NOT NULL,
  PRIMARY KEY (host, id),
  CHECK ((context_used IS NULL) = (context_window IS NULL))
) STRICT;

-- table settings
CREATE TABLE settings (
  key         TEXT    PRIMARY KEY,   -- SettingKey::name
  value       BLOB    NOT NULL,      -- MessagePack Setting
  changed_ms  INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

-- table transcript_items
CREATE TABLE transcript_items (
  host       INTEGER NOT NULL,
  session    BLOB    NOT NULL CHECK (length(session) = 16),
  idx        INTEGER NOT NULL CHECK (idx >= 0),
  turn       INTEGER NOT NULL CHECK (turn >= 0),
  at_ms      INTEGER NOT NULL,   -- when the item started
  kind       TEXT    NOT NULL
    CHECK (kind IN ('user', 'assistant', 'thinking', 'tool_call', 'needs_you', 'marker',
                    'error')),
  content    BLOB,               -- MessagePack ItemContent; NULL for kind 'needs_you'
  needs_you  BLOB    CHECK (needs_you IS NULL OR length(needs_you) = 16),
  PRIMARY KEY (host, session, idx),
  FOREIGN KEY (host, session) REFERENCES sessions (host, id),
  CHECK ((kind = 'needs_you') = (needs_you IS NOT NULL)),
  CHECK ((kind = 'needs_you') = (content IS NULL))
) STRICT, WITHOUT ROWID;

-- table turns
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

-- index applied_commands_at
CREATE INDEX applied_commands_at ON applied_commands (at_ms);

-- index blob_refs_pos
CREATE INDEX blob_refs_pos ON blob_refs (pos);

-- index chats_sidebar
CREATE INDEX chats_sidebar ON chats (archived, activity_ms DESC);

-- index journal_kind
CREATE INDEX journal_kind ON journal (kind, pos);

-- index needs_you_item
CREATE UNIQUE INDEX needs_you_item ON needs_you (session_host, session, item_idx)
  WHERE session IS NOT NULL;

-- index needs_you_open
CREATE INDEX needs_you_open ON needs_you (owner_kind, owner_id, raised_ms) WHERE state = 'open';

-- index permission_rules_scope
CREATE INDEX permission_rules_scope ON permission_rules (host, scope_kind, scope_id);

-- index sessions_owner
CREATE INDEX sessions_owner ON sessions (owner_kind, owner_id);

-- index transcript_items_turn
CREATE INDEX transcript_items_turn ON transcript_items (host, session, turn);
