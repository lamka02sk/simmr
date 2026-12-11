-- One row per agent session, keyed by the host that runs it. Feeds chat stats and the
-- session state shown with a chat. Written by session.* events and by needs_you.raised,
-- answered and voided, which move a session between `in_turn` and `waiting`.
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

CREATE INDEX sessions_owner ON sessions (owner_kind, owner_id);
