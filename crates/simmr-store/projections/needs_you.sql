-- One row per needs-you item, open or closed, with its answer. The chat view reads the open
-- ones; the transcript reads each through its item. Written by needs_you.* events.
CREATE TABLE needs_you (
  host         INTEGER NOT NULL,
  id           BLOB    NOT NULL CHECK (length(id) = 16),
  session      BLOB    NOT NULL,
  item_idx     INTEGER NOT NULL,   -- its place in the session's transcript
  owner_kind   TEXT    NOT NULL CHECK (owner_kind IN ('chat')),
  owner_id     BLOB    NOT NULL CHECK (length(owner_id) = 16),
  asker        TEXT    NOT NULL,
  raised_ms    INTEGER NOT NULL,
  kind         BLOB    NOT NULL,   -- MessagePack NeedsYouKind
  state        TEXT    NOT NULL CHECK (state IN ('open', 'answered', 'voided')),
  answered_by  BLOB,               -- MessagePack Answerer
  answered_ms  INTEGER,
  answer       BLOB,               -- MessagePack RecordedAnswer; never a secret
  void_reason  BLOB,               -- MessagePack VoidReason
  PRIMARY KEY (host, id),
  FOREIGN KEY (host, session) REFERENCES sessions (host, id),
  CHECK ((state = 'answered') = (answer IS NOT NULL)),
  CHECK ((answer IS NULL) = (answered_by IS NULL)),
  CHECK ((answer IS NULL) = (answered_ms IS NULL)),
  CHECK ((state = 'voided') = (void_reason IS NOT NULL))
) STRICT, WITHOUT ROWID;

CREATE INDEX needs_you_open ON needs_you (owner_kind, owner_id, raised_ms) WHERE state = 'open';
CREATE UNIQUE INDEX needs_you_item ON needs_you (host, session, item_idx);
