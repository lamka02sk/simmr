-- One row per transcript item, keyed by the session and its stable, dense index.
-- Written by session.item_completed and session.item_updated; a needs-you item takes its
-- index from needs_you.raised and is read through `needs_you` for its current state.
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

CREATE INDEX transcript_items_turn ON transcript_items (host, session, turn);
