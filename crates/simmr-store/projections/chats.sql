-- One row per chat: the sidebar's chat list and each chat's header and next-turn settings.
-- Written by chat.* events. Activity and open needs-you counts are read from `sessions`
-- and `needs_you`, not stored twice.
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

CREATE INDEX chats_sidebar ON chats (archived, activity_ms DESC);
