-- user_version = 1

-- table blobs
CREATE TABLE blobs (
  hash        BLOB    PRIMARY KEY CHECK (length(hash) = 32),  -- SHA-256 of the raw bytes
  size        INTEGER NOT NULL CHECK (size >= 0),             -- raw size in bytes
  created_ms  INTEGER NOT NULL,                               -- for the GC grace period
  compressed  BLOB    NOT NULL                                -- zstd of the raw bytes
) STRICT, WITHOUT ROWID;
