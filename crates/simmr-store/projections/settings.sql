-- Current value of each setting. Written by settings.changed.
CREATE TABLE settings (
  key         TEXT    PRIMARY KEY,   -- SettingKey::name
  value       BLOB    NOT NULL,      -- MessagePack Setting
  changed_ms  INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
