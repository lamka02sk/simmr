-- Permission rules the user made with "allow always": later matching calls in the same
-- scope are allowed without asking. Written by needs_you.answered with an AllowAlways answer;
-- the rule is named by the event that created it, which is also the `Actor::Rule` of every
-- answer it gives.
CREATE TABLE permission_rules (
  created_by  BLOB    PRIMARY KEY CHECK (length(created_by) = 16),  -- EventId
  host        INTEGER NOT NULL,   -- the host that applies the rule
  scope_kind  TEXT    NOT NULL CHECK (scope_kind IN ('chat')),
  scope_id    BLOB    NOT NULL CHECK (length(scope_id) = 16),
  matcher     BLOB    NOT NULL,   -- MessagePack RuleMatcher
  created_ms  INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE INDEX permission_rules_scope ON permission_rules (host, scope_kind, scope_id);
