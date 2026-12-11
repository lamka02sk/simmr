//! Projection tables: derived from the journal, never written any other way, rebuildable.
//!
//! Each projection is one SQL file in `projections/` and a version number. Changing a
//! projection's table means editing its file and bumping its version; at start the store
//! sees the version in `meta` differ, drops every projection, creates them again and
//! replays the journal (see [`Store::rebuild_projections`](crate::Store::rebuild_projections)).
//! All projections rebuild together, so they never disagree with each other.
//!
//! # Projectors
//!
//! A projector applies one event to the projection tables, inside the transaction that
//! appended it. It is a pure function of the event (with its envelope) and the rows already
//! there: no clock, no I/O, no ids generated. That is what makes a rebuild produce the same
//! rows as the live path, which the rebuild-equivalence test checks.
//!
//! What each event does to the tables. "Activity" is `chats.activity_ms`, set to the event's
//! time; host-owned rows are keyed by the envelope's host.
//!
//! | Event | Tables |
//! | --- | --- |
//! | `chat.created` | insert `chats` (activity = created) |
//! | `chat.renamed` | `chats.title` |
//! | `chat.archived` | `chats.archived = 1` |
//! | `chat.message_sent` | activity |
//! | `chat.session_attached` | `chats.session_host`, `session_id` |
//! | `chat.config_set` | `chats.config` |
//! | `session.started` | insert `sessions` (state `ready`) |
//! | `session.resumed` | `sessions.state = 'ready'`, `native_id` when given |
//! | `session.config_changed` | `sessions.config` |
//! | `session.turn_started` | insert `turns`; `sessions.state = 'in_turn'`; activity |
//! | `session.item_completed` | insert `transcript_items`; `sessions.messages` or `tool_calls` + 1 |
//! | `session.item_updated` | replace `transcript_items.content` |
//! | `session.usage_recorded` | `turns` tokens and cost; `sessions` token and cost sums, context |
//! | `session.limits_observed` | nothing |
//! | `session.compacted` | `sessions.context_used = after` |
//! | `session.turn_ended` | `turns` end; `sessions.turns` + 1, `working_ms`, state `ready`; activity |
//! | `session.suspended`, `.lost`, `.ended` | `sessions.state` |
//! | `needs_you.raised` | insert `needs_you` (open), keyed by the envelope's host and the aggregate id; with a place, also a `needs_you` transcript item at that index and the session's state `waiting` |
//! | `needs_you.answered` | close `needs_you` as answered; insert `permission_rules` for "allow always"; with a place, the session's state back to `in_turn` when none of its items stays open; activity |
//! | `needs_you.voided` | close `needs_you` as voided; session state as for answered |
//! | `settings.changed` | upsert `settings` |
//!
//! Every write also reports a [`Change`] for the hub.
//!
//! A session named in an [`ItemPlace`](crate::payload::ItemPlace) with host `0` is the
//! envelope's host: host ids in payloads are relative to the daemon that wrote them.
//!
//! **First answer wins.** `needs_you.answered` and `needs_you.voided` require the item to
//! be open. For an answered or voided item the projector fails with
//! [`StoreError::NeedsYouNotOpen`], and for an item never raised with
//! [`StoreError::NeedsYouUnknown`], which rolls back the whole commit. This check is what
//! makes the first answer win and refuses a late one; the aggregate version does not,
//! because the engine assigns the next version to whichever answer it handles second.

use std::collections::BTreeMap;

use rusqlite::Connection;
use rusqlite::types::Value;

use crate::envelope::{Change, StoredEvent};
use crate::error::StoreError;
use crate::event::Event;

/// One projection: a table, the SQL that creates it, and the version of that SQL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Projection {
    /// The table's name.
    pub name: &'static str,
    /// The version of `sql`. Bump it with any change to the file.
    pub version: u32,
    /// The SQL that creates the table and its indexes.
    pub sql: &'static str,
}

/// Every projection, in creation order. Tables referenced by others come first; they are
/// dropped in the reverse order.
pub const PROJECTIONS: &[Projection] = &[
    Projection {
        name: "chats",
        version: 1,
        sql: include_str!("../projections/chats.sql"),
    },
    Projection {
        name: "sessions",
        version: 1,
        sql: include_str!("../projections/sessions.sql"),
    },
    Projection {
        name: "turns",
        version: 1,
        sql: include_str!("../projections/turns.sql"),
    },
    Projection {
        name: "transcript_items",
        version: 1,
        sql: include_str!("../projections/transcript_items.sql"),
    },
    Projection {
        name: "needs_you",
        version: 1,
        sql: include_str!("../projections/needs_you.sql"),
    },
    Projection {
        name: "permission_rules",
        version: 1,
        sql: include_str!("../projections/permission_rules.sql"),
    },
    Projection {
        name: "settings",
        version: 1,
        sql: include_str!("../projections/settings.sql"),
    },
];

/// The `meta` key that holds a projection's version.
fn version_key(projection: &Projection) -> String {
    format!("projection_version.{}", projection.name)
}

/// Whether any projection is missing or at another version than this build's.
pub(crate) fn needs_rebuild(conn: &Connection) -> Result<bool, StoreError> {
    let mut stmt = conn.prepare("SELECT value FROM meta WHERE key = ?1")?;
    for projection in PROJECTIONS {
        let version: Option<i64> = stmt
            .query_row([version_key(projection)], |r| r.get(0))
            .map(Some)
            .or_else(|err| match err {
                rusqlite::Error::QueryReturnedNoRows => Ok(None),
                err => Err(err),
            })?;
        if version != Some(i64::from(projection.version)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Drops every projection table and creates it empty, and forgets the recorded versions,
/// so an interrupted rebuild is started again on the next open.
pub(crate) fn recreate(conn: &Connection) -> Result<(), StoreError> {
    conn.execute("DELETE FROM meta WHERE key LIKE 'projection_version.%'", [])?;
    for projection in PROJECTIONS.iter().rev() {
        conn.execute_batch(&format!("DROP TABLE IF EXISTS {}", projection.name))?;
    }
    for projection in PROJECTIONS {
        conn.execute_batch(projection.sql)?;
    }
    Ok(())
}

/// Records that every projection is at this build's version.
pub(crate) fn mark_current(conn: &Connection) -> Result<(), StoreError> {
    let mut stmt = conn.prepare("INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)")?;
    for projection in PROJECTIONS {
        stmt.execute(rusqlite::params![
            version_key(projection),
            i64::from(projection.version)
        ])?;
    }
    Ok(())
}

/// Applies one event to the projections and reports what changed.
///
/// Runs inside the transaction that appended the event, or inside a rebuild batch. The
/// table above says what each event does.
pub(crate) fn apply(
    _conn: &Connection,
    stored: &StoredEvent,
    _changes: &mut Vec<Change>,
) -> Result<(), StoreError> {
    match &stored.event {
        Event::LimitsObserved(_) => Ok(()),
        Event::ChatCreated(_)
        | Event::ChatRenamed(_)
        | Event::ChatArchived(_)
        | Event::MessageSent(_)
        | Event::SessionAttached(_)
        | Event::ChatConfigSet(_) => Err(StoreError::NotImplemented("the chats projector")),
        Event::SessionStarted(_)
        | Event::SessionResumed(_)
        | Event::SessionConfigChanged(_)
        | Event::TurnStarted(_)
        | Event::UsageRecorded(_)
        | Event::SessionCompacted(_)
        | Event::TurnEnded(_)
        | Event::SessionSuspended(_)
        | Event::SessionLost(_)
        | Event::SessionEnded(_) => Err(StoreError::NotImplemented("the sessions projector")),
        Event::ItemCompleted(_) | Event::ItemUpdated(_) => {
            Err(StoreError::NotImplemented("the transcript projector"))
        }
        Event::NeedsYouRaised(_) | Event::NeedsYouAnswered(_) | Event::NeedsYouVoided(_) => {
            Err(StoreError::NotImplemented("the needs-you projector"))
        }
        Event::SettingsChanged(_) => Err(StoreError::NotImplemented("the settings projector")),
    }
}

/// Every row of every projection table, for comparing two states of the projections.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProjectionDump {
    /// Rows per table, keyed by table name. Rows are sorted by all their columns, so two
    /// dumps of the same contents compare equal whatever order the rows were written in.
    pub tables: BTreeMap<&'static str, Vec<Vec<Value>>>,
}

/// Reads every projection table in full.
pub(crate) fn dump(conn: &Connection) -> Result<ProjectionDump, StoreError> {
    let mut tables = BTreeMap::new();
    for projection in PROJECTIONS {
        let stmt = conn.prepare(&format!("SELECT * FROM {}", projection.name))?;
        let columns = stmt.column_count();
        let order: Vec<String> = (1..=columns).map(|i| i.to_string()).collect();
        drop(stmt);
        let mut stmt = conn.prepare(&format!(
            "SELECT * FROM {} ORDER BY {}",
            projection.name,
            order.join(", ")
        ))?;
        let rows = stmt
            .query_map([], |row| {
                (0..columns).map(|i| row.get::<_, Value>(i)).collect()
            })?
            .collect::<Result<Vec<Vec<Value>>, _>>()?;
        tables.insert(projection.name, rows);
    }
    Ok(ProjectionDump { tables })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::migrate::{JOURNAL_MIGRATIONS, migrate};

    fn journal() -> Connection {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        migrate(&mut conn, JOURNAL_MIGRATIONS, None).unwrap();
        conn
    }

    #[test]
    fn each_file_creates_the_table_it_is_named_after() {
        let names: HashSet<_> = PROJECTIONS.iter().map(|p| p.name).collect();
        assert_eq!(names.len(), PROJECTIONS.len());

        let conn = Connection::open_in_memory().unwrap();
        for projection in PROJECTIONS {
            conn.execute_batch(projection.sql).unwrap();
            let tables: Vec<String> = conn
                .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY rowid")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(tables.last().map(String::as_str), Some(projection.name));
        }
    }

    /// FNV-1a, enough to notice an edit.
    fn fnv1a(bytes: &[u8]) -> u64 {
        bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
        })
    }

    /// Pins each projection's SQL to its version. Editing a file changes its hash: bump the
    /// projection's version so existing databases rebuild it, then update the hash here.
    #[test]
    fn projection_sql_is_pinned_to_its_version() {
        let actual: Vec<_> = PROJECTIONS
            .iter()
            .map(|p| (p.name, p.version, fnv1a(p.sql.as_bytes())))
            .collect();
        let pinned: &[(&str, u32, u64)] = &[
            ("chats", 1, 0xf71c_a301_0d31_35f1),
            ("sessions", 1, 0x3458_71f9_43fc_2bf2),
            ("turns", 1, 0xaa8d_5ee7_0686_89b9),
            ("transcript_items", 1, 0xd52f_a89c_66c6_4d83),
            ("needs_you", 1, 0x6e2d_7574_f018_49dd),
            ("permission_rules", 1, 0xe42c_d6ce_8387_b0f1),
            ("settings", 1, 0x90fd_397e_d154_755d),
        ];
        assert_eq!(
            actual, pinned,
            "a projection's SQL changed: bump its version and update the pinned hash"
        );
    }

    #[test]
    fn recreating_twice_and_marking_versions_settles() {
        let conn = journal();
        assert!(needs_rebuild(&conn).unwrap());
        recreate(&conn).unwrap();
        assert!(needs_rebuild(&conn).unwrap(), "not current until marked");
        mark_current(&conn).unwrap();
        assert!(!needs_rebuild(&conn).unwrap());

        conn.execute(
            "UPDATE meta SET value = 0 WHERE key = 'projection_version.turns'",
            [],
        )
        .unwrap();
        assert!(needs_rebuild(&conn).unwrap());
        recreate(&conn).unwrap();
        mark_current(&conn).unwrap();
        assert!(!needs_rebuild(&conn).unwrap());
    }

    #[test]
    fn a_dump_lists_every_projection_in_a_stable_order() {
        let conn = journal();
        recreate(&conn).unwrap();
        conn.execute_batch(
            "INSERT INTO settings VALUES ('b', x'02', 2);
             INSERT INTO settings VALUES ('a', x'01', 1);",
        )
        .unwrap();
        let dump = dump(&conn).unwrap();
        assert_eq!(dump.tables.len(), PROJECTIONS.len());
        let keys: Vec<_> = dump.tables["settings"]
            .iter()
            .map(|row| row[0].clone())
            .collect();
        assert_eq!(keys, [Value::Text("a".into()), Value::Text("b".into())]);
        assert!(dump.tables["chats"].is_empty());
    }
}
