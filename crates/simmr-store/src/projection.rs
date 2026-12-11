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

use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use simmr_proto::{
    ChatId, HostId, NeedsYouId, NeedsYouOwner, NeedsYouRef, PermissionDecision, RecordedAnswer,
    SessionId, SessionRef,
};

use crate::aggregate::Aggregate;
use crate::envelope::{Change, Envelope, StoredEvent};
use crate::error::StoreError;
use crate::event::Event;
use crate::payload::{ItemContent, ItemPlace, SessionOwner};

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

/// Encodes a value as MessagePack with named fields, for a projection column.
fn pack<T: Serialize>(value: &T, what: &'static str) -> Result<Vec<u8>, StoreError> {
    rmp_serde::to_vec_named(value).map_err(|source| StoreError::Encode { what, source })
}

/// Converts a count to the integer SQLite stores.
fn count(value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::Corrupt(format!("{value} does not fit an i64")))
}

/// A host id written relative to the daemon that wrote the event: `0` is the event's host.
fn resolve_host(event_host: HostId, named: HostId) -> HostId {
    if named == HostId::LOCAL {
        event_host
    } else {
        named
    }
}

fn chat_of(aggregate: Aggregate) -> Result<ChatId, StoreError> {
    match aggregate {
        Aggregate::Chat(id) => Ok(id),
        other => Err(StoreError::Corrupt(format!("chat event on {other:?}"))),
    }
}

fn session_of(aggregate: Aggregate) -> Result<SessionId, StoreError> {
    match aggregate {
        Aggregate::Session(id) => Ok(id),
        other => Err(StoreError::Corrupt(format!("session event on {other:?}"))),
    }
}

fn needs_you_of(aggregate: Aggregate) -> Result<NeedsYouId, StoreError> {
    match aggregate {
        Aggregate::NeedsYou(id) => Ok(id),
        other => Err(StoreError::Corrupt(format!("needs-you event on {other:?}"))),
    }
}

/// The session an event about it is keyed by: the envelope's host and the aggregate id.
fn session_ref(envelope: &Envelope) -> Result<SessionRef, StoreError> {
    Ok(SessionRef::new(
        envelope.host,
        session_of(envelope.aggregate)?,
    ))
}

/// The session a needs-you item's place names, with its relative host resolved.
fn place_session(envelope: &Envelope, place: &ItemPlace) -> SessionRef {
    SessionRef::new(
        resolve_host(envelope.host, place.session.host),
        place.session.id,
    )
}

/// The columns of a needs-you owner.
fn owner_columns(owner: &NeedsYouOwner) -> (&'static str, [u8; 16]) {
    match owner {
        NeedsYouOwner::Chat(id) => ("chat", id.as_uuid().into_bytes()),
    }
}

/// Moves the chat that owns `session` to the front of the sidebar.
fn touch_chat(conn: &Connection, session: SessionRef, at: i64) -> Result<(), StoreError> {
    conn.execute(
        "UPDATE chats SET activity_ms = ?1
         WHERE id = (SELECT owner_id FROM sessions WHERE host = ?2 AND id = ?3)",
        params![
            at,
            i64::from(session.host.get()),
            session.id.as_uuid().into_bytes().as_slice()
        ],
    )?;
    Ok(())
}

/// The columns of a needs-you row an answer or void needs.
struct NeedsYouRow {
    state: String,
    owner_kind: String,
    owner_id: Vec<u8>,
    session_host: Option<u32>,
    session: Option<Vec<u8>>,
}

fn needs_you_row(
    conn: &Connection,
    host: HostId,
    id: NeedsYouId,
) -> Result<Option<NeedsYouRow>, StoreError> {
    conn.query_row(
        "SELECT state, owner_kind, owner_id, session_host, session
         FROM needs_you WHERE host = ?1 AND id = ?2",
        params![i64::from(host.get()), id.as_uuid().into_bytes().as_slice()],
        |r| {
            Ok(NeedsYouRow {
                state: r.get(0)?,
                owner_kind: r.get(1)?,
                owner_id: r.get(2)?,
                session_host: r.get(3)?,
                session: r.get(4)?,
            })
        },
    )
    .optional()
    .map_err(StoreError::from)
}

/// The session a needs-you row was raised in, if any.
fn row_session(row: &NeedsYouRow) -> Result<Option<SessionRef>, StoreError> {
    match (row.session_host, row.session.as_deref()) {
        (Some(host), Some(session)) => Ok(Some(SessionRef::new(
            HostId::new(host),
            SessionId::from_uuid(uuid_from(session)?),
        ))),
        _ => Ok(None),
    }
}

/// After an item closed: put its session back in the turn when nothing else waits, and
/// move its chat to the front of the sidebar.
fn after_needs_you_closed(conn: &Connection, row: &NeedsYouRow, at: i64) -> Result<(), StoreError> {
    if let (Some(host), Some(session)) = (row.session_host, row.session.as_deref()) {
        let open: i64 = conn.query_row(
            "SELECT count(*) FROM needs_you
             WHERE session_host = ?1 AND session = ?2 AND state = 'open'",
            params![host, session],
            |r| r.get(0),
        )?;
        if open == 0 {
            conn.execute(
                "UPDATE sessions SET state = 'in_turn', updated_ms = ?1
                 WHERE host = ?2 AND id = ?3 AND state = 'waiting'",
                params![at, host, session],
            )?;
        }
    }
    conn.execute(
        "UPDATE chats SET activity_ms = ?1 WHERE id = ?2",
        params![at, row.owner_id.as_slice()],
    )?;
    Ok(())
}

/// The state column reads `answered` or `voided`; the typed error names it.
fn closed_state(state: &str) -> Result<&'static str, StoreError> {
    match state {
        "answered" => Ok("answered"),
        "voided" => Ok("voided"),
        other => Err(StoreError::Corrupt(format!("needs-you state {other:?}"))),
    }
}

/// Applies one event to the projections and reports what changed.
///
/// Runs inside the transaction that appended the event, or inside a rebuild batch. The
/// table above says what each event does.
pub(crate) fn apply(
    conn: &Connection,
    stored: &StoredEvent,
    changes: &mut Vec<Change>,
) -> Result<(), StoreError> {
    let env = &stored.envelope;
    let at = env.at.get();
    match &stored.event {
        Event::ChatCreated(p) => {
            let chat = chat_of(env.aggregate)?;
            let host = resolve_host(env.host, p.host);
            conn.execute(
                "INSERT INTO chats (id, title, host, config, created_ms, activity_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
                params![
                    chat.as_uuid().into_bytes().as_slice(),
                    p.title,
                    i64::from(host.get()),
                    pack(&p.config, "chat config")?,
                    at
                ],
            )?;
            changes.push(Change::Chat(chat));
        }
        Event::ChatRenamed(p) => {
            let chat = chat_of(env.aggregate)?;
            conn.execute(
                "UPDATE chats SET title = ?1 WHERE id = ?2",
                params![p.title, chat.as_uuid().into_bytes().as_slice()],
            )?;
            changes.push(Change::Chat(chat));
        }
        Event::ChatArchived(_) => {
            let chat = chat_of(env.aggregate)?;
            conn.execute(
                "UPDATE chats SET archived = 1 WHERE id = ?1",
                params![chat.as_uuid().into_bytes().as_slice()],
            )?;
            changes.push(Change::ChatArchived(chat));
        }
        Event::MessageSent(_) => {
            let chat = chat_of(env.aggregate)?;
            conn.execute(
                "UPDATE chats SET activity_ms = ?1 WHERE id = ?2",
                params![at, chat.as_uuid().into_bytes().as_slice()],
            )?;
            changes.push(Change::Chat(chat));
        }
        Event::SessionAttached(p) => {
            let chat = chat_of(env.aggregate)?;
            let session = SessionRef::new(resolve_host(env.host, p.session.host), p.session.id);
            conn.execute(
                "UPDATE chats SET session_host = ?1, session_id = ?2 WHERE id = ?3",
                params![
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice(),
                    chat.as_uuid().into_bytes().as_slice()
                ],
            )?;
            changes.push(Change::Chat(chat));
            // The chat's view gained a session, which the session change carries.
            changes.push(Change::Session(session));
        }
        Event::ChatConfigSet(p) => {
            let chat = chat_of(env.aggregate)?;
            conn.execute(
                "UPDATE chats SET config = ?1 WHERE id = ?2",
                params![
                    pack(&p.config, "chat config")?,
                    chat.as_uuid().into_bytes().as_slice()
                ],
            )?;
            changes.push(Change::Chat(chat));
        }

        Event::SessionStarted(p) => {
            let session = session_ref(env)?;
            let (owner_kind, owner_id) = match p.owner {
                SessionOwner::Chat(id) => ("chat", id),
            };
            conn.execute(
                "INSERT INTO sessions
                   (host, id, owner_kind, owner_id, native_id, config, state,
                    started_ms, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'ready', ?7, ?7)",
                params![
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice(),
                    owner_kind,
                    owner_id.as_uuid().into_bytes().as_slice(),
                    p.native_id,
                    pack(&p.config, "session config")?,
                    at
                ],
            )?;
            changes.push(Change::Session(session));
        }
        Event::SessionResumed(p) => {
            let session = session_ref(env)?;
            conn.execute(
                "UPDATE sessions SET state = 'ready', native_id = coalesce(?1, native_id),
                                     updated_ms = ?2
                 WHERE host = ?3 AND id = ?4",
                params![
                    p.native_id,
                    at,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice()
                ],
            )?;
            changes.push(Change::Session(session));
        }
        Event::SessionConfigChanged(p) => {
            let session = session_ref(env)?;
            conn.execute(
                "UPDATE sessions SET config = ?1, updated_ms = ?2 WHERE host = ?3 AND id = ?4",
                params![
                    pack(&p.config, "session config")?,
                    at,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice()
                ],
            )?;
            changes.push(Change::Session(session));
        }
        Event::TurnStarted(p) => {
            let session = session_ref(env)?;
            conn.execute(
                "INSERT INTO turns (host, session, idx, started_ms) VALUES (?1, ?2, ?3, ?4)",
                params![
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice(),
                    i64::from(p.turn.get()),
                    at
                ],
            )?;
            conn.execute(
                "UPDATE sessions SET state = 'in_turn', updated_ms = ?1 WHERE host = ?2 AND id = ?3",
                params![
                    at,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice()
                ],
            )?;
            touch_chat(conn, session, at)?;
            changes.push(Change::Session(session));
        }
        Event::ItemCompleted(p) => {
            let session = session_ref(env)?;
            conn.execute(
                "INSERT INTO transcript_items
                   (host, session, idx, turn, at_ms, kind, content, needs_you)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL)",
                params![
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice(),
                    i64::from(p.idx.get()),
                    i64::from(p.turn.get()),
                    p.at.get(),
                    p.content.tag(),
                    pack(&p.content, "item content")?
                ],
            )?;
            let (messages, tool_calls) = match &p.content {
                ItemContent::User { .. } => (1, 0),
                ItemContent::ToolCall(_) => (0, 1),
                _ => (0, 0),
            };
            conn.execute(
                "UPDATE sessions SET messages = messages + ?1, tool_calls = tool_calls + ?2,
                                     updated_ms = ?3
                 WHERE host = ?4 AND id = ?5",
                params![
                    messages,
                    tool_calls,
                    at,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice()
                ],
            )?;
            changes.push(Change::ItemAppended {
                session,
                idx: p.idx,
            });
        }
        Event::ItemUpdated(p) => {
            let session = session_ref(env)?;
            let updated = conn.execute(
                "UPDATE transcript_items SET content = ?1
                 WHERE host = ?2 AND session = ?3 AND idx = ?4",
                params![
                    pack(&p.content, "item content")?,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice(),
                    i64::from(p.idx.get())
                ],
            )?;
            if updated == 0 {
                return Err(StoreError::Corrupt(format!(
                    "item {} of session {} was never appended",
                    p.idx, session.id
                )));
            }
            changes.push(Change::ItemUpdated {
                session,
                idx: p.idx,
            });
        }
        Event::UsageRecorded(p) => {
            let session = session_ref(env)?;
            let usage = p.usage;
            // Tokens add, like the session's sums, so a second reading for the same turn
            // is not lost. Cost is one value per turn and keeps the latest reading.
            conn.execute(
                "UPDATE turns SET input_tokens = input_tokens + ?1,
                                  output_tokens = output_tokens + ?2,
                                  cache_read_tokens = cache_read_tokens + ?3,
                                  cache_write_tokens = cache_write_tokens + ?4,
                                  reasoning_tokens = reasoning_tokens + ?5,
                                  cost = ?6
                 WHERE host = ?7 AND session = ?8 AND idx = ?9",
                params![
                    count(usage.input)?,
                    count(usage.output)?,
                    count(usage.cache_read)?,
                    count(usage.cache_write)?,
                    count(usage.reasoning)?,
                    pack(&p.cost, "turn cost")?,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice(),
                    i64::from(p.turn.get())
                ],
            )?;
            let (context_used, context_window) = match p.context {
                Some(context) => (Some(count(context.used)?), Some(count(context.window)?)),
                None => (None, None),
            };
            let cost = match p.cost {
                crate::payload::TurnCost::Reported { usd, .. } => Some(usd.get()),
                crate::payload::TurnCost::Lost | crate::payload::TurnCost::NotReported => None,
            };
            conn.execute(
                "UPDATE sessions SET
                   input_tokens = input_tokens + ?1, output_tokens = output_tokens + ?2,
                   cache_read_tokens = cache_read_tokens + ?3,
                   cache_write_tokens = cache_write_tokens + ?4,
                   reasoning_tokens = reasoning_tokens + ?5,
                   context_used = coalesce(?6, context_used),
                   context_window = coalesce(?7, context_window),
                   cost_usd_micros = CASE WHEN ?8 IS NULL THEN cost_usd_micros
                                          ELSE coalesce(cost_usd_micros, 0) + ?8 END,
                   updated_ms = ?9
                 WHERE host = ?10 AND id = ?11",
                params![
                    count(usage.input)?,
                    count(usage.output)?,
                    count(usage.cache_read)?,
                    count(usage.cache_write)?,
                    count(usage.reasoning)?,
                    context_used,
                    context_window,
                    cost,
                    at,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice()
                ],
            )?;
            changes.push(Change::Session(session));
        }
        Event::LimitsObserved(_) => {}
        Event::SessionCompacted(p) => {
            let session = session_ref(env)?;
            conn.execute(
                "UPDATE sessions
                 SET context_used = CASE WHEN context_window IS NULL
                                         THEN context_used ELSE ?1 END,
                     updated_ms = ?2
                 WHERE host = ?3 AND id = ?4",
                params![
                    count(p.after)?,
                    at,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice()
                ],
            )?;
            changes.push(Change::Session(session));
        }
        Event::TurnEnded(p) => {
            let session = session_ref(env)?;
            let duration = count(p.duration_ms)?;
            conn.execute(
                "UPDATE turns SET ended_ms = ?1, end_reason = ?2, duration_ms = ?3
                 WHERE host = ?4 AND session = ?5 AND idx = ?6",
                params![
                    at,
                    p.reason.tag(),
                    duration,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice(),
                    i64::from(p.turn.get())
                ],
            )?;
            conn.execute(
                "UPDATE sessions SET turns = turns + 1, working_ms = working_ms + ?1,
                                     state = 'ready', updated_ms = ?2
                 WHERE host = ?3 AND id = ?4",
                params![
                    duration,
                    at,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice()
                ],
            )?;
            touch_chat(conn, session, at)?;
            changes.push(Change::Session(session));
        }
        Event::SessionSuspended(_) | Event::SessionLost(_) | Event::SessionEnded(_) => {
            let session = session_ref(env)?;
            let state = match &stored.event {
                Event::SessionSuspended(_) => "suspended",
                Event::SessionLost(_) => "lost",
                _ => "ended",
            };
            conn.execute(
                "UPDATE sessions SET state = ?1, updated_ms = ?2 WHERE host = ?3 AND id = ?4",
                params![
                    state,
                    at,
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice()
                ],
            )?;
            changes.push(Change::Session(session));
        }

        Event::NeedsYouRaised(p) => {
            let item = needs_you_of(env.aggregate)?;
            let reference = NeedsYouRef::new(env.host, item);
            let (owner_kind, owner_id) = owner_columns(&p.owner);
            let (session_host, session_id, turn, item_idx) = match p.place {
                Some(place) => {
                    let session = place_session(env, &place);
                    (
                        Some(i64::from(session.host.get())),
                        Some(session.id.as_uuid().into_bytes().to_vec()),
                        Some(i64::from(place.turn.get())),
                        Some(i64::from(place.item.get())),
                    )
                }
                None => (None, None, None, None),
            };
            conn.execute(
                "INSERT INTO needs_you
                   (host, id, session_host, session, turn, item_idx, owner_kind, owner_id,
                    asker, raised_ms, kind, state)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'open')",
                params![
                    i64::from(env.host.get()),
                    item.as_uuid().into_bytes().as_slice(),
                    session_host,
                    session_id.as_deref(),
                    turn,
                    item_idx,
                    owner_kind,
                    owner_id.as_slice(),
                    p.asker,
                    at,
                    pack(&p.kind, "needs-you kind")?
                ],
            )?;
            if let Some(place) = p.place {
                let session = place_session(env, &place);
                conn.execute(
                    "INSERT INTO transcript_items
                       (host, session, idx, turn, at_ms, kind, content, needs_you)
                     VALUES (?1, ?2, ?3, ?4, ?5, 'needs_you', NULL, ?6)",
                    params![
                        i64::from(session.host.get()),
                        session.id.as_uuid().into_bytes().as_slice(),
                        i64::from(place.item.get()),
                        i64::from(place.turn.get()),
                        at,
                        item.as_uuid().into_bytes().as_slice()
                    ],
                )?;
                conn.execute(
                    "UPDATE sessions SET state = 'waiting', updated_ms = ?1
                     WHERE host = ?2 AND id = ?3",
                    params![
                        at,
                        i64::from(session.host.get()),
                        session.id.as_uuid().into_bytes().as_slice()
                    ],
                )?;
                changes.push(Change::ItemAppended {
                    session,
                    idx: place.item,
                });
                changes.push(Change::Session(session));
            }
            changes.push(Change::NeedsYouOpened(reference));
        }
        Event::NeedsYouAnswered(p) => {
            let item = needs_you_of(env.aggregate)?;
            let reference = NeedsYouRef::new(env.host, item);
            let row = needs_you_row(conn, env.host, item)?
                .ok_or(StoreError::NeedsYouUnknown(reference))?;
            if row.state != "open" {
                return Err(StoreError::NeedsYouNotOpen {
                    item: reference,
                    state: closed_state(&row.state)?,
                });
            }
            conn.execute(
                "UPDATE needs_you
                 SET state = 'answered', answered_by = ?1, answered_ms = ?2, answer = ?3
                 WHERE host = ?4 AND id = ?5",
                params![
                    pack(&p.by, "answerer")?,
                    at,
                    pack(&p.answer, "recorded answer")?,
                    i64::from(env.host.get()),
                    item.as_uuid().into_bytes().as_slice()
                ],
            )?;
            if let RecordedAnswer::Permission(PermissionDecision::AllowAlways { matcher }) =
                &p.answer
            {
                conn.execute(
                    "INSERT INTO permission_rules
                       (created_by, host, scope_kind, scope_id, matcher, created_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        env.event_id.as_uuid().into_bytes().as_slice(),
                        i64::from(env.host.get()),
                        row.owner_kind,
                        row.owner_id.as_slice(),
                        pack(matcher, "permission rule")?,
                        at
                    ],
                )?;
            }
            after_needs_you_closed(conn, &row, at)?;
            changes.push(Change::NeedsYouClosed(reference));
            if let Some(session) = row_session(&row)? {
                changes.push(Change::Session(session));
            }
            changes.push(Change::Chat(ChatId::from_uuid(uuid_from(&row.owner_id)?)));
        }
        Event::NeedsYouVoided(p) => {
            let item = needs_you_of(env.aggregate)?;
            let reference = NeedsYouRef::new(env.host, item);
            let row = needs_you_row(conn, env.host, item)?
                .ok_or(StoreError::NeedsYouUnknown(reference))?;
            if row.state != "open" {
                return Err(StoreError::NeedsYouNotOpen {
                    item: reference,
                    state: closed_state(&row.state)?,
                });
            }
            conn.execute(
                "UPDATE needs_you SET state = 'voided', void_reason = ?1
                 WHERE host = ?2 AND id = ?3",
                params![
                    pack(&p.reason, "void reason")?,
                    i64::from(env.host.get()),
                    item.as_uuid().into_bytes().as_slice()
                ],
            )?;
            after_needs_you_closed(conn, &row, at)?;
            changes.push(Change::NeedsYouClosed(reference));
            if let Some(session) = row_session(&row)? {
                changes.push(Change::Session(session));
            }
            changes.push(Change::Chat(ChatId::from_uuid(uuid_from(&row.owner_id)?)));
        }
        Event::SettingsChanged(p) => {
            conn.execute(
                "INSERT INTO settings (key, value, changed_ms) VALUES (?1, ?2, ?3)
                 ON CONFLICT (key) DO UPDATE
                 SET value = excluded.value, changed_ms = excluded.changed_ms",
                params![p.setting.key().name(), pack(&p.setting, "setting")?, at],
            )?;
            changes.push(Change::Setting(p.setting.key()));
        }
    }
    Ok(())
}

/// Reads the UUID in `bytes`, for a row the projection wrote from a typed id.
fn uuid_from(bytes: &[u8]) -> Result<uuid::Uuid, StoreError> {
    uuid::Uuid::from_slice(bytes)
        .map_err(|_| StoreError::Corrupt(format!("id of {} bytes", bytes.len())))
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
