//! Topic readers: snapshots, deltas and transcript pages over the projections.
//!
//! Every read runs in one read transaction, so the rows it returns and the journal
//! position it reports are from the same commit. A topic's entity that does not exist is
//! reported as [`StoreError::TopicNotFound`], for chats and transcripts alike.

use std::collections::HashSet;
use std::path::Path;

use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::de::DeserializeOwned;
use simmr_proto::{
    ChatActivity, ChatDelta, ChatHeader, ChatRow, ChatSession, ChatStats, ContextUse, HostId,
    ItemBody, ItemIdx, ItemState, JournalPos, NeedsYou, NeedsYouOwner, NeedsYouRef, NeedsYouState,
    Resume, SessionConfig, SessionRef, SessionState, SidebarDelta, SidebarView, Timestamp, Topic,
    TopicDelta, TopicSnapshot, TranscriptDelta, TranscriptItem, TranscriptPage, TranscriptView,
    TranscriptWindow, TurnIdx, Usage, UsdMicros,
};
use uuid::Uuid;

use crate::envelope::{Change, Deltas};
use crate::error::StoreError;
use crate::journal;
use crate::payload::ItemContent;
use crate::store::BUSY_TIMEOUT;

/// Largest number of transcript items one read returns.
///
/// A client's `tail` or `limit` above it is clamped. A resume whose gap is larger falls
/// back to the newest `tail` items with `more_before = true`, so a subscription never has
/// to send a view larger than one frame.
pub const MAX_TRANSCRIPT_PAGE: u32 = 500;

/// A topic's whole view and the journal position it reflects.
#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    /// The last journal position the view includes; the subscription's `as_of`.
    pub as_of: JournalPos,
    /// The view.
    pub body: TopicSnapshot,
}

/// A read-only connection: snapshots, deltas, transcript pages and journal reads.
///
/// The daemon keeps a few, one per blocking thread. Each read runs in its own read
/// transaction, so the rows it returns and the journal position it reports are from the
/// same commit.
pub struct Reader {
    conn: Connection,
}

impl std::fmt::Debug for Reader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reader").finish_non_exhaustive()
    }
}

impl Reader {
    /// Opens a read-only connection to `simmr.db` at `path`.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`] if the file cannot be opened.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        Self::from_connection(Connection::open_with_flags(path, flags)?)
    }

    pub(crate) fn from_connection(conn: Connection) -> Result<Self, StoreError> {
        conn.busy_timeout(BUSY_TIMEOUT)?;
        conn.pragma_update(None, "query_only", true)?;
        Ok(Self { conn })
    }

    /// The journal's last position, or 0 when it is empty.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`] if the journal cannot be read.
    pub fn last_pos(&self) -> Result<JournalPos, StoreError> {
        journal::last_pos(&self.conn)
    }

    /// Up to `limit` journal events after `after`, in order and upcast to current schemas.
    ///
    /// Serves a host's journal stream to home (from its last mirrored position) and any
    /// consumer that catches up on events.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`], or a decoding error for a row this build cannot read.
    pub fn events_after(
        &self,
        after: JournalPos,
        limit: u32,
    ) -> Result<Vec<crate::StoredEvent>, StoreError> {
        journal::read_after(&self.conn, after, limit)
    }

    /// The whole view of a topic, as the subscription's first message.
    ///
    /// With `resume`, a transcript resubscription after a reconnect gets only the items
    /// after the one named, instead of the newest `tail`; when that gap is larger than
    /// [`MAX_TRANSCRIPT_PAGE`] it gets the newest `tail` items with `more_before = true`.
    /// Resume can leave an earlier item stale: a needs-you item at or before the named
    /// item that was answered while the client was away is not sent again, so the client
    /// reads it back when it pages. Other topics ignore `resume` and send their whole view.
    ///
    /// A transcript snapshot holds completed items only; the hub adds the items still
    /// streaming from its live buffer. The rows and `as_of` come from one read transaction.
    ///
    /// # Errors
    ///
    /// [`StoreError::TopicNotFound`] when the chat or session does not exist,
    /// [`StoreError::TopicNotStored`] for [`Topic::Agents`], which comes from probing.
    pub fn snapshot(&self, topic: &Topic, resume: Option<Resume>) -> Result<Snapshot, StoreError> {
        let tx = self.conn.unchecked_transaction()?;
        let as_of = journal::last_pos(&tx)?;
        let body = snapshot(&tx, topic, resume)?;
        Ok(Snapshot { as_of, body })
    }

    /// The deltas a subscriber to `topic` gets for the changes of one commit, in order,
    /// each carrying the whole new row, with the journal position those rows reflect.
    /// Changes that do not touch the topic yield nothing.
    ///
    /// Call it after the commit that produced `changes`. The rows and `as_of` are read in
    /// one read transaction, so a delta never carries a row newer than the position it
    /// reports. Streaming text deltas are not from the store.
    ///
    /// # Errors
    ///
    /// [`StoreError::TopicNotStored`] for [`Topic::Agents`].
    pub fn deltas(&self, topic: &Topic, changes: &[Change]) -> Result<Deltas, StoreError> {
        let tx = self.conn.unchecked_transaction()?;
        let as_of = journal::last_pos(&tx)?;
        let deltas = deltas(&tx, topic, changes)?;
        Ok(Deltas { as_of, deltas })
    }

    /// A page of completed transcript items before `window.before` (or the newest), oldest
    /// first, with whether older ones exist. Needs-you items carry their current state.
    ///
    /// `window.limit` is clamped to [`MAX_TRANSCRIPT_PAGE`]. The rows and the existence
    /// check come from one read transaction.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`], or a decoding error for a row this build cannot read.
    pub fn transcript_page(&self, window: &TranscriptWindow) -> Result<TranscriptPage, StoreError> {
        transcript_page(&self.conn, window)
    }
}

/// Reads a UUID column written from a typed id.
fn id_uuid(bytes: &[u8], what: &str) -> Result<Uuid, StoreError> {
    Uuid::from_slice(bytes)
        .map_err(|_| StoreError::Corrupt(format!("{what} of {} bytes", bytes.len())))
}

fn chat_id(bytes: &[u8]) -> Result<simmr_proto::ChatId, StoreError> {
    Ok(simmr_proto::ChatId::from_uuid(id_uuid(bytes, "chat id")?))
}

fn session_id(bytes: &[u8]) -> Result<simmr_proto::SessionId, StoreError> {
    Ok(simmr_proto::SessionId::from_uuid(id_uuid(
        bytes,
        "session id",
    )?))
}

fn needs_you_id(bytes: &[u8]) -> Result<simmr_proto::NeedsYouId, StoreError> {
    Ok(simmr_proto::NeedsYouId::from_uuid(id_uuid(
        bytes,
        "needs-you id",
    )?))
}

fn unpack<T: DeserializeOwned>(bytes: &[u8], what: &'static str) -> Result<T, StoreError> {
    rmp_serde::from_slice(bytes).map_err(|source| StoreError::Decode { what, source })
}

fn unsigned(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::Corrupt(format!("negative count {value}")))
}

fn session_state(text: &str) -> Result<SessionState, StoreError> {
    match text {
        "ready" => Ok(SessionState::Ready),
        "in_turn" => Ok(SessionState::InTurn),
        "waiting" => Ok(SessionState::Waiting),
        "suspended" => Ok(SessionState::Suspended),
        "lost" => Ok(SessionState::Lost),
        "ended" => Ok(SessionState::Ended),
        other => Err(StoreError::Corrupt(format!("session state {other:?}"))),
    }
}

/// The two bind values of a session key: its host and its id.
fn session_key(session: SessionRef) -> (i64, [u8; 16]) {
    (
        i64::from(session.host.get()),
        session.id.as_uuid().into_bytes(),
    )
}

/// A client's requested page size, clamped to [`MAX_TRANSCRIPT_PAGE`].
fn page_len(requested: u32) -> i64 {
    i64::from(requested.min(MAX_TRANSCRIPT_PAGE))
}

/// One chat row of the sidebar, before decoding.
struct RawChat {
    id: Vec<u8>,
    title: String,
    activity: i64,
    open: i64,
    state: Option<String>,
}

fn raw_chat(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawChat> {
    Ok(RawChat {
        id: row.get(0)?,
        title: row.get(1)?,
        activity: row.get(2)?,
        open: row.get(3)?,
        state: row.get(4)?,
    })
}

fn decode_chat_row(raw: RawChat) -> Result<ChatRow, StoreError> {
    let activity = if raw.open > 0 {
        ChatActivity::NeedsYou
    } else if raw.state.as_deref() == Some("in_turn") {
        ChatActivity::Working
    } else {
        ChatActivity::Idle
    };
    Ok(ChatRow {
        id: chat_id(&raw.id)?,
        title: raw.title,
        last_activity: Timestamp::new(raw.activity),
        activity,
        open_needs_you: u32::try_from(raw.open)
            .map_err(|_| StoreError::Corrupt(format!("open count {}", raw.open)))?,
    })
}

const CHAT_ROW: &str = "SELECT c.id, c.title, c.activity_ms,
        (SELECT count(*) FROM needs_you n
          WHERE n.owner_kind = 'chat' AND n.owner_id = c.id AND n.state = 'open'),
        (SELECT s.state FROM sessions s WHERE s.host = c.session_host AND s.id = c.session_id)
      FROM chats c";

fn read_chat_row(
    conn: &Connection,
    chat: simmr_proto::ChatId,
) -> Result<Option<ChatRow>, StoreError> {
    let sql = format!("{CHAT_ROW} WHERE c.id = ?1 AND c.archived = 0");
    let raw = conn
        .query_row(&sql, [chat.as_uuid().into_bytes().as_slice()], raw_chat)
        .optional()?;
    raw.map(decode_chat_row).transpose()
}

fn all_chat_rows(conn: &Connection) -> Result<Vec<ChatRow>, StoreError> {
    let sql = format!("{CHAT_ROW} WHERE c.archived = 0 ORDER BY c.activity_ms DESC, c.id");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map([], raw_chat)?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter().map(decode_chat_row).collect()
}

fn chat_archived(conn: &Connection, chat: simmr_proto::ChatId) -> Result<Option<bool>, StoreError> {
    let archived: Option<bool> = conn
        .query_row(
            "SELECT archived FROM chats WHERE id = ?1",
            [chat.as_uuid().into_bytes().as_slice()],
            |r| r.get(0),
        )
        .optional()?;
    Ok(archived)
}

/// The chat a session works for, if known.
fn session_owner(
    conn: &Connection,
    session: SessionRef,
) -> Result<Option<simmr_proto::ChatId>, StoreError> {
    let (host, id) = session_key(session);
    let owner: Option<Vec<u8>> = conn
        .query_row(
            "SELECT owner_id FROM sessions WHERE host = ?1 AND id = ?2",
            rusqlite::params![host, id.as_slice()],
            |r| r.get(0),
        )
        .optional()?;
    owner.as_deref().map(chat_id).transpose()
}

/// The chat a needs-you item belongs to, if known.
fn needs_you_owner(
    conn: &Connection,
    item: NeedsYouRef,
) -> Result<Option<simmr_proto::ChatId>, StoreError> {
    let owner: Option<Vec<u8>> = conn
        .query_row(
            "SELECT owner_id FROM needs_you WHERE host = ?1 AND id = ?2",
            rusqlite::params![
                i64::from(item.host.get()),
                item.id.as_uuid().into_bytes().as_slice()
            ],
            |r| r.get(0),
        )
        .optional()?;
    owner.as_deref().map(chat_id).transpose()
}

fn chat_view(
    conn: &Connection,
    chat: simmr_proto::ChatId,
) -> Result<Option<simmr_proto::ChatView>, StoreError> {
    let raw = conn
        .query_row(
            "SELECT title, config, created_ms, session_host, session_id FROM chats WHERE id = ?1",
            [chat.as_uuid().into_bytes().as_slice()],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, Option<u32>>(3)?,
                    r.get::<_, Option<Vec<u8>>>(4)?,
                ))
            },
        )
        .optional()?;
    let Some((title, config, created, session_host, session)) = raw else {
        return Ok(None);
    };
    let config: SessionConfig = unpack(&config, "chat config")?;
    let session = match (session_host, session) {
        (Some(host), Some(id)) => {
            let reference = SessionRef::new(HostId::new(host), session_id(&id)?);
            let state: Option<String> = conn
                .query_row(
                    "SELECT state FROM sessions WHERE host = ?1 AND id = ?2",
                    rusqlite::params![host, id],
                    |r| r.get(0),
                )
                .optional()?;
            state
                .map(|state| {
                    session_state(&state).map(|state| ChatSession {
                        session: reference,
                        state,
                    })
                })
                .transpose()?
        }
        _ => None,
    };
    let stats = match session {
        Some(session) => session_stats(conn, session.session)?,
        None => empty_stats(),
    };
    Ok(Some(simmr_proto::ChatView {
        header: ChatHeader {
            id: chat,
            title,
            created_at: Timestamp::new(created),
        },
        session,
        config,
        stats,
        needs_you: open_needs_you(conn, chat)?,
    }))
}

fn empty_stats() -> ChatStats {
    ChatStats {
        context: None,
        turns: 0,
        usage: Usage::default(),
        cost: None,
    }
}

fn session_stats(conn: &Connection, session: SessionRef) -> Result<ChatStats, StoreError> {
    let (host, id) = session_key(session);
    let raw = conn
        .query_row(
            "SELECT context_used, context_window, turns, input_tokens, output_tokens,
                    cache_read_tokens, cache_write_tokens, reasoning_tokens, cost_usd_micros
             FROM sessions WHERE host = ?1 AND id = ?2",
            rusqlite::params![host, id.as_slice()],
            |r| {
                Ok((
                    r.get::<_, Option<i64>>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, i64>(6)?,
                    r.get::<_, i64>(7)?,
                    r.get::<_, Option<i64>>(8)?,
                ))
            },
        )
        .optional()?;
    let Some((used, window, turns, input, output, read, write, reasoning, cost)) = raw else {
        return Ok(empty_stats());
    };
    let context = match (used, window) {
        (Some(used), Some(window)) => Some(ContextUse {
            used: unsigned(used)?,
            window: unsigned(window)?,
        }),
        _ => None,
    };
    Ok(ChatStats {
        context,
        turns: u32::try_from(turns).map_err(|_| StoreError::Corrupt(format!("turns {turns}")))?,
        usage: Usage {
            input: unsigned(input)?,
            output: unsigned(output)?,
            cache_read: unsigned(read)?,
            cache_write: unsigned(write)?,
            reasoning: unsigned(reasoning)?,
        },
        cost: cost.map(UsdMicros::new),
    })
}

/// One needs-you row, before decoding.
struct RawNeedsYou {
    host: u32,
    id: Vec<u8>,
    asker: String,
    raised: i64,
    kind: Vec<u8>,
    state: String,
    answered_by: Option<Vec<u8>>,
    answered: Option<i64>,
    answer: Option<Vec<u8>>,
    void_reason: Option<Vec<u8>>,
    owner: Vec<u8>,
}

fn raw_needs_you(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawNeedsYou> {
    Ok(RawNeedsYou {
        host: row.get(0)?,
        id: row.get(1)?,
        asker: row.get(2)?,
        raised: row.get(3)?,
        kind: row.get(4)?,
        state: row.get(5)?,
        answered_by: row.get(6)?,
        answered: row.get(7)?,
        answer: row.get(8)?,
        void_reason: row.get(9)?,
        owner: row.get(10)?,
    })
}

fn decode_needs_you(raw: RawNeedsYou) -> Result<NeedsYou, StoreError> {
    let missing = |what: &str| StoreError::Corrupt(format!("needs-you row has no {what}"));
    let state = match raw.state.as_str() {
        "open" => NeedsYouState::Open,
        "answered" => NeedsYouState::Answered {
            by: unpack(
                raw.answered_by
                    .as_deref()
                    .ok_or_else(|| missing("answerer"))?,
                "answerer",
            )?,
            at: Timestamp::new(raw.answered.ok_or_else(|| missing("answer time"))?),
            answer: unpack(
                raw.answer.as_deref().ok_or_else(|| missing("answer"))?,
                "recorded answer",
            )?,
        },
        "voided" => NeedsYouState::Voided {
            reason: unpack(
                raw.void_reason
                    .as_deref()
                    .ok_or_else(|| missing("void reason"))?,
                "void reason",
            )?,
        },
        other => return Err(StoreError::Corrupt(format!("needs-you state {other:?}"))),
    };
    Ok(NeedsYou {
        id: NeedsYouRef::new(HostId::new(raw.host), needs_you_id(&raw.id)?),
        owner: NeedsYouOwner::Chat(chat_id(&raw.owner)?),
        asker: raw.asker,
        raised_at: Timestamp::new(raw.raised),
        kind: unpack(&raw.kind, "needs-you kind")?,
        state,
    })
}

const NEEDS_YOU_ROW: &str = "SELECT host, id, asker, raised_ms, kind, state, answered_by,
        answered_ms, answer, void_reason, owner_id FROM needs_you";

fn needs_you_by_id(
    conn: &Connection,
    host: HostId,
    id: simmr_proto::NeedsYouId,
) -> Result<Option<NeedsYou>, StoreError> {
    let sql = format!("{NEEDS_YOU_ROW} WHERE host = ?1 AND id = ?2");
    let raw = conn
        .query_row(
            &sql,
            rusqlite::params![i64::from(host.get()), id.as_uuid().into_bytes().as_slice()],
            raw_needs_you,
        )
        .optional()?;
    raw.map(decode_needs_you).transpose()
}

fn open_needs_you(
    conn: &Connection,
    chat: simmr_proto::ChatId,
) -> Result<Vec<NeedsYou>, StoreError> {
    let sql = format!(
        "{NEEDS_YOU_ROW} WHERE owner_kind = 'chat' AND owner_id = ?1 AND state = 'open'
         ORDER BY raised_ms, id"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map([chat.as_uuid().into_bytes().as_slice()], raw_needs_you)?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter().map(decode_needs_you).collect()
}

/// One transcript row, before decoding.
struct RawItem {
    host: u32,
    idx: u32,
    turn: u32,
    at: i64,
    kind: String,
    content: Option<Vec<u8>>,
    needs_you: Option<Vec<u8>>,
}

const ITEM_ROW: &str = "SELECT host, session, idx, turn, at_ms, kind, content, needs_you
      FROM transcript_items";

/// A needs-you item's place columns: session host, session id and item index. All are
/// `None` for an item that belongs to no session.
type PlaceColumns = (Option<u32>, Option<Vec<u8>>, Option<u32>);

fn raw_item(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawItem> {
    Ok(RawItem {
        host: row.get(0)?,
        idx: row.get(2)?,
        turn: row.get(3)?,
        at: row.get(4)?,
        kind: row.get(5)?,
        content: row.get(6)?,
        needs_you: row.get(7)?,
    })
}

fn decode_item(conn: &Connection, raw: RawItem) -> Result<TranscriptItem, StoreError> {
    let body = if raw.kind == "needs_you" {
        let id = needs_you_id(raw.needs_you.as_deref().ok_or_else(|| {
            StoreError::Corrupt(format!("needs-you item {} has no id", raw.idx))
        })?)?;
        let item = needs_you_by_id(conn, HostId::new(raw.host), id)?
            .ok_or_else(|| StoreError::Corrupt(format!("needs-you item {id} was never raised")))?;
        ItemBody::NeedsYou(item)
    } else {
        let content: ItemContent = unpack(
            raw.content
                .as_deref()
                .ok_or_else(|| StoreError::Corrupt(format!("item {} has no content", raw.idx)))?,
            "item content",
        )?;
        match content {
            ItemContent::User { message, whisper } => ItemBody::User { message, whisper },
            ItemContent::Assistant { text } => ItemBody::Assistant { text },
            ItemContent::Thinking { text } => ItemBody::Thinking { text },
            ItemContent::ToolCall(call) => ItemBody::ToolCall(call),
            ItemContent::Marker(marker) => ItemBody::Marker(marker),
            ItemContent::Error { message } => ItemBody::Error { message },
        }
    };
    Ok(TranscriptItem {
        idx: ItemIdx::new(raw.idx),
        turn: TurnIdx::new(raw.turn),
        at: Timestamp::new(raw.at),
        state: ItemState::Complete,
        body,
    })
}

fn query_items<P: rusqlite::Params>(
    conn: &Connection,
    sql: &str,
    params: P,
) -> Result<Vec<TranscriptItem>, StoreError> {
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt
        .query_map(params, raw_item)?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    rows.into_iter().map(|raw| decode_item(conn, raw)).collect()
}

fn transcript_view(
    conn: &Connection,
    session: SessionRef,
    tail: u32,
    resume: Option<Resume>,
) -> Result<TranscriptView, StoreError> {
    let (host, id) = session_key(session);
    let tail = page_len(tail);
    let (items, more_before) = match resume {
        Some(Resume::AfterItem(after)) => {
            let after = i64::from(after.get());
            let newer: i64 = conn.query_row(
                "SELECT count(*) FROM transcript_items
                 WHERE host = ?1 AND session = ?2 AND idx > ?3",
                rusqlite::params![host, id.as_slice(), after],
                |r| r.get(0),
            )?;
            if newer > i64::from(MAX_TRANSCRIPT_PAGE) {
                let sql = format!(
                    "{ITEM_ROW} WHERE host = ?1 AND session = ?2 ORDER BY idx DESC LIMIT ?3"
                );
                let mut items =
                    query_items(conn, &sql, rusqlite::params![host, id.as_slice(), tail])?;
                items.reverse();
                (items, true)
            } else {
                let sql = format!(
                    "{ITEM_ROW} WHERE host = ?1 AND session = ?2 AND idx > ?3
                     ORDER BY idx LIMIT ?4"
                );
                (
                    query_items(
                        conn,
                        &sql,
                        rusqlite::params![
                            host,
                            id.as_slice(),
                            after,
                            i64::from(MAX_TRANSCRIPT_PAGE)
                        ],
                    )?,
                    false,
                )
            }
        }
        None => {
            let sql =
                format!("{ITEM_ROW} WHERE host = ?1 AND session = ?2 ORDER BY idx DESC LIMIT ?3");
            let mut items = query_items(conn, &sql, rusqlite::params![host, id.as_slice(), tail])?;
            items.reverse();
            let more_before = match items.first() {
                Some(first) => older_exist(conn, session, first.idx)?,
                None => {
                    let any: bool = conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM transcript_items
                                       WHERE host = ?1 AND session = ?2)",
                        rusqlite::params![host, id.as_slice()],
                        |r| r.get(0),
                    )?;
                    any
                }
            };
            (items, more_before)
        }
    };
    Ok(TranscriptView {
        session,
        items,
        more_before,
    })
}

fn older_exist(
    conn: &Connection,
    session: SessionRef,
    before: ItemIdx,
) -> Result<bool, StoreError> {
    let (host, id) = session_key(session);
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM transcript_items
                       WHERE host = ?1 AND session = ?2 AND idx < ?3)",
        rusqlite::params![host, id.as_slice(), i64::from(before.get())],
        |r| r.get(0),
    )?;
    Ok(exists)
}

fn transcript_page(
    conn: &Connection,
    window: &TranscriptWindow,
) -> Result<TranscriptPage, StoreError> {
    // One read transaction: the page and the existence check see the same commit.
    let tx = conn.unchecked_transaction()?;
    let (host, id) = session_key(window.session);
    let limit = page_len(window.limit);
    let mut items = match window.before {
        Some(before) => {
            let sql = format!(
                "{ITEM_ROW} WHERE host = ?1 AND session = ?2 AND idx < ?3
                 ORDER BY idx DESC LIMIT ?4"
            );
            query_items(
                &tx,
                &sql,
                rusqlite::params![host, id.as_slice(), i64::from(before.get()), limit],
            )?
        }
        None => {
            let sql =
                format!("{ITEM_ROW} WHERE host = ?1 AND session = ?2 ORDER BY idx DESC LIMIT ?3");
            query_items(&tx, &sql, rusqlite::params![host, id.as_slice(), limit])?
        }
    };
    items.reverse();
    let more_before = match items.first() {
        Some(first) => older_exist(&tx, window.session, first.idx)?,
        None => false,
    };
    Ok(TranscriptPage { items, more_before })
}

fn snapshot(
    conn: &Connection,
    topic: &Topic,
    resume: Option<Resume>,
) -> Result<TopicSnapshot, StoreError> {
    match topic {
        Topic::Agents => Err(StoreError::TopicNotStored(topic.clone())),
        Topic::Sidebar => Ok(TopicSnapshot::Sidebar(SidebarView {
            chats: all_chat_rows(conn)?,
        })),
        Topic::Chat(chat) => chat_view(conn, *chat)?
            .map(TopicSnapshot::Chat)
            .ok_or_else(|| StoreError::TopicNotFound(topic.clone())),
        Topic::Transcript { session, tail } => {
            let (host, id) = session_key(*session);
            let exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sessions WHERE host = ?1 AND id = ?2)",
                rusqlite::params![host, id.as_slice()],
                |r| r.get(0),
            )?;
            if !exists {
                return Err(StoreError::TopicNotFound(topic.clone()));
            }
            Ok(TopicSnapshot::Transcript(transcript_view(
                conn, *session, *tail, resume,
            )?))
        }
    }
}

fn deltas(
    conn: &Connection,
    topic: &Topic,
    changes: &[Change],
) -> Result<Vec<TopicDelta>, StoreError> {
    match topic {
        Topic::Agents => Err(StoreError::TopicNotStored(topic.clone())),
        Topic::Sidebar => sidebar_deltas(conn, changes),
        Topic::Chat(chat) => chat_deltas(conn, *chat, changes),
        Topic::Transcript { session, .. } => transcript_deltas(conn, *session, changes),
    }
}

fn sidebar_deltas(conn: &Connection, changes: &[Change]) -> Result<Vec<TopicDelta>, StoreError> {
    let mut out = Vec::new();
    let mut seen: HashSet<simmr_proto::ChatId> = HashSet::new();
    for change in changes {
        let chat = match change {
            Change::Chat(chat) | Change::ChatArchived(chat) => Some(*chat),
            Change::Session(session) => session_owner(conn, *session)?,
            Change::NeedsYouOpened(item) | Change::NeedsYouClosed(item) => {
                needs_you_owner(conn, *item)?
            }
            Change::ItemAppended { .. } | Change::ItemUpdated { .. } | Change::Setting(_) => None,
        };
        let Some(chat) = chat else { continue };
        if !seen.insert(chat) {
            continue;
        }
        match chat_archived(conn, chat)? {
            None => {}
            Some(true) => out.push(TopicDelta::Sidebar(SidebarDelta::ChatRemoved(chat))),
            Some(false) => {
                if let Some(row) = read_chat_row(conn, chat)? {
                    out.push(TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row)));
                }
            }
        }
    }
    Ok(out)
}

fn chat_deltas(
    conn: &Connection,
    chat: simmr_proto::ChatId,
    changes: &[Change],
) -> Result<Vec<TopicDelta>, StoreError> {
    let mut out = Vec::new();
    let mut header = false;
    let mut config = false;
    let mut stats = false;
    let mut session_changed = false;
    for change in changes {
        match change {
            Change::Chat(changed) | Change::ChatArchived(changed) if *changed == chat => {
                if let Some(view) = chat_view(conn, chat)? {
                    if !header {
                        out.push(TopicDelta::Chat(ChatDelta::HeaderChanged(view.header)));
                        header = true;
                    }
                    if !config {
                        out.push(TopicDelta::Chat(ChatDelta::ConfigChanged(view.config)));
                        config = true;
                    }
                }
            }
            Change::Session(session) => {
                if session_owner(conn, *session)? == Some(chat)
                    && let Some(view) = chat_view(conn, chat)?
                {
                    if !session_changed {
                        out.push(TopicDelta::Chat(ChatDelta::SessionChanged(view.session)));
                        session_changed = true;
                    }
                    if !stats {
                        out.push(TopicDelta::Chat(ChatDelta::StatsChanged(view.stats)));
                        stats = true;
                    }
                }
            }
            Change::NeedsYouOpened(item) => {
                if let Some(item) = changed_needs_you(conn, *item)?
                    && item.owner == NeedsYouOwner::Chat(chat)
                {
                    out.push(TopicDelta::Chat(ChatDelta::NeedsYouOpened(item)));
                }
            }
            Change::NeedsYouClosed(item) => {
                if let Some(item) = changed_needs_you(conn, *item)?
                    && item.owner == NeedsYouOwner::Chat(chat)
                {
                    out.push(TopicDelta::Chat(ChatDelta::NeedsYouClosed(item)));
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

fn changed_needs_you(conn: &Connection, item: NeedsYouRef) -> Result<Option<NeedsYou>, StoreError> {
    needs_you_by_id(conn, item.host, item.id)
}

fn transcript_deltas(
    conn: &Connection,
    session: SessionRef,
    changes: &[Change],
) -> Result<Vec<TopicDelta>, StoreError> {
    let mut out = Vec::new();
    // A needs-you item is both an appended item and a needs-you change; send it once.
    let mut sent: HashSet<(ItemIdx, bool)> = HashSet::new();
    for change in changes {
        let (item_session, idx, updated) = match change {
            Change::ItemAppended {
                session: changed,
                idx,
            }
            | Change::ItemUpdated {
                session: changed,
                idx,
            } if *changed == session => (
                Some(*changed),
                Some(*idx),
                matches!(change, Change::ItemUpdated { .. }),
            ),
            Change::NeedsYouOpened(item) | Change::NeedsYouClosed(item) => {
                let place: Option<PlaceColumns> = conn
                    .query_row(
                        "SELECT session_host, session, item_idx FROM needs_you
                         WHERE host = ?1 AND id = ?2",
                        rusqlite::params![
                            i64::from(item.host.get()),
                            item.id.as_uuid().into_bytes().as_slice()
                        ],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()?;
                match place {
                    Some((Some(host), Some(id), Some(idx))) => (
                        Some(SessionRef::new(HostId::new(host), session_id(&id)?)),
                        Some(ItemIdx::new(idx)),
                        matches!(change, Change::NeedsYouClosed(_)),
                    ),
                    _ => (None, None, false),
                }
            }
            _ => (None, None, false),
        };
        if item_session != Some(session) {
            continue;
        }
        let Some(idx) = idx else { continue };
        if !sent.insert((idx, updated)) {
            continue;
        }
        let (host, id) = session_key(session);
        let sql = format!("{ITEM_ROW} WHERE host = ?1 AND session = ?2 AND idx = ?3");
        let raw = conn
            .query_row(
                &sql,
                rusqlite::params![host, id.as_slice(), i64::from(idx.get())],
                raw_item,
            )
            .optional()?;
        if let Some(raw) = raw {
            let item = decode_item(conn, raw)?;
            out.push(TopicDelta::Transcript(if updated {
                TranscriptDelta::ItemUpdated(item)
            } else {
                TranscriptDelta::ItemAppended(item)
            }));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use simmr_proto::{
        AgentKind, Answerer, ChatView, Effort, EventId, ModelId, PermissionDecision,
        PermissionMode, RecordedAnswer, SessionId, ToolOutcome, VoidReason,
    };

    use super::*;
    use crate::actor::Actor;
    use crate::aggregate::{AggSeq, Aggregate};
    use crate::envelope::{Commit, NewEvent};
    use crate::event::Event;
    use crate::payload::{ChatCreated, ItemCompleted, SessionOwner, SessionStarted, TurnStarted};
    use crate::sample;

    fn commit(events: Vec<NewEvent>) -> Commit {
        Commit {
            events,
            applied: None,
        }
    }

    fn test_config() -> SessionConfig {
        SessionConfig {
            agent: AgentKind::ClaudeCode,
            model: ModelId("example-model".to_owned()),
            effort: Some(Effort::Medium),
            mode: PermissionMode::AskFirst,
        }
    }

    fn round_trip(body: &TopicSnapshot) {
        let bytes = rmp_serde::to_vec_named(body).unwrap();
        let back: TopicSnapshot = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(&back, body, "the proto codec reads the view back");
    }

    #[test]
    fn readers_see_the_journal_and_refuse_to_write() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::open(&dir.path().join("simmr.db")).unwrap();
        let reader = store.reader().unwrap();
        assert_eq!(reader.last_pos().unwrap(), JournalPos::new(0));
        assert!(
            reader
                .events_after(JournalPos::new(0), 10)
                .unwrap()
                .is_empty()
        );
        assert!(reader.conn.execute("DELETE FROM journal", []).is_err());

        let memory = crate::Store::open_in_memory().unwrap();
        let reader = memory.reader().unwrap();
        assert_eq!(reader.last_pos().unwrap(), JournalPos::new(0));
    }

    #[test]
    fn the_chat_snapshot_matches_the_proto_shape() {
        let events = sample::chat_sequence();
        let created = events
            .iter()
            .find(|event| matches!(event.event, Event::ChatCreated(_)))
            .unwrap()
            .at;
        let (_dir, store) = sample::seeded_store();
        let reader = store.reader().unwrap();

        let snapshot = reader.snapshot(&Topic::Chat(sample::CHAT), None).unwrap();
        assert_eq!(
            snapshot.as_of,
            JournalPos::new(i64::try_from(events.len()).unwrap())
        );
        let expected = ChatView {
            header: ChatHeader {
                id: sample::CHAT,
                title: "Fix the VAT rounding".to_owned(),
                created_at: created,
            },
            session: Some(ChatSession {
                session: SessionRef::new(HostId::LOCAL, sample::SESSION),
                state: SessionState::Ended,
            }),
            config: SessionConfig {
                effort: Some(Effort::High),
                ..test_config()
            },
            stats: ChatStats {
                context: Some(ContextUse {
                    used: 9_000,
                    window: 200_000,
                }),
                turns: 2,
                usage: Usage {
                    input: 1_200,
                    output: 800,
                    cache_read: 30_000,
                    cache_write: 4_000,
                    reasoning: 0,
                },
                cost: Some(UsdMicros::new(41_250)),
            },
            needs_you: vec![],
        };
        assert_eq!(snapshot.body, TopicSnapshot::Chat(expected));
        round_trip(&snapshot.body);

        assert!(matches!(
            reader.snapshot(&Topic::Chat(simmr_proto::ChatId::generate()), None),
            Err(StoreError::TopicNotFound(Topic::Chat(_)))
        ));
    }

    #[test]
    fn the_transcript_snapshot_keeps_stable_indices_and_pages() {
        let session = SessionRef::new(HostId::LOCAL, sample::SESSION);
        let (_dir, store) = sample::seeded_store();
        let reader = store.reader().unwrap();

        let snapshot = reader
            .snapshot(&Topic::Transcript { session, tail: 100 }, None)
            .unwrap();
        round_trip(&snapshot.body);
        let TopicSnapshot::Transcript(view) = snapshot.body else {
            panic!("wrong snapshot for a transcript");
        };
        let indices: Vec<u32> = view.items.iter().map(|item| item.idx.get()).collect();
        assert_eq!(indices, (0..9).collect::<Vec<_>>());
        assert!(!view.more_before);
        assert_eq!(view.session, session);
        assert!(matches!(
            &view.items[3].body,
            ItemBody::NeedsYou(NeedsYou {
                state: NeedsYouState::Answered { .. },
                ..
            })
        ));
        assert!(matches!(
            &view.items[5].body,
            ItemBody::NeedsYou(NeedsYou {
                state: NeedsYouState::Voided { .. },
                ..
            })
        ));
        match &view.items[2].body {
            ItemBody::ToolCall(call) => assert_eq!(call.outcome, Some(ToolOutcome::Ok)),
            other => panic!("expected the updated tool call, got {other:?}"),
        }

        let tail = reader
            .snapshot(&Topic::Transcript { session, tail: 2 }, None)
            .unwrap();
        let TopicSnapshot::Transcript(tail) = tail.body else {
            panic!("wrong snapshot");
        };
        assert_eq!(
            tail.items.iter().map(|i| i.idx.get()).collect::<Vec<_>>(),
            [7, 8]
        );
        assert!(tail.more_before);

        let resumed = reader
            .snapshot(
                &Topic::Transcript { session, tail: 2 },
                Some(Resume::AfterItem(ItemIdx::new(5))),
            )
            .unwrap();
        let TopicSnapshot::Transcript(resumed) = resumed.body else {
            panic!("wrong snapshot");
        };
        assert_eq!(
            resumed
                .items
                .iter()
                .map(|i| i.idx.get())
                .collect::<Vec<_>>(),
            [6, 7, 8]
        );

        let page = reader
            .transcript_page(&TranscriptWindow {
                session,
                before: Some(ItemIdx::new(5)),
                limit: 3,
            })
            .unwrap();
        assert_eq!(
            page.items.iter().map(|i| i.idx.get()).collect::<Vec<_>>(),
            [2, 3, 4]
        );
        assert!(page.more_before);

        let newest = reader
            .transcript_page(&TranscriptWindow {
                session,
                before: None,
                limit: 2,
            })
            .unwrap();
        assert_eq!(
            newest.items.iter().map(|i| i.idx.get()).collect::<Vec<_>>(),
            [7, 8]
        );
        assert!(newest.more_before);

        let missing = reader
            .snapshot(
                &Topic::Transcript {
                    session: SessionRef::new(HostId::LOCAL, SessionId::generate()),
                    tail: 10,
                },
                None,
            )
            .unwrap_err();
        assert!(matches!(
            missing,
            StoreError::TopicNotFound(Topic::Transcript { .. })
        ));
    }

    #[test]
    fn the_sidebar_lists_open_chats_and_a_delta_removes_an_archived_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = crate::Store::open(&dir.path().join("simmr.db")).unwrap();
        let events = sample::chat_sequence();
        let (archive, rest) = events.split_last().unwrap();
        assert!(matches!(archive.event, Event::ChatArchived(_)));
        for chunk in rest.chunks(3) {
            store.append(&commit(chunk.to_vec())).unwrap();
        }
        {
            let reader = store.reader().unwrap();
            let snapshot = reader.snapshot(&Topic::Sidebar, None).unwrap();
            let TopicSnapshot::Sidebar(view) = snapshot.body else {
                panic!("wrong snapshot for the sidebar");
            };
            assert_eq!(view.chats.len(), 1);
            let row = &view.chats[0];
            assert_eq!(row.id, sample::CHAT);
            assert_eq!(row.title, "Fix the VAT rounding");
            assert_eq!(row.open_needs_you, 0);
            assert_eq!(row.activity, ChatActivity::Idle);
        }

        let appended = store.append(&commit(vec![archive.clone()])).unwrap();
        let reader = store.reader().unwrap();
        let deltas = reader.deltas(&Topic::Sidebar, &appended.changes).unwrap();
        assert_eq!(
            deltas.deltas,
            [TopicDelta::Sidebar(SidebarDelta::ChatRemoved(sample::CHAT))]
        );
        assert_eq!(
            reader.snapshot(&Topic::Sidebar, None).unwrap().body,
            TopicSnapshot::Sidebar(SidebarView { chats: vec![] })
        );
    }

    #[test]
    fn an_attached_session_reaches_a_subscriber_as_a_delta() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = crate::Store::open(&dir.path().join("simmr.db")).unwrap();
        let chat = simmr_proto::ChatId::generate();
        let session = SessionId::generate();
        store
            .append(&commit(vec![
                NewEvent {
                    event_id: EventId::generate(),
                    at: Timestamp::new(1),
                    aggregate: Aggregate::Chat(chat),
                    agg_seq: AggSeq::new(1),
                    actor: Actor::Engine,
                    cause: None,
                    event: ChatCreated {
                        title: "chat".to_owned(),
                        host: HostId::LOCAL,
                        config: test_config(),
                    }
                    .into(),
                },
                NewEvent {
                    event_id: EventId::generate(),
                    at: Timestamp::new(2),
                    aggregate: Aggregate::Session(session),
                    agg_seq: AggSeq::new(1),
                    actor: Actor::Engine,
                    cause: None,
                    event: SessionStarted {
                        owner: SessionOwner::Chat(chat),
                        config: test_config(),
                        native_id: None,
                    }
                    .into(),
                },
            ]))
            .unwrap();

        let reader = store.reader().unwrap();
        let before = reader.snapshot(&Topic::Chat(chat), None).unwrap();
        let TopicSnapshot::Chat(mut view) = before.body else {
            panic!("wrong snapshot");
        };
        assert!(view.session.is_none());

        let appended = store
            .append(&commit(vec![NewEvent {
                event_id: EventId::generate(),
                at: Timestamp::new(3),
                aggregate: Aggregate::Chat(chat),
                agg_seq: AggSeq::new(2),
                actor: Actor::Engine,
                cause: None,
                event: crate::payload::SessionAttached {
                    session: SessionRef::new(HostId::LOCAL, session),
                }
                .into(),
            }]))
            .unwrap();
        let deltas = reader
            .deltas(&Topic::Chat(chat), &appended.changes)
            .unwrap();
        for delta in deltas.deltas {
            let TopicDelta::Chat(delta) = delta else {
                panic!("wrong delta family");
            };
            match delta {
                ChatDelta::HeaderChanged(header) => view.header = header,
                ChatDelta::SessionChanged(session) => view.session = session,
                ChatDelta::ConfigChanged(config) => view.config = config,
                ChatDelta::StatsChanged(stats) => view.stats = stats,
                ChatDelta::NeedsYouOpened(item) => view.needs_you.push(item),
                ChatDelta::NeedsYouClosed(item) => {
                    if let Some(slot) = view.needs_you.iter_mut().find(|i| i.id == item.id) {
                        *slot = item;
                    }
                }
            }
        }
        let fresh = reader.snapshot(&Topic::Chat(chat), None).unwrap();
        assert_eq!(TopicSnapshot::Chat(view), fresh.body);
    }

    #[test]
    fn a_second_answer_or_void_is_refused_and_writes_nothing() {
        let (_dir, mut store) = sample::seeded_store();
        let item = simmr_proto::NeedsYouId::from_uuid(uuid::Uuid::from_u128(1));
        let before = store.dump_projections().unwrap();
        let pos = store.reader().unwrap().last_pos().unwrap();

        let answer = NewEvent {
            event_id: EventId::generate(),
            at: Timestamp::new(9),
            aggregate: Aggregate::NeedsYou(item),
            agg_seq: AggSeq::new(3),
            actor: Actor::Engine,
            cause: None,
            event: crate::payload::NeedsYouAnswered {
                by: Answerer::Desktop,
                answer: RecordedAnswer::Permission(PermissionDecision::AllowOnce),
            }
            .into(),
        };
        let void = NewEvent {
            event_id: EventId::generate(),
            at: Timestamp::new(10),
            aggregate: Aggregate::NeedsYou(item),
            agg_seq: AggSeq::new(3),
            actor: Actor::Engine,
            cause: None,
            event: crate::payload::NeedsYouVoided {
                reason: VoidReason::Withdrawn,
            }
            .into(),
        };
        for event in [answer, void] {
            let err = store.append(&commit(vec![event])).unwrap_err();
            assert!(
                matches!(
                    err,
                    StoreError::NeedsYouNotOpen {
                        state: "answered",
                        ..
                    }
                ),
                "{err}"
            );
            assert_eq!(store.reader().unwrap().last_pos().unwrap(), pos);
            assert_eq!(store.dump_projections().unwrap(), before);
        }

        let unknown = NewEvent {
            event_id: EventId::generate(),
            at: Timestamp::new(11),
            aggregate: Aggregate::NeedsYou(simmr_proto::NeedsYouId::generate()),
            agg_seq: AggSeq::new(1),
            actor: Actor::Engine,
            cause: None,
            event: crate::payload::NeedsYouVoided {
                reason: VoidReason::Withdrawn,
            }
            .into(),
        };
        assert!(matches!(
            store.append(&commit(vec![unknown])),
            Err(StoreError::NeedsYouUnknown(_))
        ));
        assert_eq!(store.reader().unwrap().last_pos().unwrap(), pos);
        assert_eq!(store.dump_projections().unwrap(), before);
    }

    /// A store with one chat and session holding `count` completed items.
    fn long_store(count: u32) -> (tempfile::TempDir, crate::Store, SessionRef, Duration) {
        fn push(events: &mut Vec<NewEvent>, aggregate: Aggregate, seq: u32, event: Event) {
            let n = i64::try_from(events.len()).unwrap();
            events.push(NewEvent {
                event_id: EventId::generate(),
                at: Timestamp::new(1_000 + n),
                aggregate,
                agg_seq: AggSeq::new(seq),
                actor: Actor::Engine,
                cause: None,
                event,
            });
        }

        let dir = tempfile::tempdir().unwrap();
        let mut store = crate::Store::open(&dir.path().join("simmr.db")).unwrap();
        let chat = simmr_proto::ChatId::generate();
        let session = SessionId::generate();
        let mut events = Vec::new();
        push(
            &mut events,
            Aggregate::Chat(chat),
            1,
            ChatCreated {
                title: "long run".to_owned(),
                host: HostId::LOCAL,
                config: test_config(),
            }
            .into(),
        );
        push(
            &mut events,
            Aggregate::Session(session),
            1,
            SessionStarted {
                owner: SessionOwner::Chat(chat),
                config: test_config(),
                native_id: None,
            }
            .into(),
        );
        push(
            &mut events,
            Aggregate::Session(session),
            2,
            TurnStarted {
                turn: TurnIdx::new(0),
            }
            .into(),
        );
        for idx in 0..count {
            push(
                &mut events,
                Aggregate::Session(session),
                3 + idx,
                ItemCompleted {
                    idx: ItemIdx::new(idx),
                    turn: TurnIdx::new(0),
                    at: Timestamp::new(1_000 + i64::from(idx)),
                    content: ItemContent::Assistant {
                        text: format!("item {idx}"),
                    },
                }
                .into(),
            );
        }
        let started = Instant::now();
        store.append(&commit(events)).unwrap();
        let append = started.elapsed();
        (dir, store, SessionRef::new(HostId::LOCAL, session), append)
    }

    #[test]
    fn client_page_sizes_are_clamped() {
        assert_eq!(page_len(0), 0);
        assert_eq!(
            page_len(MAX_TRANSCRIPT_PAGE),
            i64::from(MAX_TRANSCRIPT_PAGE)
        );
        assert_eq!(
            page_len(MAX_TRANSCRIPT_PAGE + 1),
            i64::from(MAX_TRANSCRIPT_PAGE)
        );
        assert_eq!(page_len(u32::MAX), i64::from(MAX_TRANSCRIPT_PAGE));

        let (_dir, store, session, _) = long_store(600);
        let reader = store.reader().unwrap();

        let snapshot = reader
            .snapshot(
                &Topic::Transcript {
                    session,
                    tail: u32::MAX,
                },
                None,
            )
            .unwrap();
        let TopicSnapshot::Transcript(view) = snapshot.body else {
            panic!("wrong snapshot");
        };
        assert_eq!(view.items.len(), MAX_TRANSCRIPT_PAGE as usize);
        assert_eq!(view.items.first().unwrap().idx, ItemIdx::new(100));
        assert!(view.more_before);

        let resumed = reader
            .snapshot(
                &Topic::Transcript { session, tail: 100 },
                Some(Resume::AfterItem(ItemIdx::new(0))),
            )
            .unwrap();
        let TopicSnapshot::Transcript(resumed) = resumed.body else {
            panic!("wrong snapshot");
        };
        assert_eq!(resumed.items.len(), 100);
        assert_eq!(resumed.items.first().unwrap().idx, ItemIdx::new(500));
        assert!(resumed.more_before);

        let close = reader
            .snapshot(
                &Topic::Transcript { session, tail: 100 },
                Some(Resume::AfterItem(ItemIdx::new(597))),
            )
            .unwrap();
        let TopicSnapshot::Transcript(close) = close.body else {
            panic!("wrong snapshot");
        };
        assert_eq!(
            close.items.iter().map(|i| i.idx.get()).collect::<Vec<_>>(),
            [598, 599]
        );
        assert!(!close.more_before);

        let page = reader
            .transcript_page(&TranscriptWindow {
                session,
                before: None,
                limit: u32::MAX,
            })
            .unwrap();
        assert_eq!(page.items.len(), MAX_TRANSCRIPT_PAGE as usize);
        assert!(page.more_before);
    }

    #[test]
    fn ten_thousand_items_append_and_read_quickly() {
        let (_dir, store, session, append) = long_store(10_000);
        let reader = store.reader().unwrap();
        let started = Instant::now();
        let snapshot = reader
            .snapshot(&Topic::Transcript { session, tail: 200 }, None)
            .unwrap();
        let page = reader
            .transcript_page(&TranscriptWindow {
                session,
                before: None,
                limit: 50,
            })
            .unwrap();
        let read = started.elapsed();

        let TopicSnapshot::Transcript(view) = snapshot.body else {
            panic!("wrong snapshot");
        };
        assert_eq!(view.items.len(), 200);
        assert_eq!(page.items.len(), 50);
        assert!(append < Duration::from_secs(10), "append took {append:?}");
        assert!(read < Duration::from_secs(1), "read took {read:?}");
    }
}
