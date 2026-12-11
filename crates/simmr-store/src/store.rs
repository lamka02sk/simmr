//! The store: the write connection that appends events and projects them, and read
//! connections that serve snapshots, deltas, transcript pages and journal reads.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use std::fmt::Write as _;

use rusqlite::OptionalExtension;
use serde::de::DeserializeOwned;
use simmr_proto::{
    ChatActivity, ChatDelta, ChatHeader, ChatRow, ChatSession, ChatStats, CommandId, ContextUse,
    HostId, ItemBody, ItemIdx, ItemState, JournalPos, NeedsYou, NeedsYouOwner, NeedsYouRef,
    NeedsYouState, Reply, Resume, SessionConfig, SessionRef, SessionState, SidebarDelta,
    SidebarView, Timestamp, Topic, TopicDelta, TopicSnapshot, TranscriptDelta, TranscriptItem,
    TranscriptPage, TranscriptView, TranscriptWindow, TurnIdx, Usage, UsdMicros,
};
use uuid::Uuid;

use crate::envelope::{Appended, AppliedCommand, Change, Commit, Deltas, StoredEvent};
use crate::error::StoreError;
use crate::journal::{self, Outcome};
use crate::migrate::{JOURNAL_MIGRATIONS, Migration, migrate};
use crate::payload::ItemContent;
use crate::projection::{self, ProjectionDump};

/// How long a connection waits for a lock before failing.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// How many events a rebuild replays per transaction.
pub const REBUILD_BATCH: u32 = 10_000;

/// Where a database lives.
#[derive(Clone, Debug)]
enum Location {
    File(PathBuf),
    /// A shared-cache in-memory database, named so readers can open it too.
    Memory(String),
}

/// The journal and its projections: the single writer.
///
/// One `Store` exists per database, owned by the thread that writes. It is `Send` but not
/// `Sync`. Reads from other threads go through [`Reader`]s.
pub struct Store {
    conn: Connection,
    location: Location,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

impl Store {
    /// Opens or creates `simmr.db` at `path`.
    ///
    /// Sets the connection up (WAL, `synchronous = NORMAL`, foreign keys, incremental
    /// auto-vacuum, a 5 s busy timeout), runs pending migrations after backing up an
    /// existing database next to it as `<file>.v<version>.bak`, and rebuilds the
    /// projections if their versions differ from this build's.
    ///
    /// # Errors
    ///
    /// Any [`StoreError`] from opening, migrating or rebuilding.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let conn = open_file(path, JOURNAL_MIGRATIONS)?;
        Self::finish_open(conn, Location::File(path.to_owned()))
    }

    /// Creates an empty in-memory store, for tests. [`Store::reader`] works on it, but
    /// a read fails with a locking error while a write is in progress, so tests that read
    /// and write from several threads use a file.
    ///
    /// # Errors
    ///
    /// Any [`StoreError`] from opening or migrating.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let uri = format!("file:simmr-{}?mode=memory&cache=shared", Uuid::now_v7());
        let mut conn = Connection::open_with_flags(&uri, read_write_flags())?;
        configure(&conn, false)?;
        migrate(&mut conn, JOURNAL_MIGRATIONS, None)?;
        Self::finish_open(conn, Location::Memory(uri))
    }

    fn finish_open(conn: Connection, location: Location) -> Result<Self, StoreError> {
        let mut store = Self { conn, location };
        if projection::needs_rebuild(&store.conn)? {
            store.rebuild_projections()?;
        }
        Ok(store)
    }

    /// Appends a commit of this daemon's events, applies them to the projections, and
    /// records the command they answer.
    ///
    /// **Transaction boundary.** The whole commit is one `BEGIN IMMEDIATE … COMMIT`: every
    /// event is appended to the journal and applied by every projector, and the applied
    /// command is recorded, before the commit. The projections are never behind the journal
    /// and a reader sees all of a commit or none of it. The engine passes everything it
    /// decided for one input as one commit. If anything fails, nothing of it is kept.
    ///
    /// **Optimistic check.** Each event names the aggregate version it creates; it must be
    /// one more than the aggregate's version in the journal, counting earlier events of the
    /// same commit. This catches two writers interleaving on one aggregate; it does not
    /// decide between two answers to one needs-you item, which the projector does by
    /// refusing to close an item that is not open.
    ///
    /// **Idempotence.** An event whose id is already in the journal with the same content
    /// is skipped and reports its first position, so retrying a commit after an error that
    /// hid a successful commit is safe. The same id with different content is refused. An
    /// applied command already recorded with the same reply is skipped the same way.
    ///
    /// # Errors
    ///
    /// - [`StoreError::SeqConflict`], [`StoreError::EventIdReused`] and
    ///   [`StoreError::WrongAggregate`] from the checks above;
    ///   [`StoreError::NeedsYouNotOpen`] from a second answer.
    /// - [`StoreError::CommandReused`] and [`StoreError::UnrecordableReply`] for the
    ///   applied command.
    /// - [`StoreError::NotImplemented`] for events whose projector is not written yet.
    /// - [`StoreError::Sqlite`] and encoding errors.
    pub fn append(&mut self, commit: &Commit) -> Result<Appended, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut appended = Appended {
            positions: Vec::with_capacity(commit.events.len()),
            changes: Vec::new(),
        };
        for new in &commit.events {
            match journal::append_local(&tx, new)? {
                Outcome::Repeat(pos) => appended.positions.push(pos),
                Outcome::Appended(stored) => {
                    projection::apply(&tx, &stored, &mut appended.changes)?;
                    appended.positions.push(stored.envelope.pos);
                }
            }
        }
        if let Some(applied) = &commit.applied {
            record_applied(&tx, applied)?;
        }
        tx.commit()?;
        Ok(appended)
    }

    /// The reply recorded for a command, if it was applied in the last day, so a retried
    /// request is answered without deciding again.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`], or [`StoreError::Decode`] for a reply this build cannot read.
    pub fn applied_reply(&self, command: CommandId) -> Result<Option<Reply>, StoreError> {
        let bytes: Option<Vec<u8>> = self
            .conn
            .query_row(
                "SELECT reply FROM applied_commands WHERE command_id = ?1",
                [command.as_uuid().as_bytes().as_slice()],
                |r| r.get(0),
            )
            .optional()?;
        bytes
            .map(|bytes| {
                rmp_serde::from_slice(&bytes).map_err(|source| StoreError::Decode {
                    what: "applied command reply",
                    source,
                })
            })
            .transpose()
    }

    /// Forgets applied commands recorded before `before`. Returns how many were removed.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`] if the delete fails.
    pub fn prune_applied(&mut self, before: Timestamp) -> Result<usize, StoreError> {
        Ok(self.conn.execute(
            "DELETE FROM applied_commands WHERE at_ms < ?1",
            [before.get()],
        )?)
    }

    /// Appends events mirrored from a remote host, in the order the host wrote them.
    ///
    /// Each event keeps its id, aggregate, version and payload; it gets a local position,
    /// `host` set to the remote host's id and `origin_pos` set to its position on that host.
    /// An event already mirrored (same host and origin position) is skipped. Events and
    /// their projections commit together, as in [`Store::append`].
    ///
    /// # Errors
    ///
    /// [`StoreError::NotImplemented`] until remote hosts exist.
    pub fn append_mirrored(
        &mut self,
        _host: HostId,
        _events: &[StoredEvent],
    ) -> Result<Appended, StoreError> {
        Err(StoreError::NotImplemented(
            "mirroring a remote host's journal",
        ))
    }

    /// Drops every projection, creates it again and replays the whole journal into it.
    ///
    /// The tables are recreated in one transaction that also clears the recorded versions;
    /// the journal is then replayed in position order in transactions of
    /// [`REBUILD_BATCH`] events, each projector applying events exactly as on the live path;
    /// the last transaction records the new versions. An interrupted rebuild therefore
    /// leaves the versions unset and runs again on the next open. Runs on the writer before
    /// the daemon serves anyone.
    ///
    /// # Errors
    ///
    /// Any [`StoreError`] from reading the journal or from a projector.
    pub fn rebuild_projections(&mut self) -> Result<(), StoreError> {
        self.rebuild_in_batches(REBUILD_BATCH)
    }

    fn rebuild_in_batches(&mut self, batch_len: u32) -> Result<(), StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        projection::recreate(&tx)?;
        tx.commit()?;

        let mut after = JournalPos::new(0);
        loop {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let batch = journal::read_after(&tx, after, batch_len)?;
            let mut changes = Vec::new();
            for stored in &batch {
                projection::apply(&tx, stored, &mut changes)?;
                after = stored.envelope.pos;
            }
            let done = batch.len() < usize::try_from(batch_len).unwrap_or(usize::MAX);
            if done {
                projection::mark_current(&tx)?;
            }
            tx.commit()?;
            if done {
                return Ok(());
            }
        }
    }

    /// Opens a read connection to the same database, for a reader thread.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`] if the connection cannot be opened.
    pub fn reader(&self) -> Result<Reader, StoreError> {
        match &self.location {
            Location::File(path) => Reader::open(path),
            Location::Memory(uri) => {
                let conn = Connection::open_with_flags(uri, read_write_flags())?;
                Reader::from_connection(conn)
            }
        }
    }

    /// Every row of every projection, for checks that compare two states of the
    /// projections, such as the rebuild-equivalence test.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`] if a table cannot be read.
    pub fn dump_projections(&self) -> Result<ProjectionDump, StoreError> {
        projection::dump(&self.conn)
    }

    /// The text of the database's schema as `sqlite_master` holds it, for the check that
    /// the schema matches the one checked in.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`] if `sqlite_master` cannot be read.
    pub fn schema_text(&self) -> Result<String, StoreError> {
        schema_text(&self.conn)
    }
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

/// A topic's whole view and the journal position it reflects.
#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    /// The last journal position the view includes; the subscription's `as_of`.
    pub as_of: JournalPos,
    /// The view.
    pub body: TopicSnapshot,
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

    fn from_connection(conn: Connection) -> Result<Self, StoreError> {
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
    ) -> Result<Vec<StoredEvent>, StoreError> {
        journal::read_after(&self.conn, after, limit)
    }

    /// The whole view of a topic, as the subscription's first message.
    ///
    /// With `resume`, a transcript resubscription after a reconnect gets only the items
    /// after the one named, instead of the newest `tail`; other topics ignore it and send
    /// their whole view. A transcript snapshot holds completed items only; the hub adds the
    /// items still streaming from its live buffer. The rows and `as_of` come from one read
    /// transaction.
    ///
    /// # Errors
    ///
    /// [`StoreError::TopicNotStored`] for [`Topic::Agents`], which comes from probing, and
    /// [`StoreError::NotImplemented`] until the queries are written.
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
    /// [`StoreError::TopicNotStored`] for [`Topic::Agents`], and
    /// [`StoreError::NotImplemented`] until the queries are written.
    pub fn deltas(&self, topic: &Topic, changes: &[Change]) -> Result<Deltas, StoreError> {
        let tx = self.conn.unchecked_transaction()?;
        let as_of = journal::last_pos(&tx)?;
        let deltas = deltas(&tx, topic, changes)?;
        Ok(Deltas { as_of, deltas })
    }

    /// A page of completed transcript items before `window.before` (or the newest), oldest
    /// first, with whether older ones exist. Needs-you items carry their current state.
    ///
    /// # Errors
    ///
    /// [`StoreError::NotImplemented`] until the query is written.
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
    let owner: Option<Vec<u8>> = conn
        .query_row(
            "SELECT owner_id FROM sessions WHERE host = ?1 AND id = ?2",
            rusqlite::params![
                i64::from(session.host.get()),
                session.id.as_uuid().into_bytes().as_slice()
            ],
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
    let raw = conn
        .query_row(
            "SELECT context_used, context_window, turns, input_tokens, output_tokens,
                    cache_read_tokens, cache_write_tokens, reasoning_tokens, cost_usd_micros
             FROM sessions WHERE host = ?1 AND id = ?2",
            rusqlite::params![
                i64::from(session.host.get()),
                session.id.as_uuid().into_bytes().as_slice()
            ],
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
    let state = match raw.state.as_str() {
        "open" => NeedsYouState::Open,
        "answered" => NeedsYouState::Answered {
            by: unpack(raw.answered_by.as_deref().unwrap_or_default(), "answerer")?,
            at: Timestamp::new(raw.answered.unwrap_or_default()),
            answer: unpack(raw.answer.as_deref().unwrap_or_default(), "recorded answer")?,
        },
        "voided" => NeedsYouState::Voided {
            reason: unpack(
                raw.void_reason.as_deref().unwrap_or_default(),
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
        let id = needs_you_id(raw.needs_you.as_deref().unwrap_or_default())?;
        let item = needs_you_by_id(conn, HostId::new(raw.host), id)?
            .ok_or_else(|| StoreError::Corrupt(format!("needs-you item {id} was never raised")))?;
        ItemBody::NeedsYou(item)
    } else {
        let content: ItemContent =
            unpack(raw.content.as_deref().unwrap_or_default(), "item content")?;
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
    let host = i64::from(session.host.get());
    let id = session.id.as_uuid().into_bytes();
    let (items, more_before) = match resume {
        Some(Resume::AfterItem(after)) => {
            let sql =
                format!("{ITEM_ROW} WHERE host = ?1 AND session = ?2 AND idx > ?3 ORDER BY idx");
            (
                query_items(
                    conn,
                    &sql,
                    rusqlite::params![host, id.as_slice(), i64::from(after.get())],
                )?,
                false,
            )
        }
        None => {
            let total: i64 = conn.query_row(
                "SELECT count(*) FROM transcript_items WHERE host = ?1 AND session = ?2",
                rusqlite::params![host, id.as_slice()],
                |r| r.get(0),
            )?;
            let sql =
                format!("{ITEM_ROW} WHERE host = ?1 AND session = ?2 ORDER BY idx DESC LIMIT ?3");
            let mut items = query_items(
                conn,
                &sql,
                rusqlite::params![host, id.as_slice(), i64::from(tail)],
            )?;
            items.reverse();
            (items, total > i64::from(tail))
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
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM transcript_items
                       WHERE host = ?1 AND session = ?2 AND idx < ?3)",
        rusqlite::params![
            i64::from(session.host.get()),
            session.id.as_uuid().into_bytes().as_slice(),
            i64::from(before.get())
        ],
        |r| r.get(0),
    )?;
    Ok(exists)
}

fn transcript_page(
    conn: &Connection,
    window: &TranscriptWindow,
) -> Result<TranscriptPage, StoreError> {
    let host = i64::from(window.session.host.get());
    let id = window.session.id.as_uuid().into_bytes();
    let limit = i64::from(window.limit);
    let mut items = match window.before {
        Some(before) => {
            let sql = format!(
                "{ITEM_ROW} WHERE host = ?1 AND session = ?2 AND idx < ?3 ORDER BY idx DESC LIMIT ?4"
            );
            query_items(
                conn,
                &sql,
                rusqlite::params![host, id.as_slice(), i64::from(before.get()), limit],
            )?
        }
        None => {
            let sql =
                format!("{ITEM_ROW} WHERE host = ?1 AND session = ?2 ORDER BY idx DESC LIMIT ?3");
            query_items(conn, &sql, rusqlite::params![host, id.as_slice(), limit])?
        }
    };
    items.reverse();
    let more_before = match items.first() {
        Some(first) => older_exist(conn, window.session, first.idx)?,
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
        Topic::Transcript { session, tail } => Ok(TopicSnapshot::Transcript(transcript_view(
            conn, *session, *tail, resume,
        )?)),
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
    let mut seen: Vec<simmr_proto::ChatId> = Vec::new();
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
        if seen.contains(&chat) {
            continue;
        }
        seen.push(chat);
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
                    out.push(TopicDelta::Chat(ChatDelta::SessionChanged(view.session)));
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
    let mut sent: Vec<(ItemIdx, bool)> = Vec::new();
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
        if sent.contains(&(idx, updated)) {
            continue;
        }
        sent.push((idx, updated));
        let sql = format!("{ITEM_ROW} WHERE host = ?1 AND session = ?2 AND idx = ?3");
        let raw = conn
            .query_row(
                &sql,
                rusqlite::params![
                    i64::from(session.host.get()),
                    session.id.as_uuid().into_bytes().as_slice(),
                    i64::from(idx.get())
                ],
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

/// Records an applied command in the commit's transaction.
fn record_applied(conn: &Connection, applied: &AppliedCommand) -> Result<(), StoreError> {
    let kind = match &applied.reply {
        Reply::Accepted { .. } | Reply::Created { .. } => None,
        Reply::Transcript(_) => Some("Transcript"),
        Reply::Blob(_) => Some("Blob"),
        Reply::Done => Some("Done"),
    };
    if let Some(kind) = kind {
        return Err(StoreError::UnrecordableReply(kind));
    }
    let reply = rmp_serde::to_vec_named(&applied.reply).map_err(|source| StoreError::Encode {
        what: "applied command reply",
        source,
    })?;
    let id = applied.command.as_uuid().into_bytes();
    let existing: Option<Vec<u8>> = conn
        .query_row(
            "SELECT reply FROM applied_commands WHERE command_id = ?1",
            [id.as_slice()],
            |r| r.get(0),
        )
        .optional()?;
    match existing {
        Some(stored) if stored == reply => Ok(()),
        Some(_) => Err(StoreError::CommandReused(applied.command)),
        None => {
            conn.execute(
                "INSERT INTO applied_commands (command_id, at_ms, reply) VALUES (?1, ?2, ?3)",
                rusqlite::params![id.as_slice(), applied.at.get(), reply],
            )?;
            Ok(())
        }
    }
}

fn read_write_flags() -> OpenFlags {
    OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_URI
        | OpenFlags::SQLITE_OPEN_NO_MUTEX
}

/// Applies the connection settings every write connection uses.
///
/// `auto_vacuum` only takes effect before the first table exists, so it is set first.
/// WAL lets readers run while the writer commits; `synchronous = NORMAL` in WAL mode can
/// lose the last commits on a power cut but never corrupts the file.
pub(crate) fn configure(conn: &Connection, file: bool) -> Result<(), StoreError> {
    conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    if file {
        let mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(StoreError::NotWal(mode));
        }
    }
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", true)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    Ok(())
}

/// Opens a database file, configures it and migrates it, backing an existing schema up
/// next to it as `<file>.v<version>.bak` first.
///
/// Backups are kept: each migrated version leaves one file, so they add up over upgrades.
/// They are small next to the journal and only appear when a release migrates; removing
/// old ones is left to the user.
pub(crate) fn open_file(path: &Path, migrations: &[Migration]) -> Result<Connection, StoreError> {
    let mut conn = Connection::open(path)?;
    configure(&conn, true)?;
    let from: u32 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let mut backup = path.as_os_str().to_owned();
    backup.push(format!(".v{from}.bak"));
    let backup = PathBuf::from(backup);
    let pending = migrations.last().is_some_and(|m| m.version > from);
    if pending && from > 0 && backup.exists() {
        // Left by an earlier attempt that failed at this same version. The database is
        // still at that version, so the copy is replaced.
        std::fs::remove_file(&backup).map_err(|source| StoreError::Backup {
            path: backup.clone(),
            source,
        })?;
    }
    migrate(&mut conn, migrations, Some(&backup))?;
    Ok(conn)
}

/// The schema as text: `user_version`, then every table, index and trigger in name order
/// with the SQL that created it.
pub(crate) fn schema_text(conn: &Connection) -> Result<String, StoreError> {
    let version: u32 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let mut text = format!("-- user_version = {version}\n");
    let mut stmt = conn.prepare(
        "SELECT type, name, sql FROM sqlite_master
         WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'
         ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'index' THEN 1 ELSE 2 END, name",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })?;
    for row in rows {
        let (kind, name, sql) = row?;
        // Writing to a String cannot fail.
        let _ = write!(text, "\n-- {kind} {name}\n{sql};\n");
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::time::{Duration, Instant};

    use simmr_proto::{
        AgentKind, Delivery, Effort, EventId, ModelId, PermissionMode, SessionId, ToolOutcome,
        TurnIdx,
    };

    use super::*;
    use crate::actor::Actor;
    use crate::aggregate::{AggSeq, Aggregate};
    use crate::envelope::NewEvent;
    use crate::event::Event;
    use crate::payload::{
        ChatCreated, ItemCompleted, LimitsObserved, LimitsReading, SessionOwner, SessionStarted,
        TurnStarted,
    };
    use crate::sample;

    fn test_config() -> SessionConfig {
        SessionConfig {
            agent: AgentKind::ClaudeCode,
            model: ModelId("example-model".to_owned()),
            effort: Some(Effort::Medium),
            mode: PermissionMode::AskFirst,
        }
    }

    fn seeded_store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("simmr.db")).unwrap();
        for chunk in sample::chat_sequence().chunks(3) {
            store
                .append(&Commit {
                    events: chunk.to_vec(),
                    applied: None,
                })
                .unwrap();
        }
        (dir, store)
    }

    fn round_trip(body: &TopicSnapshot) {
        let bytes = rmp_serde::to_vec_named(body).unwrap();
        let back: TopicSnapshot = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(&back, body, "the proto codec reads the view back");
    }

    #[test]
    fn a_new_file_database_has_the_pragmas_of_the_design() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("simmr.db")).unwrap();
        let get = |name: &str| -> String {
            store
                .conn
                .pragma_query_value(None, name, |r| r.get::<_, rusqlite::types::Value>(0))
                .map(|v| format!("{v:?}"))
                .unwrap()
        };
        assert_eq!(get("journal_mode"), r#"Text("wal")"#);
        assert_eq!(get("synchronous"), "Integer(1)", "NORMAL");
        assert_eq!(get("foreign_keys"), "Integer(1)");
        assert_eq!(get("auto_vacuum"), "Integer(2)", "INCREMENTAL");
        assert_eq!(get("busy_timeout"), "Integer(5000)");
        assert_eq!(get("user_version"), "Integer(1)");
    }

    #[test]
    fn reopening_keeps_the_schema_and_skips_the_rebuild() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("simmr.db");
        let first = Store::open(&path).unwrap().schema_text().unwrap();
        let second = Store::open(&path).unwrap().schema_text().unwrap();
        assert_eq!(first, second);
        assert!(
            !path.with_extension("db.v1.bak").exists(),
            "nothing to back up"
        );
    }

    #[test]
    fn readers_see_the_journal_and_refuse_to_write() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("simmr.db")).unwrap();
        let reader = store.reader().unwrap();
        assert_eq!(reader.last_pos().unwrap(), JournalPos::new(0));
        assert!(
            reader
                .events_after(JournalPos::new(0), 10)
                .unwrap()
                .is_empty()
        );
        assert!(reader.conn.execute("DELETE FROM journal", []).is_err());

        let memory = Store::open_in_memory().unwrap();
        let reader = memory.reader().unwrap();
        assert_eq!(reader.last_pos().unwrap(), JournalPos::new(0));
    }

    #[test]
    fn agents_are_not_served_from_the_store_and_an_empty_sidebar_is() {
        let store = Store::open_in_memory().unwrap();
        let reader = store.reader().unwrap();
        assert!(matches!(
            reader.snapshot(&Topic::Agents, None),
            Err(StoreError::TopicNotStored(Topic::Agents))
        ));
        let empty = reader.snapshot(&Topic::Sidebar, None).unwrap();
        assert_eq!(
            empty.body,
            TopicSnapshot::Sidebar(simmr_proto::SidebarView { chats: vec![] })
        );
        assert!(
            reader
                .deltas(&Topic::Sidebar, &[])
                .unwrap()
                .deltas
                .is_empty()
        );
    }

    /// A `session.limits_observed` event, which no projection reads, so it goes through the
    /// whole append path before the projectors exist.
    fn limits(session: SessionId, seq: u32) -> NewEvent {
        NewEvent {
            event_id: EventId::generate(),
            at: Timestamp::new(1_000 + i64::from(seq)),
            aggregate: Aggregate::Session(session),
            agg_seq: AggSeq::new(seq),
            actor: Actor::Engine,
            cause: None,
            event: LimitsObserved {
                reading: LimitsReading::Unknown,
            }
            .into(),
        }
    }

    fn commit(events: Vec<NewEvent>) -> Commit {
        Commit {
            events,
            applied: None,
        }
    }

    fn accepted(pos: i64) -> Reply {
        Reply::Accepted {
            pos: JournalPos::new(pos),
            delivery: Delivery::Applied,
        }
    }

    #[test]
    fn a_failed_commit_leaves_nothing_behind() {
        let mut store = Store::open_in_memory().unwrap();
        let session = SessionId::generate();
        let unknown = simmr_proto::NeedsYouId::generate();
        let bad = NewEvent {
            event_id: EventId::generate(),
            at: Timestamp::new(2),
            aggregate: Aggregate::NeedsYou(unknown),
            agg_seq: AggSeq::new(1),
            actor: Actor::Engine,
            cause: None,
            event: crate::payload::NeedsYouAnswered {
                by: simmr_proto::Answerer::Desktop,
                answer: simmr_proto::RecordedAnswer::Permission(
                    simmr_proto::PermissionDecision::AllowOnce,
                ),
            }
            .into(),
        };
        assert!(matches!(
            store.append(&commit(vec![limits(session, 1), bad])),
            Err(StoreError::NeedsYouUnknown(item)) if item.id == unknown
        ));
        let reader = store.reader().unwrap();
        assert_eq!(reader.last_pos().unwrap(), JournalPos::new(0));
        assert!(
            store
                .dump_projections()
                .unwrap()
                .tables
                .values()
                .all(Vec::is_empty),
            "nothing was projected"
        );
    }

    #[test]
    fn a_conflict_in_the_second_event_rolls_back_the_whole_commit() {
        let mut store = Store::open_in_memory().unwrap();
        let session = SessionId::generate();
        let command = CommandId::generate();
        let result = store.append(&Commit {
            events: vec![limits(session, 1), limits(session, 3)],
            applied: Some(AppliedCommand {
                command,
                at: Timestamp::new(1),
                reply: accepted(1),
            }),
        });
        assert!(matches!(result, Err(StoreError::SeqConflict { .. })));
        assert_eq!(
            store.reader().unwrap().last_pos().unwrap(),
            JournalPos::new(0)
        );
        assert_eq!(store.applied_reply(command).unwrap(), None);

        let ok = store
            .append(&commit(vec![limits(session, 1), limits(session, 2)]))
            .unwrap();
        assert_eq!(ok.positions, [JournalPos::new(1), JournalPos::new(2)]);
        assert!(ok.changes.is_empty());
    }

    #[test]
    fn a_repeated_commit_appends_nothing() {
        let mut store = Store::open_in_memory().unwrap();
        let session = SessionId::generate();
        let first = Commit {
            events: vec![limits(session, 1), limits(session, 2)],
            applied: Some(AppliedCommand {
                command: CommandId::generate(),
                at: Timestamp::new(1),
                reply: accepted(1),
            }),
        };
        let once = store.append(&first).unwrap();
        let twice = store.append(&first).unwrap();
        assert_eq!(once.positions, twice.positions);
        assert_eq!(
            store.reader().unwrap().last_pos().unwrap(),
            JournalPos::new(2)
        );
    }

    #[test]
    fn applied_commands_are_recorded_with_their_events_and_pruned() {
        let mut store = Store::open_in_memory().unwrap();
        let session = SessionId::generate();
        let command = CommandId::generate();
        let applied = AppliedCommand {
            command,
            at: Timestamp::new(5_000),
            reply: accepted(1),
        };
        store
            .append(&Commit {
                events: vec![limits(session, 1)],
                applied: Some(applied.clone()),
            })
            .unwrap();
        assert_eq!(store.applied_reply(command).unwrap(), Some(accepted(1)));

        let changed = AppliedCommand {
            reply: accepted(2),
            ..applied.clone()
        };
        assert!(matches!(
            store.append(&Commit {
                events: vec![],
                applied: Some(changed),
            }),
            Err(StoreError::CommandReused(id)) if id == command
        ));
        let done = AppliedCommand {
            command: CommandId::generate(),
            reply: Reply::Done,
            ..applied
        };
        assert!(matches!(
            store.append(&Commit {
                events: vec![],
                applied: Some(done),
            }),
            Err(StoreError::UnrecordableReply("Done"))
        ));

        assert_eq!(store.prune_applied(Timestamp::new(5_000)).unwrap(), 0);
        assert_eq!(store.prune_applied(Timestamp::new(5_001)).unwrap(), 1);
        assert_eq!(store.applied_reply(command).unwrap(), None);
    }

    #[test]
    fn a_rebuild_replays_across_batch_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("simmr.db")).unwrap();
        let session = SessionId::generate();
        let mut seq = 0;
        // 6 events is two full batches of 3; 7 leaves a partial third.
        for total in [6, 7] {
            while seq < total {
                seq += 1;
                store.append(&commit(vec![limits(session, seq)])).unwrap();
            }
            store.rebuild_in_batches(3).unwrap();
            assert!(!projection::needs_rebuild(&store.conn).unwrap());
        }
        let reader = store.reader().unwrap();
        assert_eq!(reader.last_pos().unwrap(), JournalPos::new(7));
        assert_eq!(
            reader.events_after(JournalPos::new(0), 100).unwrap().len(),
            7
        );
    }

    #[test]
    fn the_chat_snapshot_matches_the_proto_shape() {
        let events = sample::chat_sequence();
        let created = events
            .iter()
            .find(|event| matches!(event.event, Event::ChatCreated(_)))
            .unwrap()
            .at;
        let (_dir, store) = seeded_store();
        let reader = store.reader().unwrap();

        let snapshot = reader.snapshot(&Topic::Chat(sample::CHAT), None).unwrap();
        assert_eq!(
            snapshot.as_of,
            JournalPos::new(i64::try_from(events.len()).unwrap())
        );
        let expected = simmr_proto::ChatView {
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
        let (_dir, store) = seeded_store();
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
        assert!(!resumed.more_before);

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
    }

    #[test]
    fn the_sidebar_lists_open_chats_and_a_delta_removes_an_archived_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("simmr.db")).unwrap();
        let events = sample::chat_sequence();
        let (archive, rest) = events.split_last().unwrap();
        assert!(matches!(archive.event, Event::ChatArchived(_)));
        for chunk in rest.chunks(3) {
            store
                .append(&Commit {
                    events: chunk.to_vec(),
                    applied: None,
                })
                .unwrap();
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

        let appended = store
            .append(&Commit {
                events: vec![archive.clone()],
                applied: None,
            })
            .unwrap();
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
    fn transcript_deltas_report_each_item_once_per_commit() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("simmr.db")).unwrap();
        let session = SessionRef::new(HostId::LOCAL, sample::SESSION);
        let topic = Topic::Transcript { session, tail: 100 };
        for event in sample::chat_sequence() {
            let appended = store
                .append(&Commit {
                    events: vec![event],
                    applied: None,
                })
                .unwrap();
            let reader = store.reader().unwrap();
            let deltas = reader.deltas(&topic, &appended.changes).unwrap();
            let mut seen = HashSet::new();
            for delta in &deltas.deltas {
                let TopicDelta::Transcript(
                    TranscriptDelta::ItemAppended(item) | TranscriptDelta::ItemUpdated(item),
                ) = delta
                else {
                    continue;
                };
                assert!(seen.insert(item.idx), "item {} was sent twice", item.idx);
            }
        }
    }

    #[test]
    fn a_projection_version_change_rebuilds_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("simmr.db");
        {
            let mut store = Store::open(&path).unwrap();
            for chunk in sample::chat_sequence().chunks(3) {
                store
                    .append(&Commit {
                        events: chunk.to_vec(),
                        applied: None,
                    })
                    .unwrap();
            }
        }
        let live = {
            let store = Store::open(&path).unwrap();
            store.dump_projections().unwrap()
        };
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute(
                "UPDATE meta SET value = 0 WHERE key = 'projection_version.chats'",
                [],
            )
            .unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert!(!projection::needs_rebuild(&store.conn).unwrap());
        assert_eq!(store.dump_projections().unwrap(), live);
    }

    #[test]
    fn a_batched_rebuild_of_the_sample_matches_the_live_tables() {
        let (_dir, mut store) = seeded_store();
        let live = store.dump_projections().unwrap();
        store.rebuild_in_batches(3).unwrap();
        assert_eq!(store.dump_projections().unwrap(), live);
    }

    #[test]
    fn ten_thousand_items_append_and_read_quickly() {
        fn push(
            seqs: &mut HashMap<Aggregate, u32>,
            events: &mut Vec<NewEvent>,
            aggregate: Aggregate,
            event: Event,
        ) {
            let seq = seqs.entry(aggregate).or_insert(0);
            *seq += 1;
            let n = i64::try_from(events.len()).unwrap();
            events.push(NewEvent {
                event_id: EventId::generate(),
                at: Timestamp::new(1_000 + n),
                aggregate,
                agg_seq: AggSeq::new(*seq),
                actor: Actor::Engine,
                cause: None,
                event,
            });
        }

        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("simmr.db")).unwrap();
        let chat = simmr_proto::ChatId::generate();
        let session = SessionId::generate();
        let mut seqs = HashMap::new();
        let mut events = Vec::new();
        push(
            &mut seqs,
            &mut events,
            Aggregate::Chat(chat),
            ChatCreated {
                title: "long run".to_owned(),
                host: HostId::LOCAL,
                config: test_config(),
            }
            .into(),
        );
        push(
            &mut seqs,
            &mut events,
            Aggregate::Session(session),
            SessionStarted {
                owner: SessionOwner::Chat(chat),
                config: test_config(),
                native_id: None,
            }
            .into(),
        );
        push(
            &mut seqs,
            &mut events,
            Aggregate::Session(session),
            TurnStarted {
                turn: TurnIdx::new(0),
            }
            .into(),
        );
        for idx in 0..10_000u32 {
            push(
                &mut seqs,
                &mut events,
                Aggregate::Session(session),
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
        store
            .append(&Commit {
                events,
                applied: None,
            })
            .unwrap();
        let append = started.elapsed();

        let reader = store.reader().unwrap();
        let session = SessionRef::new(HostId::LOCAL, session);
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
