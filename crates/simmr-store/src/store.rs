//! The store: the write connection that appends events and projects them, and read
//! connections that serve snapshots, deltas, transcript pages and journal reads.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use std::fmt::Write as _;

use rusqlite::OptionalExtension;
use simmr_proto::{
    CommandId, HostId, JournalPos, Reply, Resume, Timestamp, Topic, TopicSnapshot, TranscriptPage,
    TranscriptWindow,
};
use uuid::Uuid;

use crate::envelope::{Appended, AppliedCommand, Change, Commit, Deltas, StoredEvent};
use crate::error::StoreError;
use crate::journal::{self, Outcome};
use crate::migrate::{JOURNAL_MIGRATIONS, Migration, migrate};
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
    pub fn snapshot(&self, topic: &Topic, _resume: Option<Resume>) -> Result<Snapshot, StoreError> {
        match topic {
            Topic::Agents => Err(StoreError::TopicNotStored(topic.clone())),
            Topic::Sidebar | Topic::Chat(_) | Topic::Transcript { .. } => {
                Err(StoreError::NotImplemented("topic snapshots"))
            }
        }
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
    pub fn deltas(&self, topic: &Topic, _changes: &[Change]) -> Result<Deltas, StoreError> {
        match topic {
            Topic::Agents => Err(StoreError::TopicNotStored(topic.clone())),
            Topic::Sidebar | Topic::Chat(_) | Topic::Transcript { .. } => {
                Err(StoreError::NotImplemented("topic deltas"))
            }
        }
    }

    /// A page of completed transcript items before `window.before` (or the newest), oldest
    /// first, with whether older ones exist. Needs-you items carry their current state.
    ///
    /// # Errors
    ///
    /// [`StoreError::NotImplemented`] until the query is written.
    pub fn transcript_page(
        &self,
        _window: &TranscriptWindow,
    ) -> Result<TranscriptPage, StoreError> {
        Err(StoreError::NotImplemented("transcript pages"))
    }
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
    use simmr_proto::{Delivery, EventId, SessionId};

    use super::*;
    use crate::actor::Actor;
    use crate::aggregate::{AggSeq, Aggregate};
    use crate::envelope::NewEvent;
    use crate::payload::{LimitsObserved, LimitsReading};
    use crate::sample;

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
    fn queries_not_written_yet_say_so() {
        let store = Store::open_in_memory().unwrap();
        let reader = store.reader().unwrap();
        assert!(matches!(
            reader.snapshot(&Topic::Agents, None),
            Err(StoreError::TopicNotStored(Topic::Agents))
        ));
        assert!(matches!(
            reader.snapshot(&Topic::Sidebar, None),
            Err(StoreError::NotImplemented(_))
        ));
        assert!(matches!(
            reader.deltas(&Topic::Sidebar, &[]),
            Err(StoreError::NotImplemented(_))
        ));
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
        let events = sample::chat_sequence();
        assert!(matches!(
            store.append(&commit(events)),
            Err(StoreError::NotImplemented(_))
        ));
        let reader = store.reader().unwrap();
        assert_eq!(reader.last_pos().unwrap(), JournalPos::new(0));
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
}
