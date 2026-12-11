//! The store: the write connection that appends events and projects them, and read
//! connections that serve snapshots, deltas, transcript pages and journal reads.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use simmr_proto::{
    HostId, JournalPos, Topic, TopicDelta, TopicSnapshot, TranscriptPage, TranscriptWindow,
};
use uuid::Uuid;

use crate::envelope::{Appended, Change, NewEvent, StoredEvent};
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

    /// Appends a batch of this daemon's events and applies them to the projections.
    ///
    /// **Transaction boundary.** The whole batch is one `BEGIN IMMEDIATE … COMMIT`: every
    /// event is appended to the journal and applied by every projector before the commit,
    /// so the projections are never behind the journal and a reader sees all of a batch or
    /// none of it. The engine passes everything it decided for one input as one batch. If
    /// any event fails, nothing of the batch is kept.
    ///
    /// **Optimistic check.** Each event names the aggregate version it creates; it must be
    /// one more than the aggregate's version in the journal, counting earlier events of the
    /// same batch.
    ///
    /// **Idempotence.** An event whose id is already in the journal with the same content
    /// is skipped and reports its first position, so retrying a batch after an error that
    /// hid a successful commit is safe. The same id with different content is refused.
    ///
    /// # Errors
    ///
    /// - [`StoreError::SeqConflict`], [`StoreError::EventIdReused`] and
    ///   [`StoreError::WrongAggregate`] from the checks above.
    /// - [`StoreError::NotImplemented`] for events whose projector is not written yet.
    /// - [`StoreError::Sqlite`] and encoding errors.
    pub fn append(&mut self, batch: &[NewEvent]) -> Result<Appended, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut appended = Appended {
            positions: Vec::with_capacity(batch.len()),
            changes: Vec::new(),
        };
        for new in batch {
            match journal::append_local(&tx, new)? {
                Outcome::Repeat(pos) => appended.positions.push(pos),
                Outcome::Appended(stored) => {
                    projection::apply(&tx, &stored, &mut appended.changes)?;
                    appended.positions.push(stored.envelope.pos);
                }
            }
        }
        tx.commit()?;
        Ok(appended)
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
            let batch = journal::read_after(&tx, after, REBUILD_BATCH)?;
            let mut changes = Vec::new();
            for stored in &batch {
                projection::apply(&tx, stored, &mut changes)?;
                after = stored.envelope.pos;
            }
            let done = batch.len() < usize::try_from(REBUILD_BATCH).unwrap_or(usize::MAX);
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
    /// A transcript snapshot holds completed items only; the hub adds the items still
    /// streaming from its live buffer.
    ///
    /// # Errors
    ///
    /// [`StoreError::TopicNotStored`] for [`Topic::Agents`], which comes from probing, and
    /// [`StoreError::NotImplemented`] until the queries are written.
    pub fn snapshot(&self, topic: &Topic) -> Result<Snapshot, StoreError> {
        match topic {
            Topic::Agents => Err(StoreError::TopicNotStored(topic.clone())),
            Topic::Sidebar | Topic::Chat(_) | Topic::Transcript { .. } => {
                Err(StoreError::NotImplemented("topic snapshots"))
            }
        }
    }

    /// The deltas a subscriber to `topic` gets for the changes of one commit, in order,
    /// each carrying the whole new row. Changes that do not touch the topic yield nothing.
    ///
    /// Call it after the commit that produced `changes`, on a connection that sees that
    /// commit. Streaming text deltas are not from the store.
    ///
    /// # Errors
    ///
    /// [`StoreError::TopicNotStored`] for [`Topic::Agents`], and
    /// [`StoreError::NotImplemented`] until the queries are written.
    pub fn deltas(
        &self,
        topic: &Topic,
        _changes: &[Change],
    ) -> Result<Vec<TopicDelta>, StoreError> {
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
            return Err(StoreError::Corrupt(format!(
                "journal_mode is {mode}, not wal"
            )));
        }
    }
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", true)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    Ok(())
}

/// Opens a database file, configures it and migrates it, backing an existing schema up
/// next to it as `<file>.v<version>.bak` first.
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
        text.push_str(&format!("\n-- {kind} {name}\n{sql};\n"));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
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
            reader.snapshot(&Topic::Agents),
            Err(StoreError::TopicNotStored(Topic::Agents))
        ));
        assert!(matches!(
            reader.snapshot(&Topic::Sidebar),
            Err(StoreError::NotImplemented(_))
        ));
        assert!(matches!(
            reader.deltas(&Topic::Sidebar, &[]),
            Err(StoreError::NotImplemented(_))
        ));
    }

    #[test]
    fn a_failed_batch_leaves_nothing_behind() {
        let mut store = Store::open_in_memory().unwrap();
        let batch = sample::chat_sequence();
        assert!(matches!(
            store.append(&batch),
            Err(StoreError::NotImplemented(_))
        ));
        let reader = store.reader().unwrap();
        assert_eq!(reader.last_pos().unwrap(), JournalPos::new(0));
    }
}
