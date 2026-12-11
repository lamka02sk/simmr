//! The store's error type.

use std::path::PathBuf;

use simmr_proto::EventId;
use simmr_proto::{CommandId, NeedsYouRef, Topic};

use crate::aggregate::{AggKind, AggSeq, Aggregate};
use crate::event::EventKind;

/// Everything that can go wrong in the store.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// SQLite refused an operation.
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),

    /// A value could not be written as MessagePack.
    #[error("cannot encode {what}")]
    Encode {
        /// What was being encoded, such as an event kind's name.
        what: &'static str,
        /// The encoder's error.
        #[source]
        source: rmp_serde::encode::Error,
    },

    /// A stored value could not be read back.
    #[error("cannot decode {what}")]
    Decode {
        /// What was being decoded, such as an event kind's name.
        what: &'static str,
        /// The decoder's error.
        #[source]
        source: rmp_serde::decode::Error,
    },

    /// A journal row names an event kind this build does not know.
    #[error("unknown event kind {0:?}")]
    UnknownKind(String),

    /// A journal row has a schema number this build has no decoder for.
    #[error("{kind} has no decoder for schema {schema}; this build writes schema {current}")]
    UnknownSchema {
        /// The event kind.
        kind: EventKind,
        /// The schema number in the row.
        schema: u16,
        /// The schema number this build writes.
        current: u16,
    },

    /// The database was written by a newer build.
    #[error("database schema {found} is newer than this build's {known}")]
    NewerDatabase {
        /// `user_version` of the database.
        found: u32,
        /// The newest migration this build has.
        known: u32,
    },

    /// A migration list is not numbered `1, 2, 3, …`.
    #[error("migration {name} has version {version}, expected {expected}")]
    MigrationOrder {
        /// The migration's file name.
        name: &'static str,
        /// Its version.
        version: u32,
        /// The version its place in the list calls for.
        expected: u32,
    },

    /// An existing database needs a migration and no backup location was given.
    #[error("database at schema {from} needs migrating and no backup path was given")]
    BackupRequired {
        /// `user_version` of the database.
        from: u32,
    },

    /// The backup path cannot be passed to SQLite, which takes UTF-8 paths only.
    #[error("backup path {0:?} is not valid UTF-8")]
    BackupPathNotUtf8(PathBuf),

    /// A stale backup from an earlier failed migration could not be replaced.
    #[error("cannot replace the backup at {path:?}")]
    Backup {
        /// The backup's path.
        path: PathBuf,
        /// The file system's error.
        #[source]
        source: std::io::Error,
    },

    /// A migration left rows whose foreign keys point at nothing; it was rolled back.
    #[error("migration {migration} leaves {violations} foreign key violations")]
    ForeignKeyViolation {
        /// The migration's file name.
        migration: &'static str,
        /// How many rows `PRAGMA foreign_key_check` reported.
        violations: usize,
    },

    /// A database file could not be switched to write-ahead logging.
    #[error("journal_mode is {0}, not wal")]
    NotWal(String),

    /// The optimistic check failed: someone else wrote to the aggregate first.
    #[error(
        "{aggregate:?} is at version {current}; the event expected to write version {expected}"
    )]
    SeqConflict {
        /// The aggregate.
        aggregate: Aggregate,
        /// The version the new event would have created.
        expected: AggSeq,
        /// The aggregate's version in the journal.
        current: AggSeq,
    },

    /// An event id was appended before with different content.
    #[error("event {0} is already in the journal with different content")]
    EventIdReused(EventId),

    /// An event was addressed to an aggregate of the wrong kind.
    #[error("{kind} belongs to {expected:?} aggregates, not {found:?}")]
    WrongAggregate {
        /// The event kind.
        kind: EventKind,
        /// The aggregate kind it belongs to.
        expected: AggKind,
        /// The aggregate kind it was addressed to.
        found: AggKind,
    },

    /// A needs-you item was answered or voided when it was no longer open. This check, not
    /// the aggregate version, is what makes the first answer win.
    #[error("needs-you item {item:?} is already {state}")]
    NeedsYouNotOpen {
        /// The item.
        item: NeedsYouRef,
        /// Its state: `answered` or `voided`.
        state: &'static str,
    },

    /// A needs-you event names an item that was never raised.
    #[error("needs-you item {0:?} was never raised")]
    NeedsYouUnknown(NeedsYouRef),

    /// A command id was recorded before with a different reply.
    #[error("command {0} is already recorded with a different reply")]
    CommandReused(CommandId),

    /// Only replies of mutating commands (`Accepted`, `Created`) are recorded.
    #[error("a {0} reply is not recorded as an applied command")]
    UnrecordableReply(&'static str),

    /// A stored row breaks an invariant the store relies on.
    #[error("corrupt row: {0}")]
    Corrupt(String),

    /// The topic is not read from the store, for example the agents found on this machine.
    #[error("topic {0:?} is not served from the store")]
    TopicNotStored(Topic),

    /// The topic's entity does not exist.
    #[error("topic {0:?} does not exist")]
    TopicNotFound(Topic),

    /// The behaviour exists in the API but is not written yet.
    #[error("{0} is not implemented yet")]
    NotImplemented(&'static str),
}
