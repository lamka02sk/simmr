//! The store's error type.

use simmr_proto::{EventId, Topic};

use crate::aggregate::{AggKind, AggSeq, Aggregate};
use crate::event::EventKind;

/// Everything that can go wrong in the store.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// SQLite refused an operation.
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),

    /// A value could not be written as MessagePack.
    #[error("cannot encode {what}: {source}")]
    Encode {
        /// What was being encoded, such as an event kind's name.
        what: &'static str,
        /// The encoder's error.
        #[source]
        source: rmp_serde::encode::Error,
    },

    /// A stored value could not be read back.
    #[error("cannot decode {what}: {source}")]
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

    /// A stale backup from an earlier failed migration could not be replaced.
    #[error("cannot replace the backup at {path:?}: {source}")]
    Backup {
        /// The backup's path.
        path: std::path::PathBuf,
        /// The file system's error.
        #[source]
        source: std::io::Error,
    },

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

    /// A stored row breaks an invariant the store relies on.
    #[error("corrupt row: {0}")]
    Corrupt(String),

    /// The topic is not read from the store, for example the agents found on this machine.
    #[error("topic {0:?} is not served from the store")]
    TopicNotStored(Topic),

    /// The behaviour exists in the API but is not written yet.
    #[error("{0} is not implemented yet")]
    NotImplemented(&'static str),
}
