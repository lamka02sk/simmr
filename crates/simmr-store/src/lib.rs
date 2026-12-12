//! The Simmr daemon's persistent state: an append-only event journal in SQLite, and
//! projection tables derived from it.
//!
//! # Shape
//!
//! - **The journal** (`journal` table) is the record. Each row is one [`Event`] in an
//!   [`Envelope`]: position, origin host and its position, event id, time, aggregate kind,
//!   id and version, kind name, schema number, [`Actor`], causing command, and the payload
//!   as MessagePack with named fields. Rows are only ever appended; compaction of deleted
//!   aggregates is the one exception and keeps a tombstone.
//! - **Projections** (`chats`, `sessions`, `turns`, `transcript_items`, `needs_you`,
//!   `permission_rules`, `settings`) are derived from the journal and nothing else. They can
//!   be dropped and rebuilt at any time and the result is the same rows; see
//!   [`projection`] for what each event writes.
//! - **Bookkeeping** that is neither (`meta`, `processes`, `applied_commands`, `blob_refs`)
//!   lives in the same file. **Blobs** live in `blobs.db` ([`BlobStore`]).
//!
//! # Hosts
//!
//! Every journal row carries the host it comes from. A daemon's own events are host `0`;
//! when home mirrors a remote host's journal it stamps that host's id into the envelope and
//! keeps the host's own position in `origin_pos`. A host id inside a payload is relative to
//! the daemon that wrote it, so `0` there means the envelope's host. Projection rows of
//! host-owned entities are keyed by `(host, id)`.
//!
//! Positions come from SQLite's `AUTOINCREMENT` high-water mark, so a position is never
//! used twice even after compaction deletes the newest rows.
//!
//! # Write path and transactions
//!
//! One thread owns the [`Store`] and is the only writer. [`Store::append`] takes a
//! [`Commit`]: the events the engine decided for one input and the command they answer.
//! In one immediate transaction it appends each event to the journal (checking the
//! aggregate version and skipping repeats), applies every projector to it, and records the
//! command. The commit makes events, projections and the command record visible together. Reads
//! use [`Reader`]s on other threads; WAL lets them read while the writer commits.
//!
//! # Secrets
//!
//! No event can carry a secret, and the compiler checks it. Every payload implements
//! [`EventPayload`], which requires [`NoSecret`]: a sealed marker this crate implements
//! only for types whose every field, in every variant, is itself `NoSecret`, checked by a
//! destructuring function the compiler must accept. `simmr-proto`'s wire types serialize
//! secrets on purpose ([`AnswerItem`](simmr_proto::AnswerItem),
//! [`Request`](simmr_proto::Request), [`ClientMsg`](simmr_proto::ClientMsg),
//! [`ClientAuth`](simmr_proto::ClientAuth)); they, the wire
//! [`Answer`](simmr_proto::Answer) and [`SecretString`](simmr_proto::SecretString) are not
//! `NoSecret`, so a payload holding one does not compile. Answers are journaled as
//! [`simmr_proto::RecordedAnswer`]; a password answer records only its scope.
//!
//! Applied-command records hold only `Accepted` and `Created` replies, which carry
//! positions and ids.
//!
//! # SQLite binding
//!
//! The store uses [`rusqlite`] with its `bundled` feature, which compiles SQLite into the
//! binary:
//!
//! - Every install runs the same SQLite version, whatever the system has, so features the
//!   schema relies on (`STRICT` tables, `VACUUM INTO`, partial indexes, `WITHOUT ROWID`)
//!   are always there and behaviour does not vary by distribution.
//! - It is synchronous, which fits a dedicated writer thread and blocking reader threads
//!   better than an async driver, and keeps the store free of an async runtime.
//! - It is MIT licensed, as is `libsqlite3-sys`; SQLite itself is in the public domain.
//!
//! Connections are set up as the design requires: WAL, `synchronous = NORMAL` (a power cut
//! can lose the last commits but never corrupts the file), `foreign_keys = ON`,
//! `auto_vacuum = INCREMENTAL` and `busy_timeout = 5000`.
//!
//! # Schema changes
//!
//! - The journal's tables change by forward-only migrations ([`migrate()`]), numbered SQL
//!   files tracked by `PRAGMA user_version`, after a backup with `VACUUM INTO`.
//! - A projection changes by editing its SQL file and bumping its version; the store
//!   rebuilds all projections at the next start.
//! - An event payload changes by a new schema number and an upcaster; see [`event`].

#![warn(missing_docs)]

mod actor;
mod aggregate;
mod blobs;
mod envelope;
mod error;
pub mod event;
mod journal;
pub mod migrate;
mod no_secret;
pub mod payload;
pub mod projection;
mod read;
mod store;
mod upcast;

#[cfg(test)]
mod rebuild_equivalence;
#[cfg(test)]
mod sample;

pub use actor::{Actor, DeviceRef};
pub use aggregate::{AggKind, AggSeq, Aggregate};
pub use blobs::{BlobStore, INLINE_LIMIT};
pub use envelope::{
    Appended, AppliedCommand, AppliedReply, Change, Commit, Deltas, Envelope, NewEvent, StoredEvent,
};
pub use error::StoreError;
pub use event::{Event, EventKind, EventPayload};
pub use migrate::{Migrated, Migration, migrate};
pub use no_secret::NoSecret;
pub use projection::{PROJECTIONS, Projection, ProjectionDump};
pub use read::{MAX_TRANSCRIPT_PAGE, Reader, Snapshot};
pub use store::{REBUILD_BATCH, Store};

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    /// Compares a schema with its checked-in text. Run the tests with `SIMMR_BLESS=1` to
    /// write the current schema to the file instead, then review the diff.
    fn check_schema(file: &str, actual: &str) {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("schema")
            .join(file);
        if std::env::var_os("SIMMR_BLESS").is_some() {
            std::fs::write(&path, actual).unwrap();
            return;
        }
        let expected = std::fs::read_to_string(&path).unwrap();
        assert!(
            expected == actual,
            "schema differs from schema/{file}; rerun with SIMMR_BLESS=1 and review the \
             diff\n--- actual ---\n{actual}"
        );
    }

    #[test]
    fn the_journal_database_matches_the_checked_in_schema() {
        let memory = Store::open_in_memory().unwrap().schema_text().unwrap();
        check_schema("simmr.sql", &memory);

        let dir = tempfile::tempdir().unwrap();
        let file = Store::open(&dir.path().join("simmr.db"))
            .unwrap()
            .schema_text()
            .unwrap();
        assert_eq!(file, memory, "a file and an in-memory database agree");
    }

    #[test]
    fn the_blob_database_matches_the_checked_in_schema() {
        let memory = BlobStore::open_in_memory().unwrap().schema_text().unwrap();
        check_schema("blobs.sql", &memory);

        let dir = tempfile::tempdir().unwrap();
        let file = BlobStore::open(&dir.path().join("blobs.db"))
            .unwrap()
            .schema_text()
            .unwrap();
        assert_eq!(file, memory);
    }
}
