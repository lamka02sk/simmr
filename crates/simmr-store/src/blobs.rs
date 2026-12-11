//! `blobs.db`: large payloads, content-addressed, compressed.
//!
//! Images pasted into messages and tool output larger than an item keeps inline are stored
//! here and referred to by a [`BlobRef`]. The blob is written before the event that refers
//! to it, in a separate file without a shared transaction, so a crash in between leaves an
//! unreferenced blob for garbage collection, never an event pointing at nothing.

use std::path::Path;

use rusqlite::Connection;
use simmr_proto::{BlobChunk, BlobRef, Sha256Digest, Timestamp};

use crate::error::StoreError;
use crate::migrate::{BLOB_MIGRATIONS, migrate};

/// Items keep this much of a tool's output inline; the full output goes to a blob.
pub const INLINE_LIMIT: usize = 16 * 1024;

/// The blob database.
pub struct BlobStore {
    conn: Connection,
}

impl std::fmt::Debug for BlobStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlobStore").finish_non_exhaustive()
    }
}

impl BlobStore {
    /// Opens or creates `blobs.db` at `path`, with the same connection settings as the
    /// journal's database.
    ///
    /// # Errors
    ///
    /// Any [`StoreError`] from opening or migrating.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let conn = crate::store::open_file(path, BLOB_MIGRATIONS)?;
        Ok(Self { conn })
    }

    /// Opens an empty in-memory blob store, for tests.
    ///
    /// # Errors
    ///
    /// Any [`StoreError`] from opening or migrating.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let mut conn = Connection::open_in_memory()?;
        crate::store::configure(&conn, false)?;
        migrate(&mut conn, BLOB_MIGRATIONS, None)?;
        Ok(Self { conn })
    }

    /// Stores `bytes` and returns their reference. Storing the same bytes again is a no-op.
    ///
    /// # Errors
    ///
    /// [`StoreError::NotImplemented`] until hashing and compression are written.
    pub fn put(&mut self, _bytes: &[u8], _now: Timestamp) -> Result<BlobRef, StoreError> {
        Err(StoreError::NotImplemented("storing blobs"))
    }

    /// Reads up to `len` bytes of a blob from `offset`.
    ///
    /// # Errors
    ///
    /// [`StoreError::NotImplemented`] until reading is written.
    pub fn read(
        &self,
        _hash: Sha256Digest,
        _offset: u64,
        _len: u32,
    ) -> Result<BlobChunk, StoreError> {
        Err(StoreError::NotImplemented("reading blobs"))
    }

    /// The schema as text, for the check against the checked-in schema.
    ///
    /// # Errors
    ///
    /// [`StoreError::Sqlite`] if `sqlite_master` cannot be read.
    pub fn schema_text(&self) -> Result<String, StoreError> {
        crate::store::schema_text(&self.conn)
    }
}
