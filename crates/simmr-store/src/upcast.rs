//! Decoders for payloads written with an older schema of their kind.
//!
//! Every kind is at schema 1, so there is nothing to upcast yet. When a kind moves to
//! schema 2, its schema 1 struct is kept here unchanged in a `v1` module next to a
//! `fn upgrade(v1::Payload) -> crate::payload::Payload`, and [`decode_older`] gains an arm
//! `(EventKind::X, 1) => decode v1, upgrade, wrap`. The rule is in [`crate::event`].

use crate::error::StoreError;
use crate::event::{Event, EventKind};

/// Decodes `bytes`, written with `schema` of `kind`, into the current payload of `kind`.
///
/// # Errors
///
/// [`StoreError::UnknownSchema`] when there is no upcaster for `schema`, which is every
/// schema other than the current one for now.
pub(crate) fn decode_older(
    kind: EventKind,
    schema: u16,
    _bytes: &[u8],
) -> Result<Event, StoreError> {
    Err(StoreError::UnknownSchema {
        kind,
        schema,
        current: kind.schema(),
    })
}
