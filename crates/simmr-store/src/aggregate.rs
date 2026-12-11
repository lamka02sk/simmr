//! Aggregates: the units of consistency the journal versions events by.

use std::fmt;

use simmr_proto::{ChatId, NeedsYouId, SessionId};
use uuid::Uuid;

use crate::error::StoreError;

/// The kind of an aggregate, stored as an integer in the journal's `agg_kind` column.
///
/// The numbers are part of the file format and never change; a new kind takes the next
/// free number. The journal only checks that a code is positive, so adding a kind needs no
/// migration. Kinds that later features will use are numbered now.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum AggKind {
    /// A project and its repositories.
    Project,
    /// A chat.
    Chat,
    /// A task on the board.
    Task,
    /// One run of a task.
    Run,
    /// An agent session, with its turns, transcript items and needs-you items.
    Session,
    /// A host.
    Host,
    /// The settings, one aggregate for all of them.
    Settings,
    /// A paired device.
    Device,
    /// A schedule.
    Schedule,
    /// A workflow.
    Workflow,
    /// A needs-you item: something waiting on the user. Owned by the host whose agent
    /// raised it, or by home for items home raises itself.
    NeedsYou,
}

impl AggKind {
    /// Every kind, in code order.
    pub const ALL: &'static [Self] = &[
        Self::Project,
        Self::Chat,
        Self::Task,
        Self::Run,
        Self::Session,
        Self::Host,
        Self::Settings,
        Self::Device,
        Self::Schedule,
        Self::Workflow,
        Self::NeedsYou,
    ];

    /// The number stored in the journal.
    #[must_use]
    pub const fn code(self) -> i64 {
        match self {
            Self::Project => 1,
            Self::Chat => 2,
            Self::Task => 3,
            Self::Run => 4,
            Self::Session => 5,
            Self::Host => 6,
            Self::Settings => 7,
            Self::Device => 8,
            Self::Schedule => 9,
            Self::Workflow => 10,
            Self::NeedsYou => 11,
        }
    }

    /// The kind stored as `code`, if any.
    #[must_use]
    pub fn from_code(code: i64) -> Option<Self> {
        Self::ALL.iter().copied().find(|kind| kind.code() == code)
    }
}

/// An aggregate the journal holds events for: its kind and id.
///
/// Only the aggregates with events so far have a variant; the others gain one with their
/// first event kind. The id is stored as 16 bytes in the journal's `agg_id` column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Aggregate {
    /// A chat. Owned by home.
    Chat(ChatId),
    /// An agent session, with its turns and transcript. Owned by the host that runs it.
    Session(SessionId),
    /// A needs-you item. Owned by the host whose agent raised it, or by home.
    NeedsYou(NeedsYouId),
    /// The settings. Owned by home. A single aggregate whose id is the nil UUID.
    Settings,
}

impl Aggregate {
    /// The aggregate's kind.
    #[must_use]
    pub const fn kind(&self) -> AggKind {
        match self {
            Self::Chat(_) => AggKind::Chat,
            Self::Session(_) => AggKind::Session,
            Self::NeedsYou(_) => AggKind::NeedsYou,
            Self::Settings => AggKind::Settings,
        }
    }

    /// The id as stored in the journal.
    #[must_use]
    pub fn id_bytes(&self) -> [u8; 16] {
        match self {
            Self::Chat(id) => id.as_uuid().into_bytes(),
            Self::Session(id) => id.as_uuid().into_bytes(),
            Self::NeedsYou(id) => id.as_uuid().into_bytes(),
            Self::Settings => Uuid::nil().into_bytes(),
        }
    }

    /// Reads an aggregate back from the journal's `agg_kind` and `agg_id` columns.
    ///
    /// # Errors
    ///
    /// [`StoreError::Corrupt`] for an unknown code, a kind with no variant yet, or an id that
    /// is not 16 bytes.
    pub fn from_columns(code: i64, id: &[u8]) -> Result<Self, StoreError> {
        let uuid = Uuid::from_slice(id)
            .map_err(|_| StoreError::Corrupt(format!("aggregate id of {} bytes", id.len())))?;
        match AggKind::from_code(code) {
            Some(AggKind::Chat) => Ok(Self::Chat(ChatId::from_uuid(uuid))),
            Some(AggKind::Session) => Ok(Self::Session(SessionId::from_uuid(uuid))),
            Some(AggKind::NeedsYou) => Ok(Self::NeedsYou(NeedsYouId::from_uuid(uuid))),
            Some(AggKind::Settings) if uuid.is_nil() => Ok(Self::Settings),
            _ => Err(StoreError::Corrupt(format!(
                "aggregate kind {code} with id {uuid}"
            ))),
        }
    }
}

/// The version of an aggregate: the number of events it has, so its first event is `1`.
///
/// A new event names the version it creates. The journal accepts it only if the aggregate
/// is at the version before, which is the optimistic check that keeps two writers from
/// interleaving decisions on one aggregate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AggSeq(u32);

impl AggSeq {
    /// The version of an aggregate with no events.
    pub const NONE: Self = Self(0);
    /// The version the first event of an aggregate creates.
    pub const FIRST: Self = Self(1);

    /// Wraps a raw version.
    #[must_use]
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    /// Returns the raw version.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// The version after this one. Saturates at `u32::MAX`, which no aggregate reaches.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl fmt::Display for AggSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn aggregate_kind_codes_are_pinned() {
        let codes: Vec<_> = AggKind::ALL.iter().map(|k| (*k, k.code())).collect();
        assert_eq!(
            codes,
            [
                (AggKind::Project, 1),
                (AggKind::Chat, 2),
                (AggKind::Task, 3),
                (AggKind::Run, 4),
                (AggKind::Session, 5),
                (AggKind::Host, 6),
                (AggKind::Settings, 7),
                (AggKind::Device, 8),
                (AggKind::Schedule, 9),
                (AggKind::Workflow, 10),
                (AggKind::NeedsYou, 11),
            ]
        );
        let unique: HashSet<_> = AggKind::ALL.iter().map(|k| k.code()).collect();
        assert_eq!(unique.len(), AggKind::ALL.len());
        for kind in AggKind::ALL {
            assert_eq!(AggKind::from_code(kind.code()), Some(*kind));
        }
        assert_eq!(AggKind::from_code(0), None);
    }

    #[test]
    fn aggregates_read_back_from_their_columns() {
        let chat = Aggregate::Chat(ChatId::generate());
        let session = Aggregate::Session(SessionId::generate());
        let item = Aggregate::NeedsYou(NeedsYouId::generate());
        for aggregate in [chat, session, item, Aggregate::Settings] {
            let read =
                Aggregate::from_columns(aggregate.kind().code(), &aggregate.id_bytes()).unwrap();
            assert_eq!(read, aggregate);
        }
        assert!(Aggregate::from_columns(AggKind::Task.code(), &[0; 16]).is_err());
        assert!(Aggregate::from_columns(AggKind::Chat.code(), &[0; 15]).is_err());
        assert!(Aggregate::from_columns(AggKind::Settings.code(), &[1; 16]).is_err());
    }
}
