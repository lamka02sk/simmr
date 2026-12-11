//! The envelope every journal event is stored in, and what an append reports.

use simmr_proto::{
    ChatId, CommandId, EventId, HostId, ItemIdx, JournalPos, NeedsYouRef, SessionRef, Timestamp,
};

use crate::actor::Actor;
use crate::aggregate::{AggSeq, Aggregate};
use crate::event::Event;
use crate::payload::SettingKey;

/// An event the engine wants appended to this daemon's journal.
///
/// The engine fills in everything that is a decision: the id, the time and the aggregate's
/// next version. The store adds the position. Nothing here reads a clock or generates an id,
/// so replaying the same input appends the same events.
#[derive(Clone, Debug, PartialEq)]
pub struct NewEvent {
    /// Unique id, UUID v7. Appending an event whose id is already in the journal with the
    /// same content is a no-op, which makes a retried append safe.
    pub event_id: EventId,
    /// When it happened, on this host's clock. For display only; order is by position.
    pub at: Timestamp,
    /// The aggregate it belongs to.
    pub aggregate: Aggregate,
    /// The aggregate version this event creates: one more than the aggregate's version in
    /// the journal, or the append fails with a conflict.
    pub agg_seq: AggSeq,
    /// Who caused it.
    pub actor: Actor,
    /// The request that caused it, if any.
    pub cause: Option<CommandId>,
    /// The event.
    pub event: Event,
}

/// Everything the journal stores about an event apart from its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Envelope {
    /// Position in this daemon's journal.
    pub pos: JournalPos,
    /// The host the event comes from; [`HostId::LOCAL`] for this daemon's own events.
    pub host: HostId,
    /// Position in the origin host's journal; equal to `pos` for local events.
    pub origin_pos: JournalPos,
    /// The event's id.
    pub event_id: EventId,
    /// When it happened, on the origin host's clock.
    pub at: Timestamp,
    /// The aggregate it belongs to.
    pub aggregate: Aggregate,
    /// The aggregate version it created.
    pub agg_seq: AggSeq,
    /// The schema number its payload was written with, before any upcasting.
    pub schema: u16,
    /// Who caused it.
    pub actor: Actor,
    /// The request that caused it, if any.
    pub cause: Option<CommandId>,
}

/// An event read from the journal: its envelope and its payload in the current schema.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredEvent {
    /// The envelope.
    pub envelope: Envelope,
    /// The event, upcast to the current schema of its kind.
    pub event: Event,
}

/// Something a commit changed in the projections, for the hub to turn into deltas.
///
/// A change names the entity, not its new value: the hub reads the whole row back, as topics
/// send whole replacements.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Change {
    /// A chat row changed: title, settings, session, activity.
    Chat(ChatId),
    /// A chat was archived and leaves the sidebar.
    ChatArchived(ChatId),
    /// A session row changed: state, settings, context, totals.
    Session(SessionRef),
    /// A transcript item was added.
    ItemAppended {
        /// The session.
        session: SessionRef,
        /// The item.
        idx: ItemIdx,
    },
    /// A transcript item was replaced.
    ItemUpdated {
        /// The session.
        session: SessionRef,
        /// The item.
        idx: ItemIdx,
    },
    /// A needs-you item was raised.
    NeedsYouOpened(NeedsYouRef),
    /// A needs-you item was answered or voided.
    NeedsYouClosed(NeedsYouRef),
    /// A setting changed.
    Setting(SettingKey),
}

/// The result of an append.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Appended {
    /// The position of each event of the batch, in order. A repeated event reports the
    /// position it was first appended at.
    pub positions: Vec<JournalPos>,
    /// What changed in the projections, in the order it changed. Empty when every event
    /// was a repeat.
    pub changes: Vec<Change>,
}
