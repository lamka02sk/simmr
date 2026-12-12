//! The envelope every journal event is stored in, and what an append reports.

use simmr_proto::{
    AnyId, ChatId, CommandId, Delivery, EventId, HostId, ItemIdx, JournalPos, NeedsYouRef, Reply,
    SessionRef, Timestamp,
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

/// Everything one decision of the engine writes, committed in one transaction by
/// [`Store::append`](crate::Store::append).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Commit {
    /// The events, in order.
    pub events: Vec<NewEvent>,
    /// The client command the events answer, recorded so a retry of the same command gets
    /// the same reply without being applied twice.
    pub applied: Option<AppliedCommand>,
}

/// A client command that was applied, and the reply it got.
#[derive(Clone, Debug, PartialEq)]
pub struct AppliedCommand {
    /// The command's idempotency key.
    pub command: CommandId,
    /// When it was applied; records older than a day are pruned.
    pub at: Timestamp,
    /// The reply to record, which the store completes with the commit's first position.
    pub reply: AppliedReply,
}

/// The reply of an applied command, as the engine knows it before the append.
///
/// `Accepted` and `Created` replies name the position of the command's first event, which
/// the store assigns during the append. The `…AtFirstEvent` forms let the store fill it in
/// inside the transaction, so the recorded reply and the events commit together.
/// [`Appended::reply`] returns the completed reply. Only `Accepted` and `Created` replies
/// are recorded; they hold positions and ids, never a secret.
#[derive(Clone, Debug, PartialEq)]
pub enum AppliedReply {
    /// `Reply::Accepted` at the position of the commit's first event.
    AcceptedAtFirstEvent(Delivery),
    /// `Reply::Created` of this entity at the position of the commit's first event.
    CreatedAtFirstEvent(AnyId),
    /// A reply complete already, such as one naming the position of an earlier commit.
    Fixed(Reply),
}

impl AppliedReply {
    /// The complete reply, given the position of the commit's first event.
    ///
    /// # Errors
    ///
    /// [`StoreError::UnrecordableReply`](crate::StoreError::UnrecordableReply) for an
    /// `…AtFirstEvent` form in a commit without events, and for a fixed reply other than
    /// `Accepted` or `Created`.
    pub fn resolve(&self, first: Option<JournalPos>) -> Result<Reply, crate::StoreError> {
        let missing = || {
            crate::StoreError::UnrecordableReply("a reply at the first event of an empty commit")
        };
        match self {
            Self::AcceptedAtFirstEvent(delivery) => Ok(Reply::Accepted {
                pos: first.ok_or_else(missing)?,
                delivery: *delivery,
            }),
            Self::CreatedAtFirstEvent(id) => Ok(Reply::Created {
                id: *id,
                pos: first.ok_or_else(missing)?,
            }),
            Self::Fixed(reply @ (Reply::Accepted { .. } | Reply::Created { .. })) => {
                Ok(reply.clone())
            }
            Self::Fixed(Reply::Transcript(_)) => {
                Err(crate::StoreError::UnrecordableReply("Transcript"))
            }
            Self::Fixed(Reply::Blob(_)) => Err(crate::StoreError::UnrecordableReply("Blob")),
            Self::Fixed(Reply::Done) => Err(crate::StoreError::UnrecordableReply("Done")),
        }
    }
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

/// Deltas of one topic and the journal position the rows in them reflect.
#[derive(Clone, Debug, PartialEq)]
pub struct Deltas {
    /// The journal position the deltas' rows were read at; the subscription's new `as_of`.
    /// It can be later than the commit that produced the changes, when another commit
    /// landed in between: the rows are then that later state, and `as_of` says so.
    pub as_of: JournalPos,
    /// The deltas, in the order of the changes.
    pub deltas: Vec<simmr_proto::TopicDelta>,
}

/// The result of an append.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Appended {
    /// The position of each event of the commit, in order. A repeated event reports the
    /// position it was first appended at.
    pub positions: Vec<JournalPos>,
    /// What changed in the projections, in the order it changed. Empty when every event
    /// was a repeat.
    pub changes: Vec<Change>,
    /// The applied command's reply as recorded, completed with the commit's first
    /// position; `None` when the commit carried no applied command.
    pub reply: Option<Reply>,
}
