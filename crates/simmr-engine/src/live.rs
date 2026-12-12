//! How the engine's changes reach subscribers: committed changes and live deltas through a
//! [`ChangeSink`], and what is not in the store through a [`LiveView`].
//!
//! # Two kinds of change
//!
//! - **Committed.** After every commit the engine calls [`ChangeSink::committed`] with the
//!   commit's last journal position and the projection [`Change`]s the store reported. The
//!   hub reads the changed rows back and sends whole-row deltas, as it does today
//!   (`simmrd`'s `StoreSource::publish`).
//! - **Live.** Streaming text and thinking, items still streaming, a user message waiting
//!   for its turn, and the Agents topic are never journaled. The engine first updates the
//!   [`LiveView`], then calls [`ChangeSink::live`] with the delta.
//!
//! # Ordering between snapshots and live deltas
//!
//! A committed change is skipped by a new subscription when its position is at or below the
//! snapshot's `as_of`. That rule does not work for live deltas: many of them share one
//! journal position, so a delta published just after a snapshot would carry the snapshot's
//! own `as_of` and be dropped. Live deltas therefore carry their own counter, `live_seq`,
//! which rises by one with every live delta. A snapshot reads the overlay and its
//! `live_seq` under one lock ([`LiveView::transcript`]); the hub skips a live delta whose
//! `live_seq` is at or below the snapshot's. [`wiring`](crate::wiring) lists the change
//! this needs in `simmrd`'s hub.
//!
//! # Merging the overlay into a snapshot
//!
//! Every item has its index from the moment it starts streaming, and the completed item
//! keeps it. The engine removes an item from the overlay only after the commit that holds
//! it returned. A snapshot is therefore the store's items plus the overlay's items whose
//! index the store does not have yet ([`merge_transcript`]): never neither, and when both,
//! the store's complete one.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use simmr_proto::{AgentsView, JournalPos, SessionRef, Topic, TopicDelta, TranscriptItem};
use simmr_store::Change;

/// Where the engine announces its changes. `simmrd` implements it on top of its topic
/// source; tests record what they get.
///
/// Calls come from the engine task, in order, and must not block: forward to a channel or
/// a broadcast and return.
pub trait ChangeSink: Send + Sync + 'static {
    /// A commit returned. `pos` is the position of its last event; `changes` are the
    /// projection changes the store reported, in order. Not called for a commit whose
    /// events were all repeats.
    fn committed(&self, pos: JournalPos, changes: &[Change]);

    /// A live delta. The [`LiveView`] already reflects it when this is called.
    fn live(&self, delta: LiveDelta);
}

/// A change that is not in the journal: streaming text, items still streaming, the
/// Agents topic.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveDelta {
    /// The topic it changes; for a transcript, [`transcript_topic`].
    pub topic: Topic,
    /// The change.
    pub delta: TopicDelta,
    /// The last journal position at the time, for the delta's `as_of`.
    pub as_of: JournalPos,
    /// Rises by one with every live delta, from 1. A snapshot whose live part has the same
    /// or a higher number already holds this delta.
    pub live_seq: u64,
}

/// A sink that drops everything, for an engine nobody subscribes to.
#[derive(Clone, Copy, Debug, Default)]
pub struct NullSink;

impl ChangeSink for NullSink {
    fn committed(&self, _pos: JournalPos, _changes: &[Change]) {}

    fn live(&self, _delta: LiveDelta) {}
}

/// The engine's in-memory state that snapshots need and the store does not hold.
///
/// Cloneable and cheap to read from any thread; only the engine task writes it. Readers
/// never wait on the engine for long: the engine holds the lock only to copy values in.
#[derive(Clone, Debug, Default)]
pub struct LiveView {
    state: Arc<RwLock<LiveState>>,
}

/// What a [`LiveView`] holds.
#[derive(Debug)]
pub(crate) struct LiveState {
    /// The number of the last live delta published.
    pub(crate) live_seq: u64,
    /// Items not journaled yet, per session, by index: streaming assistant text and
    /// thinking, tool calls whose input has not arrived, and user messages waiting for the
    /// turn that takes them.
    pub(crate) transcripts: BTreeMap<SessionRef, BTreeMap<simmr_proto::ItemIdx, TranscriptItem>>,
    /// The Agents topic.
    pub(crate) agents: AgentsView,
}

impl Default for LiveState {
    fn default() -> Self {
        Self {
            live_seq: 0,
            transcripts: BTreeMap::new(),
            agents: AgentsView { agents: Vec::new() },
        }
    }
}

/// The live part of one session's transcript.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LiveTranscript {
    /// The number of the last live delta these items reflect.
    pub live_seq: u64,
    /// Items not journaled yet, in index order.
    pub items: Vec<TranscriptItem>,
}

/// The Agents topic and the live delta it reflects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveAgents {
    /// The number of the last live delta the view reflects.
    pub live_seq: u64,
    /// The view.
    pub view: AgentsView,
}

impl LiveView {
    /// An empty view.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The number of the last live delta published.
    #[must_use]
    pub fn live_seq(&self) -> u64 {
        self.read().live_seq
    }

    /// The items of `session` that are not journaled yet, with the live number they
    /// reflect, read together.
    #[must_use]
    pub fn transcript(&self, session: SessionRef) -> LiveTranscript {
        let state = self.read();
        LiveTranscript {
            live_seq: state.live_seq,
            items: state
                .transcripts
                .get(&session)
                .map(|items| items.values().cloned().collect())
                .unwrap_or_default(),
        }
    }

    /// The Agents topic, with the live number it reflects.
    #[must_use]
    pub fn agents(&self) -> LiveAgents {
        let state = self.read();
        LiveAgents {
            live_seq: state.live_seq,
            view: state.agents.clone(),
        }
    }

    /// Changes the state. For the engine task only; keep the closure short and free of
    /// I/O, because readers wait for it.
    #[allow(dead_code, reason = "used by the engine loop once it is filled in")]
    pub(crate) fn update<R>(&self, change: impl FnOnce(&mut LiveState) -> R) -> R {
        change(&mut self.write())
    }

    fn read(&self) -> RwLockReadGuard<'_, LiveState> {
        // The state is plain data written in short closures; a panic in one cannot leave
        // it in a shape later readers would misread, so a poisoned lock is still usable.
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, LiveState> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The topic a live transcript delta of `session` names.
///
/// A transcript subscription's topic includes its `tail`, which only shapes its snapshot.
/// Live deltas are not per subscription, so they name the session with a `tail` of 0, and
/// the hub matches them with [`same_topic`].
#[must_use]
pub const fn transcript_topic(session: SessionRef) -> Topic {
    Topic::Transcript { session, tail: 0 }
}

/// Whether a live delta published on `published` belongs to a subscription on
/// `subscribed`: the same topic, with transcripts compared by session only.
#[must_use]
pub fn same_topic(published: &Topic, subscribed: &Topic) -> bool {
    match (published, subscribed) {
        (Topic::Transcript { session: a, .. }, Topic::Transcript { session: b, .. }) => a == b,
        _ => published == subscribed,
    }
}

/// Adds the live items to a transcript snapshot's items.
///
/// `stored` are the journaled items in index order. A live item is added when no stored
/// item has its index; the result stays in index order. This is the merge rule of the
/// [module documentation](self).
#[must_use]
pub fn merge_transcript(stored: Vec<TranscriptItem>, live: &LiveTranscript) -> Vec<TranscriptItem> {
    let mut merged: BTreeMap<simmr_proto::ItemIdx, TranscriptItem> =
        stored.into_iter().map(|item| (item.idx, item)).collect();
    for item in &live.items {
        merged.entry(item.idx).or_insert_with(|| item.clone());
    }
    merged.into_values().collect()
}

#[cfg(test)]
mod tests {
    use simmr_proto::{
        HostId, ItemBody, ItemIdx, ItemState, SessionId, Timestamp, TranscriptDelta, TurnIdx,
    };
    use uuid::Uuid;

    use super::*;

    fn item(idx: u32, state: ItemState, text: &str) -> TranscriptItem {
        TranscriptItem {
            idx: ItemIdx::new(idx),
            turn: TurnIdx::new(0),
            at: Timestamp::new(0),
            state,
            body: ItemBody::Assistant {
                text: text.to_owned(),
            },
        }
    }

    #[test]
    fn the_store_wins_over_the_overlay_and_order_is_by_index() {
        let stored = vec![
            item(0, ItemState::Complete, "hi"),
            item(1, ItemState::Complete, "done"),
        ];
        let live = LiveTranscript {
            live_seq: 7,
            items: vec![
                item(1, ItemState::Streaming, "do"),
                item(2, ItemState::Streaming, "next"),
            ],
        };
        let merged = merge_transcript(stored, &live);
        let texts: Vec<_> = merged
            .iter()
            .map(|item| match &item.body {
                ItemBody::Assistant { text } => text.as_str(),
                _ => "",
            })
            .collect();
        assert_eq!(texts, ["hi", "done", "next"]);
        assert_eq!(merged[2].state, ItemState::Streaming);
    }

    #[test]
    fn a_read_returns_items_with_the_number_they_reflect() {
        let view = LiveView::new();
        let session = SessionRef::new(HostId::LOCAL, SessionId::from_uuid(Uuid::nil()));
        view.update(|state| {
            state.live_seq = 3;
            state
                .transcripts
                .entry(session)
                .or_default()
                .insert(ItemIdx::new(4), item(4, ItemState::Streaming, "par"));
        });
        let live = view.transcript(session);
        assert_eq!(live.live_seq, 3);
        assert_eq!(live.items.len(), 1);
        assert_eq!(view.live_seq(), 3);
        assert!(view.agents().view.agents.is_empty());
    }

    #[test]
    fn transcripts_match_by_session_whatever_their_tail() {
        let session = SessionRef::new(HostId::LOCAL, SessionId::from_uuid(Uuid::nil()));
        let other = SessionRef::new(HostId::LOCAL, SessionId::from_uuid(Uuid::from_u128(1)));
        let subscribed = Topic::Transcript { session, tail: 50 };
        assert!(same_topic(&transcript_topic(session), &subscribed));
        assert!(!same_topic(&transcript_topic(other), &subscribed));
        assert!(same_topic(&Topic::Agents, &Topic::Agents));
        assert!(!same_topic(&Topic::Agents, &Topic::Sidebar));
    }

    #[test]
    fn the_null_sink_takes_anything() {
        let sink = NullSink;
        sink.committed(JournalPos::new(1), &[]);
        sink.live(LiveDelta {
            topic: Topic::Sidebar,
            delta: TopicDelta::Transcript(TranscriptDelta::TextDelta {
                item: ItemIdx::new(0),
                text: String::new(),
            }),
            as_of: JournalPos::new(1),
            live_seq: 1,
        });
    }
}
