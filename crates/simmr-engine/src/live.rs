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
//!   for its turn, and the Agents topic are never journaled. The engine changes the
//!   [`LiveView`] through its [`LiveWriter`], which returns the change's live number, and
//!   then calls [`ChangeSink::live`] with the delta and that number.
//!
//! # Ordering between snapshots and live deltas
//!
//! A committed change is skipped by a new subscription when its position is at or below the
//! snapshot's `as_of`. That rule does not work for live deltas: many of them share one
//! journal position, so a delta published just after a snapshot would carry the snapshot's
//! own `as_of` and be dropped. Live deltas therefore carry their own counter, `live_seq`,
//! which rises by one with every live delta. A snapshot reads the overlay and its
//! `live_seq` under one lock ([`LiveView::transcript`]); the hub skips a live delta whose
//! `live_seq` is at or below the snapshot's, and a committed change whose position is at or
//! below its `as_of`. Both counters rise in the order the hub receives events, because the
//! engine task is the only publisher of either.
//!
//! The view holds only what was published: the engine changes it at the moment it
//! publishes the matching delta, never earlier. Coalesced text
//! ([`events`](crate::events)) is therefore written to the view when the merged delta is
//! published, not as each piece arrives.
//!
//! # Merging the overlay into a snapshot
//!
//! Every item has its index from the moment it starts streaming, and the completed item
//! keeps it. The engine removes an item from the overlay only after the commit that holds
//! it returned. A transcript snapshot reads the **store first** (its `as_of`) and **the
//! overlay second** (its `live_seq`), and keeps the store's item where both have one
//! ([`merge_transcript`]). An item is then in one or both, never neither. Reading the
//! overlay first would be wrong: a text delta published between the two reads, for an item
//! whose commit lands in between too, would show in the snapshot's store copy and again as
//! a delta after it.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use simmr_proto::{
    AgentEntry, AgentsView, ItemBody, ItemIdx, JournalPos, SessionRef, ToolOutput, Topic,
    TopicDelta, TranscriptItem,
};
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
/// Cloneable and cheap to read from any thread; only the [`LiveWriter`] changes it. Readers
/// never wait on the engine for long: the writer holds the lock only to copy values in.
#[derive(Clone, Debug, Default)]
pub struct LiveView {
    state: Arc<RwLock<LiveState>>,
}

/// The one handle that changes a [`LiveView`]. The engine holds it; tests of the hub use it
/// to stand in for the engine.
///
/// Every change that clients must see returns its live number, the `live_seq` of the
/// [`LiveDelta`] to publish for it next. Publish in the order the numbers were given.
#[derive(Debug)]
pub struct LiveWriter {
    view: LiveView,
}

/// What a [`LiveView`] holds.
#[derive(Debug)]
struct LiveState {
    /// The number of the last live delta published.
    live_seq: u64,
    /// Items not journaled yet, per session, by index: streaming assistant text and
    /// thinking, tool calls whose input has not arrived, and user messages waiting for the
    /// turn that takes them.
    transcripts: BTreeMap<SessionRef, BTreeMap<ItemIdx, TranscriptItem>>,
    /// The Agents topic.
    agents: AgentsView,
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

    /// An empty view and the writer that changes it.
    #[must_use]
    pub fn with_writer() -> (Self, LiveWriter) {
        let view = Self::new();
        let writer = LiveWriter { view: view.clone() };
        (view, writer)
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

    fn read(&self) -> RwLockReadGuard<'_, LiveState> {
        // The state is plain data written in short closures; a panic in one cannot leave
        // it in a shape later readers would misread, so a poisoned lock is still usable.
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, LiveState> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }
}

impl LiveWriter {
    /// The view this writer changes.
    #[must_use]
    pub const fn view(&self) -> &LiveView {
        &self.view
    }

    /// Adds an item that is not journaled yet, or replaces it. Returns the live number of
    /// the `ItemAppended` to publish.
    pub fn upsert_item(&self, session: SessionRef, item: TranscriptItem) -> u64 {
        let mut state = self.view.write();
        state
            .transcripts
            .entry(session)
            .or_default()
            .insert(item.idx, item);
        next(&mut state)
    }

    /// Appends text to a live item: to an assistant's text, a thinking item's text, or a
    /// tool call's output. Returns the live number of the `TextDelta` or `ThinkingDelta` to
    /// publish, or `None` when the session has no such live item (nothing changed).
    pub fn append_text(&self, session: SessionRef, idx: ItemIdx, text: &str) -> Option<u64> {
        let mut state = self.view.write();
        let item = state.transcripts.get_mut(&session)?.get_mut(&idx)?;
        match &mut item.body {
            ItemBody::Assistant { text: so_far } => so_far.push_str(text),
            ItemBody::Thinking { text: so_far } => {
                so_far.get_or_insert_with(String::new).push_str(text)
            }
            ItemBody::ToolCall(call) => match &mut call.output {
                Some(output) => output.text.push_str(text),
                None => {
                    call.output = Some(ToolOutput {
                        text: text.to_owned(),
                        truncated: false,
                        full: None,
                    });
                }
            },
            ItemBody::User { .. }
            | ItemBody::NeedsYou(_)
            | ItemBody::Marker(_)
            | ItemBody::Error { .. } => {
                return None;
            }
        }
        Some(next(&mut state))
    }

    /// Removes a live item once the commit that journals it has returned. Publishes
    /// nothing: the committed item replaces it at the same index.
    pub fn remove_item(&self, session: SessionRef, idx: ItemIdx) -> Option<TranscriptItem> {
        let mut state = self.view.write();
        let items = state.transcripts.get_mut(&session)?;
        let removed = items.remove(&idx);
        if items.is_empty() {
            state.transcripts.remove(&session);
        }
        removed
    }

    /// Adds or replaces an agent's entry. Returns the live number of the `AgentUpserted`
    /// to publish.
    pub fn upsert_agent(&self, entry: AgentEntry) -> u64 {
        let mut state = self.view.write();
        let agents = &mut state.agents.agents;
        match agents
            .iter_mut()
            .find(|e| e.host == entry.host && e.agent == entry.agent)
        {
            Some(existing) => *existing = entry,
            None => agents.push(entry),
        }
        next(&mut state)
    }
}

/// Takes the next live number.
fn next(state: &mut LiveState) -> u64 {
    state.live_seq += 1;
    state.live_seq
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
    let mut merged: BTreeMap<ItemIdx, TranscriptItem> =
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
    fn every_published_change_takes_the_next_number_and_reads_see_it() {
        let (view, writer) = LiveView::with_writer();
        let session = SessionRef::new(HostId::LOCAL, SessionId::from_uuid(Uuid::nil()));
        assert_eq!(
            writer.upsert_item(session, item(4, ItemState::Streaming, "par")),
            1
        );
        assert_eq!(
            writer.append_text(session, ItemIdx::new(4), "tial"),
            Some(2)
        );
        assert_eq!(
            writer.append_text(session, ItemIdx::new(9), "x"),
            None,
            "no such item"
        );
        let live = view.transcript(session);
        assert_eq!(live.live_seq, 2);
        assert_eq!(live.items.len(), 1);
        assert!(matches!(&live.items[0].body, ItemBody::Assistant { text } if text == "partial"));

        assert!(writer.remove_item(session, ItemIdx::new(4)).is_some());
        assert_eq!(view.live_seq(), 2, "a removal publishes nothing");
        assert!(view.transcript(session).items.is_empty());

        let entry = crate::agents::probing(simmr_proto::AgentKind::ClaudeCode);
        assert_eq!(writer.upsert_agent(entry.clone()), 3);
        assert_eq!(writer.upsert_agent(entry), 4);
        let agents = view.agents();
        assert_eq!((agents.live_seq, agents.view.agents.len()), (4, 1));
        assert!(std::ptr::eq(writer.view(), writer.view()));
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
