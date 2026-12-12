//! A subscriber that joins while an item streams gets every piece of text exactly once.
//!
//! The engine's half (a [`LiveWriter`] that changes the view before each live delta is
//! published, and removes an item only after its commit) is played by the test; the
//! daemon's half is the real `StoreSource` and hub.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "test code")]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use simmr_engine::live::transcript_topic;
use simmr_engine::{LiveView, LiveWriter};
use simmr_proto::{
    AgentKind, ChatId, EventId, HostId, ItemBody, ItemIdx, ItemState, JournalPos, ModelId,
    PermissionMode, ServerMsg, SessionConfig, SessionId, SessionRef, SubId, Timestamp, Topic,
    TopicDelta, TopicSnapshot, TranscriptDelta, TranscriptItem, TurnIdx, decode_frame,
};
use simmr_store::payload::{
    ChatCreated, ItemCompleted, ItemContent, SessionAttached, SessionOwner, SessionStarted,
    TurnStarted,
};
use simmr_store::{Actor, AggSeq, Aggregate, Commit, Event, NewEvent, Store};
use simmrd::outbound::OutboundQueue;
use simmrd::source::{Snapshot, SourceError, SourceEvent, StoreSource, TopicSource};

/// Stands in for the engine: one writer of the journal and of the live view.
struct Engine {
    store: Store,
    writer: LiveWriter,
    source: Arc<StoreSource>,
    seqs: HashMap<Aggregate, u32>,
    session: SessionRef,
}

impl Engine {
    fn commit(&mut self, aggregate: Aggregate, actor: Actor, event: impl Into<Event>) {
        let seq = self.seqs.entry(aggregate).or_insert(0);
        *seq += 1;
        let appended = self
            .store
            .append(&Commit {
                events: vec![NewEvent {
                    event_id: EventId::generate(),
                    at: Timestamp::new(1_765_000_000_000),
                    aggregate,
                    agg_seq: AggSeq::new(*seq),
                    actor,
                    cause: None,
                    event: event.into(),
                }],
                applied: None,
            })
            .unwrap();
        let pos = *appended.positions.last().unwrap();
        self.source.publish(pos, appended.changes);
    }

    fn as_of(&self) -> JournalPos {
        self.store.reader().unwrap().last_pos().unwrap()
    }

    /// Changes the view first, then publishes the delta with the number it got.
    fn stream(&self, text: &str) {
        let live_seq = self
            .writer
            .append_text(self.session, ItemIdx::new(0), text)
            .unwrap();
        self.source.publish_live(
            transcript_topic(self.session),
            TopicDelta::Transcript(TranscriptDelta::TextDelta {
                item: ItemIdx::new(0),
                text: text.to_owned(),
            }),
            self.as_of(),
            live_seq,
        );
    }
}

/// The daemon's source, with the engine streaming more text on either side of the
/// snapshot's read, as can happen between the hub's subscribe and its snapshot.
struct Racing {
    inner: Arc<StoreSource>,
    engine: Mutex<Engine>,
}

impl TopicSource for Racing {
    fn snapshot(
        &self,
        topic: &Topic,
        resume: Option<simmr_proto::Resume>,
    ) -> Result<Snapshot, SourceError> {
        let engine = self.engine.lock().unwrap();
        // Lands after the hub subscribed and before the read: the snapshot holds it, so
        // the queued delta must be skipped.
        engine.stream(" wor");
        let snapshot = self.inner.snapshot(topic, resume)?;
        // Lands after the read, at the same journal position as the snapshot: it must be
        // delivered, which skipping live deltas by position would not do.
        engine.stream("ld");
        Ok(snapshot)
    }

    fn deltas(
        &self,
        topic: &Topic,
        event: &SourceEvent,
    ) -> Result<Arc<[simmrd::source::Delta]>, SourceError> {
        self.inner.deltas(topic, event)
    }

    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<SourceEvent> {
        self.inner.subscribe()
    }
}

fn config() -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId("model-a".to_owned()),
        effort: None,
        mode: PermissionMode::AskFirst,
    }
}

async fn next_msg(out: &mut tokio::sync::mpsc::Receiver<simmrd::outbound::Outbound>) -> ServerMsg {
    let frame = tokio::time::timeout(Duration::from_secs(5), out.recv())
        .await
        .expect("a message in time")
        .expect("the queue is open");
    decode_frame::<ServerMsg>(&frame.frame)
        .unwrap()
        .expect("a whole frame")
        .msg
}

#[tokio::test]
async fn a_late_subscriber_gets_streamed_text_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("simmr.db")).unwrap();
    let (view, writer) = LiveView::with_writer();
    let source = Arc::new(StoreSource::with_live(store.reader().unwrap(), view));
    let chat = ChatId::generate();
    let session_id = SessionId::generate();
    let session = SessionRef::new(HostId::LOCAL, session_id);
    let mut engine = Engine {
        store,
        writer,
        source: Arc::clone(&source),
        seqs: HashMap::new(),
        session,
    };

    engine.commit(
        Aggregate::Chat(chat),
        Actor::Engine,
        ChatCreated {
            title: "Streaming".to_owned(),
            host: HostId::LOCAL,
            config: config(),
        },
    );
    engine.commit(
        Aggregate::Session(session_id),
        Actor::Engine,
        SessionStarted {
            owner: SessionOwner::Chat(chat),
            config: config(),
            native_id: None,
        },
    );
    engine.commit(
        Aggregate::Chat(chat),
        Actor::Engine,
        SessionAttached { session },
    );
    engine.commit(
        Aggregate::Session(session_id),
        Actor::Engine,
        TurnStarted {
            turn: TurnIdx::new(0),
        },
    );

    // The item starts streaming before anyone subscribes.
    let first = engine.writer.upsert_item(
        session,
        TranscriptItem {
            idx: ItemIdx::new(0),
            turn: TurnIdx::new(0),
            at: Timestamp::new(1_765_000_000_000),
            state: ItemState::Streaming,
            body: ItemBody::Assistant {
                text: "Hello".to_owned(),
            },
        },
    );
    assert_eq!(first, 1);

    let racing = Arc::new(Racing {
        inner: Arc::clone(&source),
        engine: Mutex::new(engine),
    });
    let (queue, mut out) = OutboundQueue::new(1024 * 1024);
    let sub = SubId::new(1);
    let task = simmrd::hub::spawn(
        Arc::clone(&racing) as Arc<dyn TopicSource>,
        queue,
        sub,
        Topic::Transcript { session, tail: 50 },
        None,
    )
    .await
    .unwrap();

    let ServerMsg::Snapshot { body, as_of, .. } = next_msg(&mut out).await else {
        panic!("the snapshot comes first");
    };
    let TopicSnapshot::Transcript(snapshot) = *body else {
        panic!("a transcript snapshot");
    };
    assert_eq!(snapshot.items.len(), 1);
    assert!(
        matches!(&snapshot.items[0].body, ItemBody::Assistant { text } if text == "Hello wor"),
        "the snapshot holds what was streamed before its read: {:?}",
        snapshot.items[0].body
    );

    let ServerMsg::Delta { seq, body, .. } = next_msg(&mut out).await else {
        panic!("a delta follows");
    };
    assert_eq!(seq, 1);
    assert_eq!(
        body,
        TopicDelta::Transcript(TranscriptDelta::TextDelta {
            item: ItemIdx::new(0),
            text: "ld".to_owned(),
        }),
        "only the text after the read is delivered, once"
    );

    // The item completes: committed first, removed from the overlay after.
    {
        let mut engine = racing.engine.lock().unwrap();
        engine.commit(
            Aggregate::Session(session_id),
            Actor::Agent {
                session: session_id,
            },
            ItemCompleted {
                idx: ItemIdx::new(0),
                turn: TurnIdx::new(0),
                at: Timestamp::new(1_765_000_000_000),
                content: ItemContent::Assistant {
                    text: "Hello world".to_owned(),
                },
            },
        );
        assert!(
            engine
                .writer
                .remove_item(session, ItemIdx::new(0))
                .is_some()
        );
    }
    let ServerMsg::Delta {
        seq,
        body,
        as_of: after,
        ..
    } = next_msg(&mut out).await
    else {
        panic!("the completed item follows");
    };
    assert_eq!(seq, 2);
    assert!(after > as_of);
    let TopicDelta::Transcript(
        TranscriptDelta::ItemAppended(item) | TranscriptDelta::ItemUpdated(item),
    ) = body
    else {
        panic!("a transcript item, got {body:?}");
    };
    assert_eq!(item.state, ItemState::Complete);
    assert!(matches!(&item.body, ItemBody::Assistant { text } if text == "Hello world"));
    assert!(out.try_recv().is_err(), "nothing else was sent");

    task.abort();
}
