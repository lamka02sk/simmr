//! A subscriber gets no committed change its snapshot already holds, and loses none after it.
//!
//! The source commits at positions N-1 and N after the hub subscribed and before the
//! snapshot is read at N, then at N+1 after the read. Only N+1 may reach the subscriber.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "test code")]

use std::sync::Arc;
use std::time::Duration;

use simmr_proto::{
    ChatActivity, ChatId, ChatRow, JournalPos, ServerMsg, SidebarDelta, SidebarView, SubId,
    Timestamp, Topic, TopicDelta, TopicSnapshot, decode_frame,
};
use simmrd::outbound::{Outbound, OutboundQueue};
use simmrd::source::{Delta, Snapshot, SourceError, SourceEvent, TopicSource};
use tokio::sync::broadcast;

/// The position the snapshot reflects.
const N: i64 = 10;

/// A source whose journal moves on while the hub takes its snapshot.
struct Moving {
    events: broadcast::Sender<SourceEvent>,
}

impl Moving {
    fn commit(&self, pos: i64) {
        let _ = self.events.send(SourceEvent::Committed {
            pos: JournalPos::new(pos),
            changes: Vec::new().into_boxed_slice(),
        });
    }
}

fn row(title: String) -> ChatRow {
    ChatRow {
        id: ChatId::from_uuid(uuid::Uuid::nil()),
        title,
        last_activity: Timestamp::new(1),
        activity: ChatActivity::Idle,
        open_needs_you: 0,
    }
}

impl TopicSource for Moving {
    fn snapshot(
        &self,
        _topic: &Topic,
        _resume: Option<simmr_proto::Resume>,
    ) -> Result<Snapshot, SourceError> {
        // After the hub subscribed, before the read: the snapshot holds both.
        self.commit(N - 1);
        self.commit(N);
        let snapshot = Snapshot {
            as_of: JournalPos::new(N),
            live_seq: 0,
            body: TopicSnapshot::Sidebar(SidebarView { chats: Vec::new() }),
        };
        // After the read: the subscriber must get it.
        self.commit(N + 1);
        Ok(snapshot)
    }

    fn deltas(&self, _topic: &Topic, event: &SourceEvent) -> Result<Arc<[Delta]>, SourceError> {
        // One delta per commit, naming its position, so the test sees which ones passed.
        Ok(Arc::from([Delta {
            as_of: event.as_of(),
            body: TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row(format!(
                "commit {}",
                event.as_of().get()
            )))),
        }]))
    }

    fn subscribe(&self) -> broadcast::Receiver<SourceEvent> {
        self.events.subscribe()
    }
}

async fn next_msg(out: &mut tokio::sync::mpsc::Receiver<Outbound>) -> ServerMsg {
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
async fn committed_changes_the_snapshot_holds_are_skipped_and_later_ones_sent() {
    let (events, _keep) = broadcast::channel(16);
    let source = Arc::new(Moving { events });
    let (queue, mut out) = OutboundQueue::new(1024 * 1024);
    let sub = SubId::new(1);
    let task = simmrd::hub::spawn(source, queue, sub, Topic::Sidebar, None)
        .await
        .unwrap();

    let ServerMsg::Snapshot { as_of, .. } = next_msg(&mut out).await else {
        panic!("the snapshot comes first");
    };
    assert_eq!(as_of, JournalPos::new(N));

    let ServerMsg::Delta { seq, as_of, .. } = next_msg(&mut out).await else {
        panic!("a delta follows");
    };
    assert_eq!(
        as_of,
        JournalPos::new(N + 1),
        "a commit the snapshot holds was sent again"
    );
    assert_eq!(seq, 1);

    // Nothing else is on its way: a later commit is the next delta.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(out.try_recv().is_err(), "only the commit after N was sent");
    task.abort();
}
