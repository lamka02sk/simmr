//! Where topic views and their changes come from.
//!
//! The hub only needs three things from a source: the whole view at a position, the deltas a
//! change produces for one topic, and a stream of changes. [`StoreSource`] reads the database
//! through [`simmr_store::Reader`]; [`MemorySource`] is the in-memory implementation the
//! tests use, and the shape the daemon's live buffer will take.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};

use simmr_proto::{JournalPos, Resume, Topic, TopicDelta, TopicSnapshot};
use simmr_store::{Change, Reader};
use tokio::sync::broadcast;

/// How many changes a source buffers before a slow subscriber is told it lagged.
pub const CHANGE_BUFFER: usize = 1024;

/// A topic's whole view and the journal position it reflects.
#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    /// The last position the view includes.
    pub as_of: JournalPos,
    /// The view.
    pub body: TopicSnapshot,
}

/// One delta and the position it reflects.
#[derive(Clone, Debug, PartialEq)]
pub struct Delta {
    /// The position the delta's rows reflect.
    pub as_of: JournalPos,
    /// The change.
    pub body: TopicDelta,
}

/// Something that may have changed a topic's view.
#[derive(Clone, Debug)]
pub enum SourceEvent {
    /// The store committed these projection changes at this position.
    Committed {
        /// The last journal position of the commit.
        pos: JournalPos,
        /// What changed.
        changes: Box<[Change]>,
    },
    /// A change the daemon produced in memory, such as streaming text.
    Live {
        /// The topic it changes.
        topic: Topic,
        /// The change.
        delta: Box<TopicDelta>,
        /// The position it reflects.
        as_of: JournalPos,
    },
}

impl SourceEvent {
    /// The position the event reflects. Everything at or below a snapshot's position is
    /// already in that snapshot.
    #[must_use]
    pub fn as_of(&self) -> JournalPos {
        match self {
            Self::Committed { pos, .. } => *pos,
            Self::Live { as_of, .. } => *as_of,
        }
    }
}

/// What a [`TopicSource`] can fail with.
#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    /// The store could not answer, for example because the query is not written yet.
    #[error(transparent)]
    Store(#[from] simmr_store::StoreError),
    /// A lock was poisoned by a panic in another thread.
    #[error("a topic source lock was poisoned")]
    Poisoned,
}

/// Serves a topic's snapshot and the deltas of changes to it.
///
/// Implementations must be safe from several connection tasks at once. They may block, for
/// example on SQLite reads: the hub calls them on blocking threads, never on an async worker.
pub trait TopicSource: Send + Sync {
    /// The whole view of `topic` at the source's current position, or a resumed transcript.
    ///
    /// # Errors
    ///
    /// [`SourceError`] when the view cannot be read.
    fn snapshot(&self, topic: &Topic, resume: Option<Resume>) -> Result<Snapshot, SourceError>;

    /// The deltas `event` produces for `topic`, in order. Events that do not touch the topic
    /// produce nothing.
    ///
    /// # Errors
    ///
    /// [`SourceError`] when a changed row cannot be read.
    fn deltas(&self, topic: &Topic, event: &SourceEvent) -> Result<Vec<Delta>, SourceError>;

    /// Starts listening for changes. Subscribe before taking a snapshot: changes in between
    /// are then queued and skipped by their position instead of being lost.
    fn subscribe(&self) -> broadcast::Receiver<SourceEvent>;
}

/// A source backed by the daemon's database.
#[derive(Debug)]
pub struct StoreSource {
    reader: Mutex<Reader>,
    events: broadcast::Sender<SourceEvent>,
}

impl StoreSource {
    /// Wraps a read connection.
    #[must_use]
    pub fn new(reader: Reader) -> Self {
        let (events, _) = broadcast::channel(CHANGE_BUFFER);
        Self {
            reader: Mutex::new(reader),
            events,
        }
    }

    /// Announces a commit's projection changes to every subscriber. The writer calls this
    /// after it commits, so subscribers see changes in journal order.
    pub fn publish(&self, pos: JournalPos, changes: Vec<Change>) {
        let _ = self.events.send(SourceEvent::Committed {
            pos,
            changes: changes.into_boxed_slice(),
        });
    }
}

impl TopicSource for StoreSource {
    fn snapshot(&self, topic: &Topic, resume: Option<Resume>) -> Result<Snapshot, SourceError> {
        let reader = self.reader.lock().map_err(|_| SourceError::Poisoned)?;
        let snapshot = reader.snapshot(topic, resume)?;
        Ok(Snapshot {
            as_of: snapshot.as_of,
            body: snapshot.body,
        })
    }

    fn deltas(&self, topic: &Topic, event: &SourceEvent) -> Result<Vec<Delta>, SourceError> {
        let SourceEvent::Committed { changes, .. } = event else {
            return Ok(Vec::new());
        };
        let reader = self.reader.lock().map_err(|_| SourceError::Poisoned)?;
        let deltas = reader.deltas(topic, changes)?;
        Ok(deltas
            .deltas
            .into_iter()
            .map(|body| Delta {
                as_of: deltas.as_of,
                body,
            })
            .collect())
    }

    fn subscribe(&self) -> broadcast::Receiver<SourceEvent> {
        self.events.subscribe()
    }
}

/// An in-memory source for tests and for live, unjournaled changes.
///
/// It keeps one view per topic and a position that every [`MemorySource::publish`] advances.
/// Published deltas are not folded into the stored view: a test sets the view it wants a
/// snapshot to show.
#[derive(Debug)]
pub struct MemorySource {
    state: Mutex<MemoryState>,
    position: AtomicI64,
    events: broadcast::Sender<SourceEvent>,
}

#[derive(Debug, Default)]
struct MemoryState {
    views: HashMap<Topic, TopicSnapshot>,
}

impl MemorySource {
    /// Creates an empty source.
    #[must_use]
    pub fn new() -> Self {
        let (events, _) = broadcast::channel(CHANGE_BUFFER);
        Self {
            state: Mutex::new(MemoryState::default()),
            position: AtomicI64::new(0),
            events,
        }
    }

    /// Sets the view a snapshot of `topic` returns.
    ///
    /// # Errors
    ///
    /// [`SourceError::Poisoned`] when another thread panicked while holding the state.
    pub fn set_view(&self, topic: Topic, view: TopicSnapshot) -> Result<(), SourceError> {
        self.state
            .lock()
            .map_err(|_| SourceError::Poisoned)?
            .views
            .insert(topic, view);
        Ok(())
    }

    /// Publishes a live delta, advancing the position. Returns the new position.
    ///
    /// # Errors
    ///
    /// [`SourceError::Poisoned`] when another thread panicked while holding the state.
    pub fn publish(&self, topic: Topic, delta: TopicDelta) -> Result<JournalPos, SourceError> {
        let as_of = JournalPos::new(self.position.fetch_add(1, Ordering::SeqCst) + 1);
        let _ = self.events.send(SourceEvent::Live {
            topic,
            delta: Box::new(delta),
            as_of,
        });
        Ok(as_of)
    }
}

impl Default for MemorySource {
    fn default() -> Self {
        Self::new()
    }
}

impl TopicSource for MemorySource {
    fn snapshot(&self, topic: &Topic, _resume: Option<Resume>) -> Result<Snapshot, SourceError> {
        let state = self.state.lock().map_err(|_| SourceError::Poisoned)?;
        state
            .views
            .get(topic)
            .cloned()
            .map(|body| Snapshot {
                as_of: JournalPos::new(self.position.load(Ordering::SeqCst)),
                body,
            })
            .ok_or_else(|| {
                SourceError::Store(simmr_store::StoreError::TopicNotStored(topic.clone()))
            })
    }

    fn deltas(&self, topic: &Topic, event: &SourceEvent) -> Result<Vec<Delta>, SourceError> {
        match event {
            SourceEvent::Live {
                topic: changed,
                delta,
                as_of,
            } if changed == topic => Ok(vec![Delta {
                as_of: *as_of,
                body: delta.as_ref().clone(),
            }]),
            _ => Ok(Vec::new()),
        }
    }

    fn subscribe(&self) -> broadcast::Receiver<SourceEvent> {
        self.events.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simmr_proto::{ChatId, SidebarDelta, SidebarView};

    fn row(title: &str) -> simmr_proto::ChatRow {
        simmr_proto::ChatRow {
            id: ChatId::generate(),
            title: title.to_owned(),
            last_activity: simmr_proto::Timestamp::new(1),
            activity: simmr_proto::ChatActivity::Idle,
            open_needs_you: 0,
        }
    }

    #[test]
    fn memory_source_snapshots_its_view_and_positions_its_changes() {
        let source = MemorySource::new();
        source
            .set_view(
                Topic::Sidebar,
                TopicSnapshot::Sidebar(SidebarView {
                    chats: vec![row("first")],
                }),
            )
            .unwrap();
        let mut events = source.subscribe();
        let snapshot = source.snapshot(&Topic::Sidebar, None).unwrap();
        assert_eq!(snapshot.as_of, JournalPos::new(0));

        let pos = source
            .publish(
                Topic::Sidebar,
                TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row("second"))),
            )
            .unwrap();
        assert_eq!(pos, JournalPos::new(1));
        let event = events.try_recv().unwrap();
        assert_eq!(event.as_of(), pos);
        assert_eq!(source.deltas(&Topic::Sidebar, &event).unwrap().len(), 1);
        assert!(
            source.deltas(&Topic::Agents, &event).unwrap().is_empty(),
            "other topics see nothing"
        );
    }
}
