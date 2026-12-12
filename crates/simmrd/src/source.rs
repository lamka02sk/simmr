//! Where topic views and their changes come from.
//!
//! The hub only needs three things from a source: the whole view at a position, the deltas a
//! change produces for one topic, and a stream of changes. [`StoreSource`] reads the database
//! through [`simmr_store::Reader`], and with [`StoreSource::with_live`] merges the engine's
//! live state into its snapshots; [`MemorySource`] is the in-memory implementation the tests
//! use.
//!
//! # Two counters
//!
//! A snapshot reflects a journal position (`as_of`) and a live number (`live_seq`). Committed
//! changes carry the position of their commit, live deltas their live number; both only rise,
//! in the order the broadcast delivers them, because one task (the engine) publishes both.
//! The hub skips a committed change at or below the snapshot's `as_of`, and a live delta at
//! or below its `live_seq`: those are already in the snapshot.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use simmr_engine::LiveView;
use simmr_engine::live::merge_transcript;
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
    /// The number of the last live delta the view includes; 0 for a topic with no live part.
    pub live_seq: u64,
    /// The view.
    pub body: TopicSnapshot,
}

impl Snapshot {
    /// The counters the snapshot reflects, for skipping the changes it already holds.
    #[must_use]
    pub const fn mark(&self) -> SnapshotMark {
        SnapshotMark {
            as_of: self.as_of,
            live_seq: self.live_seq,
        }
    }
}

/// The journal position and live number a snapshot reflects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotMark {
    /// The last journal position the snapshot includes.
    pub as_of: JournalPos,
    /// The last live number the snapshot includes.
    pub live_seq: u64,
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
        /// Its live number: rises by one with every live change.
        live_seq: u64,
    },
}

impl SourceEvent {
    /// The position the event reflects.
    #[must_use]
    pub fn as_of(&self) -> JournalPos {
        match self {
            Self::Committed { pos, .. } => *pos,
            Self::Live { as_of, .. } => *as_of,
        }
    }

    /// Whether a snapshot with this mark already holds the event: a committed change at or
    /// below its position, or a live change at or below its live number.
    #[must_use]
    pub fn is_in(&self, mark: SnapshotMark) -> bool {
        match self {
            Self::Committed { pos, .. } => *pos <= mark.as_of,
            Self::Live { live_seq, .. } => *live_seq <= mark.live_seq,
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
    /// produce nothing. The result is shared between the subscriptions on the same topic, so
    /// callers must treat it as immutable.
    ///
    /// # Errors
    ///
    /// [`SourceError`] when a changed row cannot be read.
    fn deltas(&self, topic: &Topic, event: &SourceEvent) -> Result<Arc<[Delta]>, SourceError>;

    /// Starts listening for changes. Subscribe before taking a snapshot: changes in between
    /// are then queued and skipped by their position instead of being lost.
    fn subscribe(&self) -> broadcast::Receiver<SourceEvent>;
}

/// A source backed by the daemon's database.
#[derive(Debug)]
pub struct StoreSource {
    reader: Mutex<Reader>,
    /// The engine's live state, merged into transcript snapshots and serving the Agents topic.
    live: Option<LiveView>,
    events: broadcast::Sender<SourceEvent>,
    /// Deltas already computed, so every subscription on a topic shares one read.
    deltas: Mutex<DeltaCache>,
    /// Wakes the subscriptions waiting for a read another one is doing.
    delta_ready: Condvar,
    /// Counts real reads, so a test can prove they are shared.
    #[cfg(test)]
    reads: std::sync::atomic::AtomicUsize,
    /// Counts condvar waits that returned, so a test can prove it took that path.
    #[cfg(test)]
    waits: std::sync::atomic::AtomicUsize,
}

/// How many bytes of computed deltas are kept for subscriptions catching up.
///
/// Every subscription consumes changes in order, so only recent positions are asked for
/// again; a subscriber that fell further behind recomputes instead of growing the cache.
const DELTA_CACHE_BYTES: usize = 4 * 1024 * 1024;

/// One cached computation: the shared deltas and their encoded size.
#[derive(Debug)]
struct Cached {
    deltas: Arc<[Delta]>,
    bytes: usize,
}

/// The deltas of recent changes, and which ones are being computed right now.
#[derive(Debug, Default)]
struct DeltaCache {
    entries: HashMap<(JournalPos, Topic), Cached>,
    order: VecDeque<(JournalPos, Topic)>,
    computing: HashSet<(JournalPos, Topic)>,
    bytes: usize,
}

impl DeltaCache {
    /// Stores a computed result, dropping the oldest until the cache is back under its
    /// byte bound. A single result larger than the bound is not kept.
    fn insert(&mut self, key: (JournalPos, Topic), deltas: Arc<[Delta]>) {
        let bytes = {
            let bodies: Vec<&simmr_proto::TopicDelta> =
                deltas.iter().map(|delta| &delta.body).collect();
            rmp_serde::to_vec(&bodies).map_or(0, |encoded| encoded.len())
                + deltas.len() * std::mem::size_of::<Delta>()
        };
        if let Some(old) = self.entries.insert(key.clone(), Cached { deltas, bytes }) {
            self.bytes = self.bytes.saturating_sub(old.bytes);
        } else {
            self.order.push_back(key);
        }
        self.bytes += bytes;
        while self.bytes > DELTA_CACHE_BYTES {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(removed.bytes);
            }
        }
    }
}

/// One in-progress delta computation: it marks the key while it runs and clears it, waking
/// the waiters, however it ends.
struct Computation<'a> {
    source: &'a StoreSource,
    key: (JournalPos, Topic),
}

impl Computation<'_> {
    /// Caches a successful result. Dropping the guard then clears the mark and notifies.
    fn record(self, deltas: &Result<Arc<[Delta]>, SourceError>) {
        if let Ok(deltas) = deltas
            && let Ok(mut cache) = self.source.deltas.lock()
        {
            cache.insert(self.key.clone(), Arc::clone(deltas));
        }
    }
}

impl Drop for Computation<'_> {
    fn drop(&mut self) {
        if let Ok(mut cache) = self.source.deltas.lock() {
            cache.computing.remove(&self.key);
        }
        self.source.delta_ready.notify_all();
    }
}

impl StoreSource {
    /// Wraps a read connection.
    #[must_use]
    pub fn new(reader: Reader) -> Self {
        Self::build(reader, None)
    }

    /// Wraps a read connection and the engine's live state: transcript snapshots then hold
    /// the items still streaming, and the Agents topic is served.
    #[must_use]
    pub fn with_live(reader: Reader, live: LiveView) -> Self {
        Self::build(reader, Some(live))
    }

    fn build(reader: Reader, live: Option<LiveView>) -> Self {
        let (events, _) = broadcast::channel(CHANGE_BUFFER);
        Self {
            reader: Mutex::new(reader),
            live,
            events,
            deltas: Mutex::new(DeltaCache::default()),
            delta_ready: Condvar::new(),
            #[cfg(test)]
            reads: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            waits: std::sync::atomic::AtomicUsize::new(0),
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

    /// Announces a change the daemon made in memory, such as streaming text, to every
    /// subscriber of `topic`. `live_seq` must rise by one with every call, and the live
    /// state a snapshot reads must already hold the change.
    pub fn publish_live(&self, topic: Topic, delta: TopicDelta, as_of: JournalPos, live_seq: u64) {
        let _ = self.events.send(SourceEvent::Live {
            topic,
            delta: Box::new(delta),
            as_of,
            live_seq,
        });
    }
}

impl TopicSource for StoreSource {
    fn snapshot(&self, topic: &Topic, resume: Option<Resume>) -> Result<Snapshot, SourceError> {
        let reader = self.reader.lock().map_err(|_| SourceError::Poisoned)?;
        match (topic, &self.live) {
            (Topic::Agents, Some(live)) => {
                let as_of = reader.last_pos()?;
                let agents = live.agents();
                Ok(Snapshot {
                    as_of,
                    live_seq: agents.live_seq,
                    body: TopicSnapshot::Agents(agents.view),
                })
            }
            (Topic::Transcript { session, .. }, Some(live)) => {
                // The store first, then the live state: an item leaves the live state only
                // after the commit holding it, so it is in one or both, and the store's copy
                // wins. Reading the live state first could add a delta published between
                // the two reads to an item the store already holds complete.
                let stored = reader.snapshot(topic, resume)?;
                let overlay = live.transcript(*session);
                let body = match stored.body {
                    TopicSnapshot::Transcript(mut view) => {
                        view.items = merge_transcript(view.items, &overlay);
                        TopicSnapshot::Transcript(view)
                    }
                    other => other,
                };
                Ok(Snapshot {
                    as_of: stored.as_of,
                    live_seq: overlay.live_seq,
                    body,
                })
            }
            _ => {
                let snapshot = reader.snapshot(topic, resume)?;
                Ok(Snapshot {
                    as_of: snapshot.as_of,
                    live_seq: 0,
                    body: snapshot.body,
                })
            }
        }
    }

    fn deltas(&self, topic: &Topic, event: &SourceEvent) -> Result<Arc<[Delta]>, SourceError> {
        let (pos, changes) = match event {
            SourceEvent::Committed { pos, changes } => (pos, changes),
            SourceEvent::Live {
                topic: changed,
                delta,
                as_of,
                ..
            } => {
                // Live deltas carry their body; there is nothing to read back. A transcript
                // delta reaches every subscription on its session, whatever its tail.
                return Ok(if simmr_engine::live::same_topic(changed, topic) {
                    Arc::from([Delta {
                        as_of: *as_of,
                        body: delta.as_ref().clone(),
                    }])
                } else {
                    Arc::from([])
                });
            }
        };
        // One read per change and topic, however many subscriptions ask for it: the first
        // computes, the others wait and take its result.
        let key = (*pos, topic.clone());
        let mut cache = self.deltas.lock().map_err(|_| SourceError::Poisoned)?;
        loop {
            if let Some(cached) = cache.entries.get(&key) {
                return Ok(Arc::clone(&cached.deltas));
            }
            if !cache.computing.contains(&key) {
                break;
            }
            cache = self
                .delta_ready
                .wait(cache)
                .map_err(|_| SourceError::Poisoned)?;
            #[cfg(test)]
            self.waits.fetch_add(1, Ordering::SeqCst);
        }
        cache.computing.insert(key.clone());
        drop(cache);
        // Removes the in-progress mark and wakes the waiters even if the read panics.
        let computation = Computation { source: self, key };

        let computed: Result<Arc<[Delta]>, SourceError> = match self.reader.lock() {
            Ok(reader) => {
                #[cfg(test)]
                self.reads.fetch_add(1, Ordering::SeqCst);
                reader
                    .deltas(topic, changes)
                    .map(|deltas| {
                        Arc::from(
                            deltas
                                .deltas
                                .into_iter()
                                .map(|body| Delta {
                                    as_of: deltas.as_of,
                                    body,
                                })
                                .collect::<Vec<_>>(),
                        )
                    })
                    .map_err(Into::into)
            }
            Err(_) => Err(SourceError::Poisoned),
        };
        computation.record(&computed);
        computed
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
        let next = self.position.fetch_add(1, Ordering::SeqCst) + 1;
        let as_of = JournalPos::new(next);
        let _ = self.events.send(SourceEvent::Live {
            topic,
            delta: Box::new(delta),
            as_of,
            live_seq: u64::try_from(next).unwrap_or(0),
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
            .map(|body| {
                let position = self.position.load(Ordering::SeqCst);
                Snapshot {
                    as_of: JournalPos::new(position),
                    live_seq: u64::try_from(position).unwrap_or(0),
                    body,
                }
            })
            .ok_or_else(|| {
                SourceError::Store(simmr_store::StoreError::TopicNotStored(topic.clone()))
            })
    }

    fn deltas(&self, topic: &Topic, event: &SourceEvent) -> Result<Arc<[Delta]>, SourceError> {
        match event {
            SourceEvent::Live {
                topic: changed,
                delta,
                as_of,
                ..
            } if changed == topic => Ok(Arc::from([Delta {
                as_of: *as_of,
                body: delta.as_ref().clone(),
            }])),
            _ => Ok(Arc::from([])),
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
    fn a_snapshot_holds_events_up_to_its_counters_and_no_further() {
        let mark = SnapshotMark {
            as_of: JournalPos::new(7),
            live_seq: 4,
        };
        let committed = |pos| SourceEvent::Committed {
            pos: JournalPos::new(pos),
            changes: Vec::new().into_boxed_slice(),
        };
        let live = |live_seq, as_of| SourceEvent::Live {
            topic: Topic::Sidebar,
            delta: Box::new(TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row("x")))),
            as_of: JournalPos::new(as_of),
            live_seq,
        };
        assert!(committed(6).is_in(mark), "below the position");
        assert!(committed(7).is_in(mark), "at the position");
        assert!(!committed(8).is_in(mark), "one above the position");

        assert!(live(3, 7).is_in(mark), "below the live number");
        assert!(live(4, 7).is_in(mark), "at the live number");
        assert!(!live(5, 7).is_in(mark), "one above the live number");
        // A live change is judged by its live number only, never by its position.
        assert!(
            !live(5, 2).is_in(mark),
            "an old position does not hide a new live change"
        );
        assert!(
            live(4, 99).is_in(mark),
            "a new position does not unhide an old one"
        );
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

    #[test]
    fn the_store_source_passes_live_deltas_to_their_topic_only() {
        let store = simmr_store::Store::open_in_memory().unwrap();
        let source = StoreSource::new(store.reader().unwrap());
        let mut events = source.subscribe();
        source.publish_live(
            Topic::Sidebar,
            TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row("live"))),
            JournalPos::new(3),
            1,
        );
        let event = events.try_recv().unwrap();
        assert_eq!(event.as_of(), JournalPos::new(3));
        let deltas = source.deltas(&Topic::Sidebar, &event).unwrap();
        assert_eq!(deltas.len(), 1);
        assert!(source.deltas(&Topic::Agents, &event).unwrap().is_empty());
    }

    #[test]
    fn subscriptions_to_one_change_share_a_single_read() {
        let store = simmr_store::Store::open_in_memory().unwrap();
        let source = StoreSource::new(store.reader().unwrap());
        let event = SourceEvent::Committed {
            pos: JournalPos::new(1),
            changes: Vec::new().into_boxed_slice(),
        };
        std::thread::scope(|scope| {
            let first = scope.spawn(|| source.deltas(&Topic::Sidebar, &event).unwrap());
            let second = scope.spawn(|| source.deltas(&Topic::Sidebar, &event).unwrap());
            let first = first.join().unwrap();
            let second = second.join().unwrap();
            assert!(first.is_empty() && second.is_empty());
            // Cache plus both results share one allocation; a copy would have one each.
            assert_eq!(std::sync::Arc::strong_count(&first), 3);
            assert_eq!(std::sync::Arc::strong_count(&second), 3);
        });
        assert_eq!(
            source.reads.load(Ordering::SeqCst),
            1,
            "the second subscription reused the first one's read"
        );
    }

    #[test]
    fn the_delta_cache_is_bounded_by_bytes() {
        let mut cache = DeltaCache::default();
        let one = Arc::from([Delta {
            as_of: JournalPos::new(1),
            body: TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row(&"x".repeat(1024 * 1024)))),
        }]);
        for pos in 0..8 {
            cache.insert((JournalPos::new(pos), Topic::Sidebar), Arc::clone(&one));
        }
        assert!(cache.bytes <= DELTA_CACHE_BYTES);
        assert!(cache.entries.len() < 8, "old entries were evicted");
        assert!(
            !cache
                .entries
                .contains_key(&(JournalPos::new(0), Topic::Sidebar)),
            "the oldest went first"
        );
    }

    #[test]
    fn a_subscription_waits_for_the_read_it_shares() {
        let store = simmr_store::Store::open_in_memory().unwrap();
        let source = StoreSource::new(store.reader().unwrap());
        let key = (JournalPos::new(7), Topic::Sidebar);
        {
            let mut cache = source.deltas.lock().unwrap();
            cache.computing.insert(key.clone());
        }
        std::thread::scope(|scope| {
            let event = SourceEvent::Committed {
                pos: key.0,
                changes: Vec::new().into_boxed_slice(),
            };
            let source_ref = &source;
            let waiter = scope.spawn(move || source_ref.deltas(&Topic::Sidebar, &event).unwrap());
            std::thread::sleep(std::time::Duration::from_millis(50));
            {
                let mut cache = source.deltas.lock().unwrap();
                cache.computing.remove(&key);
                cache.insert(key.clone(), Arc::from([]));
            }
            source.delta_ready.notify_all();
            assert!(waiter.join().unwrap().is_empty());
        });
        assert_eq!(
            source.waits.load(Ordering::SeqCst),
            1,
            "the waiter took the condvar path"
        );
        assert_eq!(
            source.reads.load(Ordering::SeqCst),
            0,
            "it used the shared result"
        );
    }
}
