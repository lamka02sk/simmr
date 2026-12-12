//! Fixtures shared by the crate's tests: an in-process daemon on a private
//! socket, a tokio runtime that drives it on the test thread, and sample views.
//!
//! Each test module uses what it needs from here.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use gpui_kit::TestAppContext;
use simmr_client::{Client, ClientConfig};
use simmr_proto::{
    AgentKind, AnyId, BuildId, ChatActivity, ChatHeader, ChatId, ChatRow, ChatSession, ChatStats,
    ChatView, ClientRole, DaemonId, Delivery, ErrorCode, HostId, JournalPos, ModelId,
    PermissionMode, ProtoError, Reply, Request, SessionConfig, SessionId, SessionRef, SessionState,
    Sha256Digest, SidebarView, Timestamp, Topic, TopicDelta, TopicSnapshot, Usage,
};
use simmrd::server::{
    Caller, HeadlessRouter, Identity, Limits, RequestRouter, RouteFuture, Server,
};
use simmrd::shutdown::Shutdown;
use simmrd::source::{
    CHANGE_BUFFER, Delta, MemorySource, Snapshot, SourceError, SourceEvent, TopicSource,
};
use tokio::net::UnixListener;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

/// A current-thread runtime, so tokio wakes come from the test thread.
///
/// GPUI's test scheduler rejects a foreground wake from another thread.
/// Time is paused: backoffs and timeouts complete on the runtime's clock as
/// soon as nothing else can run, so tests never wait on the wall clock or race
/// it on a loaded machine.
pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("the test runtime starts")
}

/// A topic source that reports how many subscriptions are open.
///
/// It owns the broadcast channel it hands to subscribers and forwards the
/// inner source's changes into it, so `receiver_count` is exactly the number
/// of subscriptions the daemon holds.
pub struct CountingSource {
    inner: Arc<MemorySource>,
    events: broadcast::Sender<SourceEvent>,
    fail_deltas: AtomicBool,
}

impl CountingSource {
    /// Wraps a fresh memory source; the forwarder runs on `runtime`.
    pub fn new(runtime: &tokio::runtime::Runtime) -> Arc<Self> {
        let inner = Arc::new(MemorySource::new());
        let (events, _) = broadcast::channel(CHANGE_BUFFER);
        let forwarder = Arc::clone(&inner);
        let sender = events.clone();
        runtime.spawn(async move {
            let mut changes = forwarder.subscribe();
            while let Ok(event) = changes.recv().await {
                let _ = sender.send(event);
            }
        });
        Arc::new(Self {
            inner,
            events,
            fail_deltas: AtomicBool::new(false),
        })
    }

    /// Makes every delta computation fail, which ends the daemon's
    /// subscriptions, while `fail` is set.
    pub fn fail_deltas(&self, fail: bool) {
        self.fail_deltas.store(fail, Ordering::SeqCst);
    }

    /// Sets the view a snapshot of `topic` returns.
    pub fn set_view(&self, topic: Topic, view: TopicSnapshot) -> Result<(), SourceError> {
        self.inner.set_view(topic, view)
    }

    /// Publishes a live delta.
    pub fn publish(&self, topic: Topic, delta: TopicDelta) -> Result<JournalPos, SourceError> {
        self.inner.publish(topic, delta)
    }

    /// How many subscriptions are open right now.
    pub fn live_subscriptions(&self) -> usize {
        self.events.receiver_count()
    }
}

impl TopicSource for CountingSource {
    fn snapshot(
        &self,
        topic: &Topic,
        resume: Option<simmr_proto::Resume>,
    ) -> Result<Snapshot, SourceError> {
        self.inner.snapshot(topic, resume)
    }

    fn deltas(&self, topic: &Topic, event: &SourceEvent) -> Result<Arc<[Delta]>, SourceError> {
        if self.fail_deltas.load(Ordering::SeqCst) {
            return Err(SourceError::Poisoned);
        }
        self.inner.deltas(topic, event)
    }

    fn subscribe(&self) -> broadcast::Receiver<SourceEvent> {
        self.events.subscribe()
    }
}

/// The fixed chat a [`RecordingRouter`] creates.
pub fn created_chat() -> ChatId {
    ChatId::from_uuid(uuid::Uuid::from_u128(42))
}

/// A router that records every request and can refuse to start chats, take
/// answers or stop turns.
#[derive(Default)]
pub struct RecordingRouter {
    requests: Mutex<Vec<Request>>,
    refuse_start: AtomicBool,
    refuse_answer: AtomicBool,
    refuse_interrupt: AtomicBool,
}

impl RecordingRouter {
    /// The requests the daemon routed, in order.
    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().expect("the request log").clone()
    }

    /// Makes `StartChat` fail while `refuse` is set.
    pub fn refuse_start(&self, refuse: bool) {
        self.refuse_start.store(refuse, Ordering::SeqCst);
    }

    /// Makes `Answer` fail with `Unsupported` while `refuse` is set, as the
    /// engine does for a kind it cannot answer yet.
    pub fn refuse_answer(&self, refuse: bool) {
        self.refuse_answer.store(refuse, Ordering::SeqCst);
    }

    /// Makes `Interrupt` fail while `refuse` is set, as a turn that cannot be
    /// stopped does.
    pub fn refuse_interrupt(&self, refuse: bool) {
        self.refuse_interrupt.store(refuse, Ordering::SeqCst);
    }
}

impl RequestRouter for RecordingRouter {
    fn route(&self, request: Request, _caller: Caller) -> RouteFuture<'_> {
        self.requests
            .lock()
            .expect("the request log")
            .push(request.clone());
        let result = match &request {
            Request::StartChat(_) if self.refuse_start.load(Ordering::SeqCst) => Err(
                ProtoError::new(ErrorCode::Unsupported, "no agent is running"),
            ),
            Request::StartChat(_) => Ok(Reply::Created {
                id: AnyId::Chat(created_chat()),
                pos: JournalPos::new(1),
            }),
            Request::Answer(_) if self.refuse_answer.load(Ordering::SeqCst) => Err(
                ProtoError::new(ErrorCode::Unsupported, "Question is not implemented yet"),
            ),
            Request::Interrupt(_) if self.refuse_interrupt.load(Ordering::SeqCst) => Err(
                ProtoError::new(ErrorCode::Conflict, "the turn cannot be stopped"),
            ),
            Request::RenameChat(_)
            | Request::ArchiveChat(_)
            | Request::Answer(_)
            | Request::Interrupt(_) => Ok(Reply::Accepted {
                pos: JournalPos::new(1),
                delivery: Delivery::Applied,
            }),
            _ => Err(ProtoError::new(ErrorCode::Unsupported, "not served")),
        };
        Box::pin(std::future::ready(result))
    }
}

/// A daemon in this process, on a private socket.
pub struct TestDaemon {
    _dir: Option<tempfile::TempDir>,
    socket: PathBuf,
    /// The topics it serves; tests set views, publish deltas and read the
    /// number of live subscriptions here.
    pub source: Arc<CountingSource>,
    shutdown: Shutdown,
    task: JoinHandle<Result<(), std::io::Error>>,
}

impl TestDaemon {
    /// Starts the daemon on a socket in a fresh temp dir, with the headless router.
    pub fn start(runtime: &tokio::runtime::Runtime) -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        let socket = dir.path().join("simmrd.sock");
        let mut daemon = Self::start_at(runtime, socket);
        daemon._dir = Some(dir);
        daemon
    }

    /// Starts the daemon on `socket` with the headless router.
    pub fn start_at(runtime: &tokio::runtime::Runtime, socket: PathBuf) -> Self {
        Self::start_with(runtime, socket, Arc::new(HeadlessRouter))
    }

    /// Starts the daemon on `socket` with `router`, which tests use to record
    /// requests.
    pub fn start_with(
        runtime: &tokio::runtime::Runtime,
        socket: PathBuf,
        router: Arc<dyn RequestRouter>,
    ) -> Self {
        let source = CountingSource::new(runtime);
        source
            .set_view(
                Topic::Sidebar,
                TopicSnapshot::Sidebar(SidebarView { chats: Vec::new() }),
            )
            .expect("the sidebar view is set");
        let listener = runtime
            .block_on(async { UnixListener::bind(&socket) })
            .expect("the test socket binds");
        let shutdown = Shutdown::new();
        let server = Server::new(
            listener,
            source.clone(),
            router,
            identity(),
            Limits::default(),
        );
        let task = runtime.spawn(server.run(shutdown.clone()));
        Self {
            _dir: None,
            socket,
            source,
            shutdown,
            task,
        }
    }

    /// The socket clients connect to.
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Stops the daemon abruptly, as if the process died: the listener and
    /// every connection task go away.
    pub fn stop(&mut self) {
        self.shutdown.trigger();
        self.task.abort();
    }

    /// Connects a desktop client on `runtime`.
    pub fn connect(&self, runtime: &tokio::runtime::Runtime) -> Arc<Client> {
        Arc::new(
            runtime
                .block_on(Client::connect(
                    &self.socket,
                    ClientConfig::new(ClientRole::Desktop),
                ))
                .expect("the test client connects"),
        )
    }
}

impl Drop for TestDaemon {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The daemon's identity in tests.
fn identity() -> Identity {
    Identity {
        daemon: DaemonId::from_uuid(uuid::Uuid::from_u128(1)),
        host_name: "test".to_owned(),
        app_version: "0.0.0-test".to_owned(),
        build: BuildId {
            git_sha: "test".to_owned(),
            sha256: Sha256Digest::from_bytes([0; 32]),
        },
    }
}

/// How long a test waits on real I/O before it gives up.
///
/// The runtime's clock is paused so backoffs are instant, but loopback I/O
/// still needs real time on a slow machine: waits are bounded by the wall
/// clock, never by a turn count.
pub const IO_WAIT: Duration = Duration::from_secs(10);

/// Lets the tokio tasks run, then the GPUI tasks they woke.
pub fn pump(runtime: &tokio::runtime::Runtime, cx: &mut TestAppContext) {
    runtime.block_on(async { tokio::time::sleep(Duration::from_millis(5)).await });
    cx.run_until_parked();
    // An update flushes GPUI's deferred effects, including entity releases.
    cx.update(|_| {});
    // A little real time for the socket round trips a loaded machine delays.
    std::thread::sleep(Duration::from_millis(1));
}

/// Pumps until `check` holds, failing the test after [`IO_WAIT`].
pub fn settle(
    runtime: &tokio::runtime::Runtime,
    cx: &mut TestAppContext,
    mut check: impl FnMut(&mut TestAppContext) -> bool,
) {
    let deadline = std::time::Instant::now() + IO_WAIT;
    while std::time::Instant::now() < deadline {
        if check(cx) {
            return;
        }
        pump(runtime, cx);
    }
    panic!("the bridge did not settle in {IO_WAIT:?}");
}

/// Pumps until the daemon's subscription count holds still, then asserts it.
///
/// The count settles only after every unsubscribe round-trip, so a leaked
/// subscription task shows up as a larger number.
pub fn expect_subscriptions(
    runtime: &tokio::runtime::Runtime,
    cx: &mut TestAppContext,
    source: &CountingSource,
    want: usize,
) {
    // An unsubscribe goes through the client's manager and the daemon's hub
    // before it lands, so wait for the exact count, bounded by real time.
    // Callers settle the entity state first, so a count that passes through
    // `want` on its way somewhere else cannot be mistaken for the end state.
    let deadline = std::time::Instant::now() + IO_WAIT;
    while source.live_subscriptions() != want && std::time::Instant::now() < deadline {
        pump(runtime, cx);
    }
    assert_eq!(
        source.live_subscriptions(),
        want,
        "live subscriptions after settling"
    );
}

/// A chat view with `session`, if any.
pub fn chat_view(id: ChatId, session: Option<SessionRef>) -> ChatView {
    ChatView {
        header: ChatHeader {
            id,
            title: format!("chat {id}"),
            created_at: Timestamp::new(0),
        },
        session: session.map(|session| ChatSession {
            session,
            state: SessionState::Ready,
        }),
        config: config(),
        stats: ChatStats {
            context: None,
            turns: 0,
            usage: Usage::default(),
            cost: None,
        },
        needs_you: Vec::new(),
    }
}

/// A sidebar row for a chat.
pub fn chat_row(id: ChatId, title: &str, last_activity: i64) -> ChatRow {
    ChatRow {
        id,
        title: title.to_owned(),
        last_activity: Timestamp::new(last_activity),
        activity: ChatActivity::Idle,
        open_needs_you: 0,
    }
}

/// A session reference on the local host.
pub fn session() -> SessionRef {
    SessionRef::new(HostId::LOCAL, SessionId::generate())
}

/// A session config for commands.
pub fn config() -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId("model-one".to_owned()),
        effort: None,
        mode: PermissionMode::AskFirst,
    }
}
