//! Fixtures shared by the crate's tests: an in-process daemon on a private
//! socket, a tokio runtime that drives it on the test thread, and sample views.
//!
//! Each test module uses what it needs from here.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use gpui_kit::TestAppContext;
use simmr_client::{Client, ClientConfig};
use simmr_proto::{
    AgentKind, BuildId, ChatActivity, ChatHeader, ChatId, ChatRow, ChatSession, ChatStats,
    ChatView, ClientRole, DaemonId, HostId, ModelId, PermissionMode, SessionConfig, SessionId,
    SessionRef, SessionState, Sha256Digest, SidebarView, Timestamp, Topic, TopicSnapshot, Usage,
};
use simmrd::server::{HeadlessRouter, Identity, Limits, RequestRouter, Server};
use simmrd::shutdown::Shutdown;
use simmrd::source::MemorySource;
use tokio::net::UnixListener;
use tokio::task::JoinHandle;

/// A current-thread runtime, so tokio wakes come from the test thread.
///
/// GPUI's test scheduler rejects a foreground wake from another thread.
pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the test runtime starts")
}

/// A daemon in this process, on a private socket.
pub struct TestDaemon {
    _dir: tempfile::TempDir,
    socket: PathBuf,
    /// The topics it serves; tests set views and publish deltas here.
    pub source: Arc<MemorySource>,
    shutdown: Shutdown,
    task: JoinHandle<Result<(), std::io::Error>>,
}

impl TestDaemon {
    /// Starts the daemon with the headless router.
    pub fn start(runtime: &tokio::runtime::Runtime) -> Self {
        Self::start_with(runtime, Arc::new(HeadlessRouter))
    }

    /// Starts the daemon with `router`, which tests use to record requests.
    pub fn start_with(runtime: &tokio::runtime::Runtime, router: Arc<dyn RequestRouter>) -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        let socket = dir.path().join("simmrd.sock");
        let source = Arc::new(MemorySource::new());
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
            _dir: dir,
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

/// Lets the tokio tasks run, then the GPUI tasks they woke.
pub fn pump(runtime: &tokio::runtime::Runtime, cx: &mut TestAppContext) {
    runtime.block_on(async { tokio::time::sleep(Duration::from_millis(5)).await });
    cx.run_until_parked();
}

/// Pumps until `check` holds, failing the test after about a second.
pub fn settle(
    runtime: &tokio::runtime::Runtime,
    cx: &mut TestAppContext,
    mut check: impl FnMut(&mut TestAppContext) -> bool,
) {
    for _ in 0..200 {
        if check(cx) {
            return;
        }
        pump(runtime, cx);
    }
    panic!("the bridge did not settle");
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
        model: ModelId("model".to_owned()),
        effort: None,
        mode: PermissionMode::AskFirst,
    }
}
