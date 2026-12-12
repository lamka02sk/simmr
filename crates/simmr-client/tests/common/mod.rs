//! Helpers shared by the client's integration tests: a real daemon in the test
//! process, and a hand-written server for scripted frames.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use simmr_client::{
    Client, ClientConfig, ConnectionState, ReconnectPolicy, Subscription, SubscriptionEvent,
};
use simmr_proto::{
    BuildId, ChatActivity, ChatId, ChatRow, ClientMsg, ClientRole, DaemonId, DaemonState,
    PREAMBLE_LEN, ProtoVersion, ServerMsg, Sha256Digest, SidebarDelta, SidebarView, Timestamp,
    Topic, TopicDelta, TopicSnapshot, Welcome, decode_frame, encode_frame, preamble,
};
use simmrd::server::{HeadlessRouter, Identity, Limits, Server};
use simmrd::shutdown::Shutdown;
use simmrd::source::MemorySource;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::UnixListener;
use tokio::task::JoinHandle;

/// A reconnect policy for tests: quick retries, no jitter, no limit.
pub fn fast() -> ReconnectPolicy {
    let mut policy = ReconnectPolicy::default();
    policy.initial = Duration::from_millis(5);
    policy.max = Duration::from_millis(20);
    policy.jitter = 0;
    policy
}

/// A client config for tests.
pub fn config(role: ClientRole) -> ClientConfig {
    let mut config = ClientConfig::new(role);
    config.reconnect = fast();
    config
}

/// A daemon running in this process, restarted by tests that need it.
pub struct Daemon {
    _dir: tempfile::TempDir,
    socket: PathBuf,
    source: Arc<MemorySource>,
    limits: Limits,
    running: Option<(Shutdown, JoinHandle<Result<(), std::io::Error>>)>,
}

impl Daemon {
    /// Prepares a daemon on a fresh socket path, not started yet.
    pub fn new(source: Arc<MemorySource>, limits: Limits) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("simmrd.sock");
        Self {
            _dir: dir,
            socket,
            source,
            limits,
            running: None,
        }
    }

    /// The socket clients connect to.
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Binds the socket and serves until [`Daemon::stop`].
    pub async fn start(&mut self) {
        let _ = std::fs::remove_file(&self.socket);
        let listener = UnixListener::bind(&self.socket).unwrap();
        let shutdown = Shutdown::new();
        let server = Server::new(
            listener,
            self.source.clone(),
            Arc::new(HeadlessRouter),
            identity(),
            self.limits,
        );
        let task = tokio::spawn(server.run(shutdown.clone()));
        self.running = Some((shutdown, task));
    }

    /// Stops the daemon and waits until it has drained.
    pub async fn stop(&mut self) {
        if let Some((shutdown, task)) = self.running.take() {
            shutdown.trigger();
            task.await.unwrap().unwrap();
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some((shutdown, task)) = self.running.take() {
            shutdown.trigger();
            task.abort();
        }
    }
}

/// The daemon's identity in tests.
pub fn identity() -> Identity {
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

/// A sidebar source whose view exists and whose published deltas go to subscribers.
pub fn sidebar_source() -> Arc<MemorySource> {
    let source = Arc::new(MemorySource::new());
    source
        .set_view(
            Topic::Sidebar,
            TopicSnapshot::Sidebar(SidebarView { chats: Vec::new() }),
        )
        .unwrap();
    source
}

/// A sidebar delta naming one chat.
pub fn delta(title: &str) -> TopicDelta {
    TopicDelta::Sidebar(SidebarDelta::ChatUpserted(ChatRow {
        id: ChatId::generate(),
        title: title.to_owned(),
        last_activity: Timestamp::new(1),
        activity: ChatActivity::Idle,
        open_needs_you: 0,
    }))
}

/// Waits until the client's connection state satisfies `want`.
pub async fn wait_state(client: &Client, want: impl Fn(&ConnectionState) -> bool) {
    let mut state = client.state();
    tokio::time::timeout(Duration::from_secs(10), state.wait_for(|s| want(s)))
        .await
        .expect("the state was reached in time")
        .unwrap();
}

/// The next subscription event, or a panic after ten seconds.
pub async fn next(sub: &mut Subscription) -> SubscriptionEvent {
    tokio::time::timeout(Duration::from_secs(10), sub.next())
        .await
        .expect("an event arrives")
        .expect("the subscription is still open")
}

/// Closes a client, failing the test instead of hanging if the connection task
/// does not stop.
pub async fn close(client: Client) {
    tokio::time::timeout(Duration::from_secs(5), client.close())
        .await
        .expect("close returns");
}

/// A `Welcome` a hand-written server sends.
pub fn welcome(version: ProtoVersion) -> Welcome {
    Welcome {
        proto: version,
        daemon: DaemonId::from_uuid(uuid::Uuid::from_u128(7)),
        host_name: "fake".to_owned(),
        app_version: "0.0.0-fake".to_owned(),
        build: BuildId {
            git_sha: "fake".to_owned(),
            sha256: Sha256Digest::from_bytes([0; 32]),
        },
        role: ClientRole::Desktop,
        grants: Vec::new(),
        now: Timestamp::new(0),
        state: DaemonState::Ready,
        features: Vec::new(),
    }
}

/// Reads the client's preamble, answers with ours, reads `Hello` and sends
/// `Welcome` at `version`, as a hand-written server.
pub async fn serve_handshake<S>(stream: &mut S, buffer: &mut Vec<u8>, version: ProtoVersion)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut pre = [0u8; PREAMBLE_LEN];
    stream.read_exact(&mut pre).await.unwrap();
    assert_eq!(pre, preamble(ProtoVersion::CURRENT.major));
    stream
        .write_all(&preamble(ProtoVersion::CURRENT.major))
        .await
        .unwrap();
    let Some(ClientMsg::Hello(_)) = read_client(stream, buffer).await else {
        panic!("the first frame is Hello");
    };
    write_server(stream, &ServerMsg::Welcome(welcome(version))).await;
}

/// Reads one client frame, buffering until it is whole; `None` at end of stream.
pub async fn read_client<S: AsyncRead + Unpin>(
    stream: &mut S,
    buffer: &mut Vec<u8>,
) -> Option<ClientMsg> {
    loop {
        match decode_frame::<ClientMsg>(buffer) {
            Ok(Some(decoded)) => {
                buffer.drain(..decoded.consumed);
                return Some(decoded.msg);
            }
            Ok(None) => {}
            Err(err) => panic!("bad client frame: {err}"),
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.unwrap();
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

/// Writes one server frame.
pub async fn write_server<S: AsyncWrite + Unpin>(stream: &mut S, msg: &ServerMsg) {
    let mut frame = Vec::new();
    encode_frame(msg, &mut frame).unwrap();
    stream.write_all(&frame).await.unwrap();
}

/// Reads client frames until the next `Subscribe`, skipping any unsubscribe,
/// and returns its id.
pub async fn expect_subscribe<S: AsyncRead + Unpin>(
    stream: &mut S,
    buffer: &mut Vec<u8>,
) -> simmr_proto::SubId {
    loop {
        match read_client(stream, buffer).await {
            Some(ClientMsg::Subscribe { sub, .. }) => return sub,
            Some(_) => {}
            None => panic!("the client closed before subscribing"),
        }
    }
}
