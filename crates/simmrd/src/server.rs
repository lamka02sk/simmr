//! The unix socket server: preamble and handshake, role checks, requests and the hub that
//! turns source changes into per-subscription snapshots and deltas.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use simmr_proto::{
    BuildId, ClientMsg, ClientRole, CodecError, DaemonId, DaemonState, EndReason, ErrorCode,
    ErrorDetail, FRAME_HEADER_LEN, Grant, LinkKind, Noise, Notice, PreambleError, PreambleScan,
    ProtoError, ProtoVersion, Rejected, Reply, Request, RequestId, Resume, Retry, ServerMsg, SubId,
    Timestamp, Topic, VersionRange, Welcome, check_major, decode_frame, encode_frame, negotiate,
    preamble, scan_preamble,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{
    UnixListener, UnixStream,
    unix::{OwnedReadHalf, OwnedWriteHalf},
};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, warn};

use crate::hub;
use crate::outbound::{Outbound, OutboundQueue, ReleaseHandle, SendError};
use crate::role::{self, Ancestry};
use crate::shutdown::{self, Shutdown};
use crate::source::TopicSource;

/// How long the daemon waits for open connections to finish after it stops accepting.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a closing connection may take to write what is queued before it is cut.
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a client has to send its preamble and `Hello`.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the accept loop waits after a failed accept.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// How many read bytes are buffered between frames.
const READ_CHUNK: usize = 8 * 1024;

/// How long an applied command is remembered for a retry.
const COMMAND_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// How often expired commands are swept, instead of on every lookup.
const COMMAND_PRUNE_EVERY: Duration = Duration::from_secs(60);

/// How one daemon names itself to clients.
#[derive(Clone, Debug)]
pub struct Identity {
    /// Stable id of this install.
    pub daemon: DaemonId,
    /// Name of the machine.
    pub host_name: String,
    /// Version of this binary.
    pub app_version: String,
    /// Exact build of this binary.
    pub build: BuildId,
}

/// The limits of one daemon and one connection.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// How many bytes may wait for one client before its subscriptions lag.
    pub outbound_bytes: usize,
    /// How many subscriptions one connection may hold.
    pub max_subscriptions: usize,
    /// How many connections the daemon serves at once.
    pub max_connections: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            outbound_bytes: 4 * 1024 * 1024,
            max_subscriptions: 64,
            max_connections: 128,
        }
    }
}

/// Decides what a request does. The engine implements it later; [`HeadlessRouter`] is what
/// a daemon without one answers.
pub trait RequestRouter: Send + Sync {
    /// Returns the reply to `request`.
    ///
    /// # Errors
    ///
    /// A [`ProtoError`] the client gets in its `Response`.
    fn route(&self, request: &Request) -> Result<Reply, ProtoError>;
}

/// The router of a daemon without an engine: it knows only the requests that need none.
#[derive(Clone, Copy, Debug)]
pub struct HeadlessRouter;

impl RequestRouter for HeadlessRouter {
    fn route(&self, request: &Request) -> Result<Reply, ProtoError> {
        match request {
            Request::ClientPresence(_) => Ok(Reply::Done),
            _ => Err(ProtoError::new(
                ErrorCode::Unsupported,
                format!("{} is not served yet", request.kind()),
            )),
        }
    }
}

/// The listening server. Build it, then [`Server::run`] it with the shutdown signal.
pub struct Server {
    listener: UnixListener,
    source: Arc<dyn TopicSource>,
    router: Arc<dyn RequestRouter>,
    identity: Identity,
    limits: Limits,
}

impl Server {
    /// Creates a server on an already-bound listener.
    #[must_use]
    pub fn new(
        listener: UnixListener,
        source: Arc<dyn TopicSource>,
        router: Arc<dyn RequestRouter>,
        identity: Identity,
        limits: Limits,
    ) -> Self {
        Self {
            listener,
            source,
            router,
            identity,
            limits,
        }
    }

    /// Accepts connections until `shutdown` fires, then drains them and closes.
    ///
    /// A failed accept is logged and retried: a transient file descriptor shortage must not
    /// take the daemon down.
    pub async fn run(self, shutdown: Shutdown) -> Result<(), io::Error> {
        let Server {
            listener,
            source,
            router,
            identity,
            limits,
        } = self;
        let context = Arc::new(ConnectionContext {
            source,
            router,
            commands: CommandLog::new(COMMAND_TTL),
            identity,
            limits,
            shutdown: shutdown.clone(),
            uid: role::process_uid(),
            pid: std::process::id(),
        });
        let mut tasks = JoinSet::new();
        let mut stop = shutdown.subscribe();
        loop {
            tokio::select! {
                biased;
                _ = shutdown::wait(&mut stop) => break,
                joined = tasks.join_next(), if !tasks.is_empty() => { let _ = joined; }
                accepted = listener.accept() => {
                    let (stream, _) = match accepted {
                        Ok(pair) => pair,
                        Err(err) => {
                            warn!(error = %err, "accepting a connection failed; retrying");
                            tokio::time::sleep(ACCEPT_BACKOFF).await;
                            continue;
                        }
                    };
                    while tasks.try_join_next().is_some() {}
                    if tasks.len() >= limits.max_connections {
                        debug!(limit = limits.max_connections, "connection limit reached; refusing a client");
                        continue;
                    }
                    tasks.spawn(handle_connection(stream, Arc::clone(&context)));
                }
            }
        }
        drop(listener);
        let deadline = tokio::time::sleep(DRAIN_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                _ = &mut deadline => { tasks.abort_all(); break }
                joined = tasks.join_next() => { if joined.is_none() { break } }
            }
        }
        while tasks.join_next().await.is_some() {}
        Ok(())
    }
}

/// Everything the connections of one daemon share.
struct ConnectionContext {
    source: Arc<dyn TopicSource>,
    router: Arc<dyn RequestRouter>,
    commands: CommandLog,
    identity: Identity,
    limits: Limits,
    shutdown: Shutdown,
    uid: Option<u32>,
    pid: u32,
}

/// What a connection agreed in its handshake.
struct Session {
    role: ClientRole,
    proto: ProtoVersion,
    grants: Vec<Grant>,
}

/// Accepts one connection and serves it until it ends.
async fn handle_connection(stream: UnixStream, context: Arc<ConnectionContext>) {
    let peer = match stream.peer_cred() {
        Ok(peer) => peer,
        Err(err) => {
            debug!(error = %err, "cannot read the peer's credentials");
            return;
        }
    };
    if context.uid.is_none() || Some(peer.uid()) != context.uid {
        warn!(uid = peer.uid(), "refusing a connection from another user");
        return;
    }
    // Classify the peer before reading anything: the client must not choose when the check
    // runs by delaying its frames.
    let ancestry = peer
        .pid()
        .and_then(|pid| u32::try_from(pid).ok())
        .map_or(Ancestry::Unknown, |pid| role::ancestry(pid, context.pid));
    match serve(stream, &context, ancestry).await {
        Ok(()) => debug!("connection closed"),
        Err(err) => debug!(error = err.kind(), "connection ended"),
    }
}

/// Runs the handshake, then the frame loop.
async fn serve(
    mut stream: UnixStream,
    context: &ConnectionContext,
    ancestry: Ancestry,
) -> Result<(), ConnError> {
    let (session, buffered) =
        tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake(&mut stream, context, ancestry))
            .await
            .map_err(|_| ConnError::HandshakeTimeout)??;
    debug!(role = ?session.role, proto = %session.proto, "client connected");
    let (read, write) = stream.into_split();
    let (queue, out) = OutboundQueue::new(context.limits.outbound_bytes);
    let mut writer = tokio::spawn(write_loop(write, out, queue.release_handle()));
    Connection {
        context,
        session,
        queue,
        subs: Subscriptions::default(),
        shutting_down: false,
        restart: false,
    }
    .run(read, buffered, &mut writer)
    .await
}

/// Drains one connection's queue into its socket until the queue is closed.
async fn write_loop(
    mut write: OwnedWriteHalf,
    mut out: mpsc::Receiver<Outbound>,
    release: ReleaseHandle,
) -> io::Result<()> {
    while let Some(queued) = out.recv().await {
        write.write_all(&queued.frame).await?;
        release.release(queued.frame.len());
    }
    write.shutdown().await
}

/// Reads the preamble and the `Hello`, answers `Welcome` or `Rejected`, and returns the
/// session plus any frames that arrived together with the `Hello`.
async fn handshake(
    stream: &mut UnixStream,
    context: &ConnectionContext,
    ancestry: Ancestry,
) -> Result<(Session, Vec<u8>), ConnError> {
    let mut pre = [0u8; simmr_proto::PREAMBLE_LEN];
    stream.read_exact(&mut pre).await?;
    let major = match scan_preamble(&pre, Noise::Forbidden)? {
        PreambleScan::Found { major, .. } => major,
        PreambleScan::NeedMore => return Err(ConnError::ShortPreamble),
    };
    check_major(ProtoVersion::CURRENT.major, major)?;
    stream
        .write_all(&preamble(ProtoVersion::CURRENT.major))
        .await?;

    let mut buffered = Vec::new();
    let Some(first) = read_msg(stream, &mut buffered).await? else {
        return Err(ConnError::Closed);
    };
    let Incoming::Frame(ClientMsg::Hello(hello)) = first else {
        reject(
            stream,
            ProtoError::new(ErrorCode::BadRequest, "the first frame must be Hello"),
        )
        .await?;
        return Err(ConnError::Closed);
    };

    let ours = VersionRange::served_by_daemon(ProtoVersion::CURRENT);
    let proto = match negotiate(ours, hello.versions(), LinkKind::Client) {
        Ok(proto) => proto,
        Err(err) => {
            write_msg(stream, &ServerMsg::Rejected(Rejected::from(err))).await?;
            return Err(ConnError::Closed);
        }
    };
    if let Some(reason) = role::role_rejection(hello.role, &hello.auth, ancestry) {
        reject(stream, ProtoError::new(ErrorCode::Unauthorized, reason)).await?;
        return Err(ConnError::Closed);
    }

    let welcome = Welcome {
        proto,
        daemon: context.identity.daemon,
        host_name: context.identity.host_name.clone(),
        app_version: context.identity.app_version.clone(),
        build: context.identity.build.clone(),
        role: hello.role,
        grants: Vec::new(),
        now: Timestamp::new(now_ms()),
        state: DaemonState::Ready,
        features: Vec::new(),
    };
    write_msg(stream, &ServerMsg::Welcome(welcome)).await?;
    Ok((
        Session {
            role: hello.role,
            proto,
            grants: Vec::new(),
        },
        buffered,
    ))
}

/// Sends a `Rejected` frame.
async fn reject(stream: &mut UnixStream, error: ProtoError) -> Result<(), ConnError> {
    write_msg(
        stream,
        &ServerMsg::Rejected(Rejected {
            code: error.code,
            message: error.message,
            detail: error.detail,
        }),
    )
    .await
}

/// The connection's subscriptions, owned so that every exit path aborts them.
#[derive(Debug, Default)]
struct Subscriptions {
    tasks: HashMap<SubId, JoinHandle<()>>,
}

impl Subscriptions {
    /// Ends one subscription and waits until its task is gone.
    async fn end(&mut self, sub: SubId) {
        if let Some(task) = self.tasks.remove(&sub) {
            task.abort();
            let _ = task.await;
        }
    }

    /// Ends every subscription and waits until the tasks are gone.
    async fn end_all(&mut self) {
        let tasks: Vec<_> = self.tasks.drain().map(|(_, task)| task).collect();
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }

    /// Forgets subscriptions whose task has ended, so their id can be used again.
    fn prune_finished(&mut self) {
        self.tasks.retain(|_, task| !task.is_finished());
    }
}

impl Drop for Subscriptions {
    fn drop(&mut self) {
        for task in self.tasks.values() {
            task.abort();
        }
    }
}

/// One client connection after the handshake.
struct Connection<'a> {
    context: &'a ConnectionContext,
    session: Session,
    queue: OutboundQueue,
    subs: Subscriptions,
    shutting_down: bool,
    restart: bool,
}

impl Connection<'_> {
    /// The frame loop: reads client frames until the client or the daemon closes, then
    /// stops the writer. Cleanup runs on every exit path.
    async fn run(
        mut self,
        read: OwnedReadHalf,
        buffered: Vec<u8>,
        writer: &mut JoinHandle<io::Result<()>>,
    ) -> Result<(), ConnError> {
        let outcome = self.read_loop(read, buffered).await;
        self.finish(writer).await;
        outcome
    }

    async fn read_loop(
        &mut self,
        mut read: OwnedReadHalf,
        mut buffered: Vec<u8>,
    ) -> Result<(), ConnError> {
        let mut stop = self.context.shutdown.subscribe();
        loop {
            tokio::select! {
                biased;
                _ = shutdown::wait(&mut stop) => {
                    self.shutting_down = true;
                    self.restart = self.context.shutdown.restart_requested();
                    return Ok(());
                }
                incoming = read_msg(&mut read, &mut buffered) => {
                    match incoming? {
                        Some(Incoming::Frame(msg)) => self.handle(msg).await?,
                        Some(Incoming::UnknownRequest(id)) => {
                            let error = ProtoError::new(ErrorCode::BadRequest, "unknown request");
                            self.respond(id, Err(error)).await?;
                        }
                        Some(Incoming::Unreadable) | None => return Ok(()),
                    }
                }
            }
        }
    }

    /// Handles one client frame.
    async fn handle(&mut self, msg: ClientMsg) -> Result<(), ConnError> {
        match msg {
            ClientMsg::Hello(_) => {
                debug!("a second Hello was ignored");
                Ok(())
            }
            ClientMsg::Ping { nonce } => self.send(ServerMsg::Pong { nonce }).await,
            ClientMsg::Request { id, body } => self.request(id, body).await,
            ClientMsg::Subscribe { sub, topic, resume } => self.subscribe(sub, topic, resume).await,
            ClientMsg::Unsubscribe { sub } => {
                self.subs.end(sub).await;
                Ok(())
            }
        }
    }

    /// Applies the access rules, the idempotence log and the router to one request.
    async fn request(&mut self, id: RequestId, request: Request) -> Result<(), ConnError> {
        let access = request.access();
        if !access.allows(self.session.role, &self.session.grants) {
            let mut error =
                ProtoError::new(ErrorCode::Forbidden, "the role may not send this request");
            if !access.roles.contains(&self.session.role) {
                error = error.with_detail(ErrorDetail::MissingRole {
                    allowed: access.roles.to_vec(),
                });
            } else if let Some(grant) = access
                .phone_grants
                .iter()
                .find(|grant| !self.session.grants.contains(grant))
            {
                error = error.with_detail(ErrorDetail::MissingGrant { grant: *grant });
            }
            return self.respond(id, Err(error)).await;
        }
        match self.context.commands.begin(&request) {
            Ok(Some(reply)) => {
                debug!(
                    request = request.kind(),
                    "a repeated command got its recorded reply"
                );
                return self.respond(id, Ok(reply)).await;
            }
            Ok(None) => {}
            Err(error) => return self.respond(id, Err(error)).await,
        }
        let (result, restart) = if let Request::Shutdown(shutdown) = &request {
            (Ok(Reply::Done), Some(shutdown.restart))
        } else {
            (self.context.router.route(&request), None)
        };
        debug!(request = request.kind(), "request");
        self.context.commands.finish(&request, &result);
        self.respond(id, result).await?;
        if let Some(restart) = restart {
            self.shutting_down = true;
            self.restart = restart;
            if restart {
                self.context.shutdown.trigger_restart();
            } else {
                self.context.shutdown.trigger();
            }
        }
        Ok(())
    }

    /// Answers a request.
    async fn respond(
        &mut self,
        id: RequestId,
        result: Result<Reply, ProtoError>,
    ) -> Result<(), ConnError> {
        self.send(ServerMsg::Response { id, result }).await
    }

    /// Starts one subscription, replacing an ended one with the same id, or ends it with the
    /// reason it cannot run.
    async fn subscribe(
        &mut self,
        sub: SubId,
        topic: Topic,
        resume: Option<Resume>,
    ) -> Result<(), ConnError> {
        self.subs.prune_finished();
        if self.subs.tasks.contains_key(&sub) {
            // The client asked again for an id that is still live: replace it, so a client
            // that resubscribes after lagging always gets a fresh snapshot.
            self.subs.end(sub).await;
        }
        if self.subs.tasks.len() >= self.context.limits.max_subscriptions {
            debug!(sub = sub.get(), "subscription limit reached");
            return self
                .send(ServerMsg::SubscriptionEnded {
                    sub,
                    reason: EndReason::Forbidden,
                })
                .await;
        }
        if !topic_allowed(self.session.role) {
            return self
                .send(ServerMsg::SubscriptionEnded {
                    sub,
                    reason: EndReason::Forbidden,
                })
                .await;
        }
        match hub::spawn(
            Arc::clone(&self.context.source),
            self.queue.clone(),
            sub,
            topic,
            resume,
        )
        .await
        {
            Ok(task) => {
                self.subs.tasks.insert(sub, task);
                Ok(())
            }
            Err(reason) => {
                self.send(ServerMsg::SubscriptionEnded { sub, reason })
                    .await
            }
        }
    }

    /// Queues a frame. The writer drains the queue, so this waits, never deadlocks.
    async fn send(&mut self, msg: ServerMsg) -> Result<(), ConnError> {
        self.queue.send(msg, None).await?;
        Ok(())
    }

    /// Ends the connection cleanly: when the daemon is stopping it tells the client, stops
    /// the subscriptions, and gives the writer a moment to flush before cutting it.
    async fn finish(mut self, writer: &mut JoinHandle<io::Result<()>>) {
        if self.shutting_down {
            let notice = self.queue.send(
                ServerMsg::Notice(Notice::ShuttingDown {
                    restart: self.restart,
                }),
                None,
            );
            let _ = tokio::time::timeout(WRITE_TIMEOUT, notice).await;
        }
        self.subs.end_all().await;
        drop(self.queue);
        if tokio::time::timeout(WRITE_TIMEOUT, &mut *writer)
            .await
            .is_err()
        {
            writer.abort();
            let _ = writer.await;
        }
    }
}

/// Whether a role may subscribe to topics at all. Grants per topic come with the phone link.
fn topic_allowed(role: ClientRole) -> bool {
    matches!(
        role,
        ClientRole::Desktop | ClientRole::Ctl | ClientRole::Phone | ClientRole::Peer
    )
}

/// The identity of a command attempt: its id and a fingerprint of what it asked for, so the
/// same id used for a different request is a conflict, not a stale reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct CommandKey {
    command: simmr_proto::CommandId,
    fingerprint: u64,
}

/// What the log knows about a command.
enum CommandEntry {
    /// A request is handling it right now.
    InFlight,
    /// It finished with this reply.
    Applied(Reply),
}

/// Remembers commands, so a client that retries after a dropped link gets the same reply
/// instead of the command running twice.
struct CommandLog {
    ttl: Duration,
    state: Mutex<CommandState>,
}

struct CommandState {
    entries: HashMap<CommandKey, (Instant, CommandEntry)>,
    last_prune: Instant,
}

impl CommandLog {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            state: Mutex::new(CommandState {
                entries: HashMap::new(),
                last_prune: Instant::now(),
            }),
        }
    }

    /// Marks a command as running, or returns a recorded reply, or a conflict.
    fn begin(&self, request: &Request) -> Result<Option<Reply>, ProtoError> {
        let Some(key) = CommandKey::of(request)? else {
            return Ok(None);
        };
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.prune(self.ttl);
        let now = Instant::now();
        if state
            .entries
            .get(&key)
            .is_some_and(|(at, _)| now.duration_since(*at) >= self.ttl)
        {
            state.entries.remove(&key);
        }
        match state.entries.get(&key) {
            Some((_, CommandEntry::Applied(reply))) => Ok(Some(reply.clone())),
            Some((_, CommandEntry::InFlight)) => Err(ProtoError::new(
                ErrorCode::Conflict,
                "the command is still running",
            )
            .with_retry(Retry::After { ms: 100 })),
            None => {
                if state
                    .entries
                    .keys()
                    .any(|entry| entry.command == key.command)
                {
                    return Err(ProtoError::new(
                        ErrorCode::Conflict,
                        "the command id was used for a different request",
                    ));
                }
                state.entries.insert(key, (now, CommandEntry::InFlight));
                Ok(None)
            }
        }
    }

    /// Records the reply of a finished command, or forgets it after an error so a retry may
    /// run again.
    fn finish(&self, request: &Request, result: &Result<Reply, ProtoError>) {
        let Ok(Some(key)) = CommandKey::of(request) else {
            return;
        };
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        match result {
            Ok(reply) => {
                state
                    .entries
                    .insert(key, (Instant::now(), CommandEntry::Applied(reply.clone())));
            }
            Err(_) => {
                state.entries.remove(&key);
            }
        }
    }
}

impl CommandKey {
    /// The key of a request that changes something, `None` for a read.
    fn of(request: &Request) -> Result<Option<Self>, ProtoError> {
        let Some(command) = request.command() else {
            return Ok(None);
        };
        Ok(Some(Self {
            command,
            fingerprint: fingerprint(request)?,
        }))
    }
}

/// A stable-in-one-process hash of a request, including a password but keeping no copy of
/// it: the encoded frame is hashed and then zeroed.
fn fingerprint(request: &Request) -> Result<u64, ProtoError> {
    use std::hash::{Hash, Hasher};
    let mut frame = Vec::new();
    encode_frame(request, &mut frame)
        .map_err(|_| ProtoError::new(ErrorCode::BadRequest, "the request cannot be encoded"))?;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    request.kind().hash(&mut hasher);
    frame.hash(&mut hasher);
    frame.fill(0);
    Ok(hasher.finish())
}

/// The error of a poisoned command log: refuse the request rather than run it twice.
fn poisoned() -> ProtoError {
    ProtoError::new(ErrorCode::Internal, "the command log is unavailable")
}

impl CommandState {
    /// Drops commands older than `ttl`, at most every [`COMMAND_PRUNE_EVERY`].
    fn prune(&mut self, ttl: Duration) {
        let now = Instant::now();
        if now.duration_since(self.last_prune) < COMMAND_PRUNE_EVERY {
            return;
        }
        self.entries
            .retain(|_, (at, _)| now.duration_since(*at) < ttl);
        self.last_prune = now;
    }
}

/// Milliseconds since the Unix epoch.
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| i64::try_from(since.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// What one read produced.
enum Incoming {
    /// A whole, decodable client frame.
    Frame(ClientMsg),
    /// A request whose body this build cannot read; it is answered by its id.
    UnknownRequest(RequestId),
    /// A frame that is not a request and cannot be read; the connection ends.
    Unreadable,
}

/// A request envelope that reads the id even when the body holds a variant or a shape this
/// build does not know.
#[derive(Deserialize)]
enum LenientClientMsg {
    Request {
        id: RequestId,
        #[serde(rename = "body", default)]
        _body: serde::de::IgnoredAny,
    },
    #[serde(other)]
    Other,
}

/// Reads one client frame from `stream`, buffering until a whole frame is there.
///
/// A frame that decodes as a request but whose body this build cannot read becomes
/// [`Incoming::UnknownRequest`], so the client gets a typed error instead of a dropped
/// connection. Framing errors end the connection.
async fn read_msg<R: AsyncRead + Unpin>(
    stream: &mut R,
    buf: &mut Vec<u8>,
) -> Result<Option<Incoming>, ConnError> {
    loop {
        match decode_frame::<ClientMsg>(buf) {
            Ok(Some(decoded)) => {
                // A frame from a role that can send a secret may hold one; do not leave a
                // copy in the buffer after it is decoded.
                buf[..decoded.consumed].fill(0);
                buf.drain(..decoded.consumed);
                return Ok(Some(Incoming::Frame(decoded.msg)));
            }
            Ok(None) => {}
            Err(CodecError::Decode(_)) => {
                let payload = frame_payload(buf).ok_or(ConnError::ShortFrame)?.to_vec();
                let lenient = rmp_serde::from_slice::<LenientClientMsg>(&payload);
                // The whole frame is here, so it can be dropped and the stream continues.
                let consumed = FRAME_HEADER_LEN + payload.len();
                buf[..consumed].fill(0);
                buf.drain(..consumed);
                return Ok(Some(match lenient {
                    Ok(LenientClientMsg::Request { id, .. }) => Incoming::UnknownRequest(id),
                    _ => Incoming::Unreadable,
                }));
            }
            Err(err) => return Err(err.into()),
        }
        let mut chunk = [0u8; READ_CHUNK];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&chunk[..read]);
    }
}

/// The payload of the frame at the front of `buf`, when it is complete.
fn frame_payload(buf: &[u8]) -> Option<&[u8]> {
    let header = buf.get(..FRAME_HEADER_LEN)?;
    let len = usize::try_from(u32::from_be_bytes([
        header[0], header[1], header[2], header[3],
    ]))
    .ok()?;
    buf.get(FRAME_HEADER_LEN..FRAME_HEADER_LEN + len)
}

/// Writes one `ServerMsg` as a frame.
async fn write_msg<W: AsyncWrite + Unpin>(
    stream: &mut W,
    msg: &ServerMsg,
) -> Result<(), ConnError> {
    let mut frame = Vec::new();
    encode_frame(msg, &mut frame)?;
    stream.write_all(&frame).await?;
    Ok(())
}

/// Why a connection ended.
#[derive(Debug, thiserror::Error)]
enum ConnError {
    /// The stream failed.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// A frame could not be encoded or decoded.
    #[error(transparent)]
    Codec(#[from] CodecError),
    /// The preamble was missing or named another major.
    #[error(transparent)]
    Preamble(#[from] PreambleError),
    /// The preamble was too short, which cannot happen after `read_exact`.
    #[error("incomplete preamble")]
    ShortPreamble,
    /// A frame's header announced a payload that is not all there, which cannot happen after
    /// a decode error.
    #[error("incomplete frame")]
    ShortFrame,
    /// The client did not finish the handshake in time.
    #[error("the handshake timed out")]
    HandshakeTimeout,
    /// The other side closed the connection.
    #[error("the connection is closed")]
    Closed,
    /// The outbound queue refused a frame.
    #[error(transparent)]
    Outbound(#[from] SendError),
}

impl ConnError {
    /// The kind of failure, for logs: never the message, which a decoder error could fill
    /// with frame content.
    fn kind(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::Codec(_) => "codec",
            Self::Preamble(_) | Self::ShortPreamble => "preamble",
            Self::ShortFrame => "short frame",
            Self::HandshakeTimeout => "handshake timeout",
            Self::Closed => "closed",
            Self::Outbound(_) => "outbound",
        }
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::{ChatId, CommandId, Target};

    use super::*;

    fn compact(command: CommandId, chat: ChatId) -> Request {
        Request::Compact(simmr_proto::Compact {
            command,
            target: Target::Chat(chat),
        })
    }

    #[test]
    fn a_repeated_command_gets_its_reply_and_a_reused_id_conflicts() {
        let log = CommandLog::new(COMMAND_TTL);
        let command = CommandId::generate();
        let request = compact(command, ChatId::generate());
        assert_eq!(log.begin(&request).unwrap(), None);
        // The same command while it runs is a conflict, not a second run.
        assert_eq!(log.begin(&request).unwrap_err().code, ErrorCode::Conflict);
        log.finish(&request, &Ok(Reply::Done));
        assert_eq!(log.begin(&request).unwrap(), Some(Reply::Done));
        // The same id for a different body is a conflict, not the old reply.
        let other = compact(command, ChatId::generate());
        assert_eq!(log.begin(&other).unwrap_err().code, ErrorCode::Conflict);
    }

    #[test]
    fn a_failed_command_may_run_again() {
        let log = CommandLog::new(COMMAND_TTL);
        let request = compact(CommandId::generate(), ChatId::generate());
        assert_eq!(log.begin(&request).unwrap(), None);
        log.finish(&request, &Err(ProtoError::new(ErrorCode::Busy, "busy")));
        assert_eq!(log.begin(&request).unwrap(), None);
    }
}
