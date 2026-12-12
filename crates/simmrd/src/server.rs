//! The unix socket server: preamble and handshake, role checks, requests and the hub that
//! turns source changes into per-subscription snapshots and deltas.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use simmr_proto::{
    BuildId, ClientMsg, ClientRole, CodecError, DaemonId, DaemonState, DeviceId, EndReason,
    ErrorCode, ErrorDetail, FRAME_HEADER_LEN, Grant, LinkKind, Noise, Notice, PreambleError,
    PreambleScan, ProtoError, ProtoVersion, Rejected, Reply, Request, RequestId, Resume, Retry,
    ServerMsg, SubId, Timestamp, Topic, VersionRange, Welcome, check_major, decode_frame,
    encode_frame, negotiate, preamble, scan_preamble,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{
    UnixListener, UnixStream,
    unix::{OwnedReadHalf, OwnedWriteHalf},
};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, warn};

use crate::hub;
use crate::outbound::{Outbound, OutboundQueue, ReleaseHandle, SendError};
use crate::reaper::ChildReaper;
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

/// How often a failing accept is logged, so a descriptor shortage does not flood the log.
const ACCEPT_WARN_EVERY: Duration = Duration::from_secs(5);

/// How long a refused connection may take to read the preamble and the rejection.
const REFUSAL_TIMEOUT: Duration = Duration::from_secs(1);

/// How many refusals may hold a descriptor at once. Beyond it, the connection is closed.
const MAX_REFUSALS: usize = 8;

/// How many read bytes are buffered between frames.
const READ_CHUNK: usize = 8 * 1024;

/// The largest `Hello` frame, before the role is decided. A handshake needs a few hundred
/// bytes; the cap keeps an unauthenticated peer from making the daemon buffer megabytes.
const MAX_HELLO_FRAME: usize = 64 * 1024;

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

/// The future a [`RequestRouter`] returns: the reply, or the error the client gets.
pub type RouteFuture<'a> = Pin<Box<dyn Future<Output = Result<Reply, ProtoError>> + Send + 'a>>;

/// Who sent a request, as far as a router needs to know.
///
/// Built with [`Caller::new`]; fields may be added as connections learn more about their
/// peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Caller {
    /// The connection's role, already checked against the request's access rules.
    pub role: ClientRole,
    /// The paired device the connection belongs to. `None` until pairing exists, and for
    /// local clients, which need none.
    pub device: Option<DeviceId>,
}

impl Caller {
    /// A caller with `role` and no device.
    #[must_use]
    pub const fn new(role: ClientRole) -> Self {
        Self { role, device: None }
    }

    /// The same caller, from `device`.
    #[must_use]
    pub const fn with_device(mut self, device: DeviceId) -> Self {
        self.device = Some(device);
        self
    }
}

/// Decides what a request does. [`HeadlessRouter`] is what a daemon without an engine
/// answers; the engine's router hands chat requests to `simmr_engine::EngineHandle`.
///
/// Routing is asynchronous because a command may wait for the engine, which may wait for an
/// agent's handshake. The request is passed by value: an answer can carry a secret, and the
/// router's consumer takes it apart without a copy lingering in the server.
pub trait RequestRouter: Send + Sync {
    /// Returns the reply to `request`. Never called for [`Request::Shutdown`], which the
    /// server handles itself.
    ///
    /// The call orders the request, not the poll: whatever must happen in request order
    /// (queueing a command for the engine) happens before `route` returns, so two requests
    /// routed one after the other keep that order however their futures are polled, and
    /// the server may run the futures in tasks of their own.
    ///
    /// # Errors
    ///
    /// A [`ProtoError`] the client gets in its `Response`.
    fn route(&self, request: Request, caller: Caller) -> RouteFuture<'_>;
}

/// The router of a daemon without an engine: it knows only the requests that need none.
#[derive(Clone, Copy, Debug)]
pub struct HeadlessRouter;

impl RequestRouter for HeadlessRouter {
    fn route(&self, request: Request, _caller: Caller) -> RouteFuture<'_> {
        let result = match request {
            Request::ClientPresence(_) => Ok(Reply::Done),
            _ => Err(ProtoError::new(
                ErrorCode::Unsupported,
                format!("{} is not served yet", request.kind()),
            )),
        };
        Box::pin(std::future::ready(result))
    }
}

/// The listening server. Build it, then [`Server::run`] it with the shutdown signal.
pub struct Server {
    listener: UnixListener,
    source: Arc<dyn TopicSource>,
    router: Arc<dyn RequestRouter>,
    identity: Identity,
    limits: Limits,
    reaper: Arc<ChildReaper>,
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
            reaper: Arc::new(ChildReaper::new()),
        }
    }

    /// Uses `reaper` for the children this daemon starts, so the engine and the server
    /// share one tracked set.
    #[must_use]
    pub fn with_reaper(mut self, reaper: Arc<ChildReaper>) -> Self {
        self.reaper = reaper;
        self
    }

    /// The reaper the engine registers its children with.
    #[must_use]
    pub fn reaper(&self) -> Arc<ChildReaper> {
        Arc::clone(&self.reaper)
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
            ..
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
        // Refusals are bounded: each holds a descriptor for up to its timeout, so a
        // connection flood must not spawn one task per attempt.
        let refusals = Arc::new(tokio::sync::Semaphore::new(MAX_REFUSALS));
        let mut stop = shutdown.subscribe();
        let mut last_accept_warning: Option<Instant> = None;
        loop {
            tokio::select! {
                biased;
                _ = shutdown::wait(&mut stop) => break,
                joined = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(Err(err)) = joined
                        && err.is_panic()
                    {
                        let incident = uuid::Uuid::now_v7();
                        warn!(incident = %incident, "a connection task panicked");
                    }
                }
                accepted = listener.accept() => {
                    let (stream, _) = match accepted {
                        Ok(pair) => pair,
                        Err(err) => {
                            // A descriptor shortage fails every accept in a row; one line
                            // every few seconds says as much as one per attempt.
                            let now = Instant::now();
                            if last_accept_warning
                                .is_none_or(|at| now.duration_since(at) >= ACCEPT_WARN_EVERY)
                            {
                                warn!(error = %err, "accepting a connection failed; retrying");
                                last_accept_warning = Some(now);
                            }
                            tokio::time::sleep(ACCEPT_BACKOFF).await;
                            continue;
                        }
                    };
                    while tasks.try_join_next().is_some() {}
                    if tasks.len() >= limits.max_connections {
                        debug!(limit = limits.max_connections, "connection limit reached; refusing a client");
                        refuse_or_close(&refusals, stream);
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
                joined = tasks.join_next() => {
                    match joined {
                        None => break,
                        Some(Err(err)) if err.is_panic() => {
                            let incident = uuid::Uuid::now_v7();
                            warn!(incident = %incident, "a connection task panicked");
                        }
                        Some(_) => {}
                    }
                }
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

/// Tells a client over the connection cap that the daemon is busy, then closes.
///
/// Best effort and bounded: an unresponsive peer holds the task for at most
/// [`REFUSAL_TIMEOUT`], and a client that never sends a preamble gets nothing.
async fn refuse_connection(mut stream: UnixStream) {
    let answer = async {
        let mut pre = [0u8; simmr_proto::PREAMBLE_LEN];
        stream.read_exact(&mut pre).await?;
        let PreambleScan::Found { major, .. } = scan_preamble(&pre, Noise::Forbidden)? else {
            return Ok(());
        };
        stream.write_all(&preamble(major)).await?;
        write_msg(
            &mut stream,
            &ServerMsg::Rejected(Rejected {
                code: ErrorCode::Busy,
                message: "the daemon is at its connection limit".to_owned(),
                detail: None,
            }),
        )
        .await
    };
    let _ = tokio::time::timeout(REFUSAL_TIMEOUT, answer).await;
}

/// Starts one bounded refusal, or closes the connection at once when too many are running.
///
/// Each refusal holds one descriptor until its peer answers or [`REFUSAL_TIMEOUT`] passes, so
/// under a flood the excess connections are closed immediately rather than exhausting the
/// descriptor table.
fn refuse_or_close(refusals: &Arc<Semaphore>, stream: UnixStream) {
    let Ok(permit) = Arc::clone(refusals).try_acquire_owned() else {
        return;
    };
    tokio::spawn(async move {
        let _permit = permit;
        refuse_connection(stream).await;
    });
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
    let Some(first) = read_msg(stream, &mut buffered, MAX_HELLO_FRAME).await? else {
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
                incoming = read_msg(&mut read, &mut buffered, simmr_proto::MAX_FRAME_LEN) => {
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
        let guard = match self.context.commands.begin(&request) {
            Ok(CommandStart::Recorded(reply)) => {
                debug!(
                    request = request.kind(),
                    "a repeated command got its recorded reply"
                );
                return self.respond(id, Ok(reply)).await;
            }
            Ok(CommandStart::Untracked) => None,
            Ok(CommandStart::Running(guard)) => Some(guard),
            Err(error) => return self.respond(id, Err(error)).await,
        };
        let kind = request.kind();
        let (result, restart) = if let Request::Shutdown(shutdown) = &request {
            (Ok(Reply::Done), Some(shutdown.restart))
        } else {
            let caller = Caller::new(self.session.role);
            (self.context.router.route(request, caller).await, None)
        };
        debug!(request = kind, "request");
        if let Some(guard) = guard {
            guard.finish(&result);
        }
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

/// How many commands the log keeps before evicting the oldest finished ones.
///
/// The 24-hour retry window is honoured while a reply stays inside this window. A client
/// that sends more than this many commands in a day can push an older reply out, so a retry
/// then runs the command again; the window is a bound on memory, not a promise to keep
/// every reply.
const COMMAND_LOG_CAP: usize = 16_384;

/// What the log knows about one command id.
#[derive(Clone, Debug)]
struct CommandEntry {
    /// The hash of the request, so a reused id with another body is a conflict.
    fingerprint: u64,
    /// When it started or finished, for expiry and for evicting the oldest.
    at: Instant,
    /// Whether it is running now or already has its reply.
    state: CommandState,
}

/// The state of one command id.
#[derive(Clone, Debug)]
enum CommandState {
    /// A request is handling it right now.
    InFlight,
    /// It finished with this reply.
    Applied(Reply),
}

/// What [`CommandLog::begin`] says about a request.
#[derive(Debug)]
enum CommandStart<'a> {
    /// A read or a Ping: nothing to remember.
    Untracked,
    /// The command ran before; this is its recorded reply.
    Recorded(Reply),
    /// The command runs now. Finishing or dropping the guard settles it.
    Running(CommandGuard<'a>),
}

/// Remembers commands, so a client that retries after a dropped link gets the same reply
/// instead of the command running twice.
#[derive(Debug)]
struct CommandLog {
    ttl: Duration,
    state: Mutex<CommandLogState>,
}

#[derive(Debug)]
struct CommandLogState {
    entries: HashMap<simmr_proto::CommandId, CommandEntry>,
    /// Finished commands in completion order, for O(1) eviction. Entries of commands that
    /// were since pruned or reused are stale and skipped when popped.
    finished: VecDeque<(Instant, simmr_proto::CommandId)>,
    last_prune: Instant,
}

impl CommandLog {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            state: Mutex::new(CommandLogState {
                entries: HashMap::new(),
                finished: VecDeque::new(),
                last_prune: Instant::now(),
            }),
        }
    }

    /// Marks a command as running, or returns a recorded reply, or a conflict.
    fn begin(&self, request: &Request) -> Result<CommandStart<'_>, ProtoError> {
        let Some(command) = request.command() else {
            return Ok(CommandStart::Untracked);
        };
        let fingerprint = fingerprint(request)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.prune(self.ttl);
        let now = Instant::now();
        if state
            .entries
            .get(&command)
            .is_some_and(|entry| now.duration_since(entry.at) >= self.ttl)
        {
            state.entries.remove(&command);
        }
        match state.entries.get(&command) {
            Some(entry) if entry.fingerprint != fingerprint => Err(ProtoError::new(
                ErrorCode::Conflict,
                "the command id was used for a different request",
            )),
            Some(entry) => match &entry.state {
                CommandState::Applied(reply) => Ok(CommandStart::Recorded(reply.clone())),
                CommandState::InFlight => Err(ProtoError::new(
                    ErrorCode::Conflict,
                    "the command is still running",
                )
                .with_retry(Retry::After { ms: 100 })),
            },
            None => {
                state.entries.insert(
                    command,
                    CommandEntry {
                        fingerprint,
                        at: now,
                        state: CommandState::InFlight,
                    },
                );
                state.enforce_cap();
                Ok(CommandStart::Running(CommandGuard {
                    log: self,
                    command,
                    fingerprint,
                    finished: false,
                }))
            }
        }
    }
}

/// A command that is in flight, removed from the log when dropped unless it is finished.
///
/// A request that panics or whose future is cancelled drops its guard, so its id is free
/// for the retry instead of staying `Conflict` for a day.
#[derive(Debug)]
struct CommandGuard<'a> {
    log: &'a CommandLog,
    command: simmr_proto::CommandId,
    fingerprint: u64,
    finished: bool,
}

impl CommandGuard<'_> {
    /// Records the command's reply, or forgets it after an error so a retry may run again.
    fn finish(mut self, result: &Result<Reply, ProtoError>) {
        self.finished = true;
        let Ok(mut state) = self.log.state.lock() else {
            return;
        };
        match result {
            Ok(reply) => {
                let at = Instant::now();
                state.entries.insert(
                    self.command,
                    CommandEntry {
                        fingerprint: self.fingerprint,
                        at,
                        state: CommandState::Applied(reply.clone()),
                    },
                );
                state.finished.push_back((at, self.command));
            }
            Err(_) => {
                state.entries.remove(&self.command);
            }
        }
    }
}

impl Drop for CommandGuard<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Ok(mut state) = self.log.state.lock()
            && state.entries.get(&self.command).is_some_and(|entry| {
                entry.fingerprint == self.fingerprint
                    && matches!(entry.state, CommandState::InFlight)
            })
        {
            state.entries.remove(&self.command);
        }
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
    let incident = uuid::Uuid::now_v7().to_string();
    warn!(incident = %incident, "the command log lock was poisoned; refusing the request");
    ProtoError {
        incident: Some(incident),
        ..ProtoError::new(ErrorCode::Internal, "the command log is unavailable")
    }
}

impl CommandLogState {
    /// Drops commands older than `ttl`, at most every [`COMMAND_PRUNE_EVERY`].
    fn prune(&mut self, ttl: Duration) {
        let now = Instant::now();
        if now.duration_since(self.last_prune) < COMMAND_PRUNE_EVERY {
            return;
        }
        self.entries
            .retain(|_, entry| now.duration_since(entry.at) < ttl);
        self.last_prune = now;
    }

    /// Drops the oldest finished commands until the log is back under its cap. Commands
    /// still running are never evicted; a burst of them may exceed the cap until they end.
    fn enforce_cap(&mut self) {
        while self.entries.len() > COMMAND_LOG_CAP {
            let Some((at, command)) = self.finished.pop_front() else {
                return;
            };
            if self.entries.get(&command).is_some_and(|entry| {
                entry.at == at && matches!(entry.state, CommandState::Applied(_))
            }) {
                self.entries.remove(&command);
            }
        }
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
    limit: usize,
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
                let payload = frame_payload(buf).ok_or(ConnError::ShortFrame)?;
                let consumed = FRAME_HEADER_LEN + payload.len();
                let lenient = rmp_serde::from_slice::<LenientClientMsg>(payload);
                // The whole frame is here, so it can be dropped and the stream continues.
                buf[..consumed].fill(0);
                buf.drain(..consumed);
                return Ok(Some(match lenient {
                    Ok(LenientClientMsg::Request { id, .. }) => Incoming::UnknownRequest(id),
                    _ => Incoming::Unreadable,
                }));
            }
            Err(err) => return Err(err.into()),
        }
        // An announced frame is refused before its payload is read, so a peer cannot make
        // the daemon buffer more than the caller's limit.
        if let Some(header) = buf.get(..FRAME_HEADER_LEN) {
            let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if usize::try_from(len).is_ok_and(|len| len > limit) {
                return Err(ConnError::FrameTooLarge);
            }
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
    /// A frame was larger than the caller allows, before it was buffered.
    #[error("the frame is too large")]
    FrameTooLarge,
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
            Self::FrameTooLarge => "frame too large",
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
        let CommandStart::Running(guard) = log.begin(&request).unwrap() else {
            panic!("the first attempt runs");
        };
        // The same command while it runs is a conflict, not a second run.
        assert_eq!(log.begin(&request).unwrap_err().code, ErrorCode::Conflict);
        guard.finish(&Ok(Reply::Done));
        let CommandStart::Recorded(reply) = log.begin(&request).unwrap() else {
            panic!("the repeat gets the recorded reply");
        };
        assert_eq!(reply, Reply::Done);
        // The same id for a different body is a conflict, not the old reply.
        let other = compact(command, ChatId::generate());
        assert_eq!(log.begin(&other).unwrap_err().code, ErrorCode::Conflict);
    }

    #[test]
    fn a_failed_command_may_run_again() {
        let log = CommandLog::new(COMMAND_TTL);
        let request = compact(CommandId::generate(), ChatId::generate());
        let CommandStart::Running(guard) = log.begin(&request).unwrap() else {
            panic!("the first attempt runs");
        };
        guard.finish(&Err(ProtoError::new(ErrorCode::Busy, "busy")));
        assert!(matches!(
            log.begin(&request).unwrap(),
            CommandStart::Running(_)
        ));
    }

    #[test]
    fn a_dropped_guard_lets_the_retry_run() {
        let log = CommandLog::new(COMMAND_TTL);
        let request = compact(CommandId::generate(), ChatId::generate());
        let CommandStart::Running(guard) = log.begin(&request).unwrap() else {
            panic!("the first attempt runs");
        };
        // A panicking route unwinds through the guard without finishing it.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = guard;
            panic!("the route panicked");
        }));
        assert!(panicked.is_err());
        assert!(matches!(
            log.begin(&request).unwrap(),
            CommandStart::Running(_)
        ));
    }

    #[tokio::test]
    async fn an_aborted_request_releases_its_command() {
        let log = Arc::new(CommandLog::new(COMMAND_TTL));
        let command = CommandId::generate();
        let chat = ChatId::generate();
        let task = {
            let log = Arc::clone(&log);
            tokio::spawn(async move {
                let request = compact(command, chat);
                let CommandStart::Running(_guard) = log.begin(&request).unwrap() else {
                    panic!("the first attempt runs");
                };
                std::future::pending::<()>().await;
            })
        };
        // Let the task take the guard, then cancel it.
        tokio::task::yield_now().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(matches!(
            log.begin(&compact(command, chat)).unwrap(),
            CommandStart::Running(_)
        ));
    }

    #[tokio::test]
    async fn refusals_are_bounded_by_their_semaphore() {
        let refusals = Arc::new(Semaphore::new(1));
        let (first, mut first_peer) = UnixStream::pair().unwrap();
        let (second, mut second_peer) = UnixStream::pair().unwrap();
        refuse_or_close(&refusals, first);
        assert_eq!(refusals.available_permits(), 0);
        refuse_or_close(&refusals, second);
        // The excess connection is closed at once...
        let mut byte = [0u8; 1];
        let closed = tokio::time::timeout(Duration::from_millis(500), second_peer.read(&mut byte))
            .await
            .expect("the excess connection is closed")
            .unwrap();
        assert_eq!(closed, 0);
        // ...while the first still holds its permit and descriptor.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), first_peer.read(&mut byte))
                .await
                .is_err()
        );
    }

    #[test]
    fn the_log_evicts_the_oldest_finished_commands() {
        let log = CommandLog::new(COMMAND_TTL);
        for _ in 0..=COMMAND_LOG_CAP {
            let request = compact(CommandId::generate(), ChatId::generate());
            let CommandStart::Running(guard) = log.begin(&request).unwrap() else {
                panic!("each attempt runs");
            };
            guard.finish(&Ok(Reply::Done));
        }
        let state = log.state.lock().unwrap();
        assert!(state.entries.len() <= COMMAND_LOG_CAP);
    }
}
