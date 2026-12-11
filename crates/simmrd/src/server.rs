//! The unix socket server: preamble and handshake, role checks, requests and the hub that
//! turns source changes into per-subscription snapshots and deltas.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use simmr_proto::{
    BuildId, ClientMsg, ClientRole, CodecError, DaemonId, DaemonState, EndReason, ErrorCode,
    ErrorDetail, Grant, LinkKind, Noise, PreambleError, PreambleScan, ProtoError, ProtoVersion,
    Rejected, Reply, Request, RequestId, Resume, ServerMsg, SubId, Timestamp, Topic, VersionRange,
    Welcome, check_major, decode_frame, encode_frame, negotiate, preamble, scan_preamble,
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
use crate::outbound::{Outbound, OutboundQueue, SendError};
use crate::role;
use crate::shutdown::{self, Shutdown};
use crate::source::TopicSource;

/// How long the daemon waits for open connections to finish after it stops accepting.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a closing connection may take to write what is queued before it is cut.
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// How many read bytes are buffered between frames.
const READ_CHUNK: usize = 8 * 1024;

/// How long an applied command is remembered for a retry.
const COMMAND_TTL: Duration = Duration::from_secs(24 * 60 * 60);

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

/// The limits of one connection.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// How many bytes may wait for one client before its subscriptions lag.
    pub outbound_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            outbound_bytes: 4 * 1024 * 1024,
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
    /// # Errors
    ///
    /// The listener's error when accepting fails.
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
                    let (stream, _) = accepted?;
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
    let Some(peer_pid) = peer.pid().and_then(|pid| u32::try_from(pid).ok()) else {
        debug!("the peer has no process id");
        return;
    };
    match serve(stream, &context, peer_pid).await {
        Ok(()) => debug!("connection closed"),
        Err(err) => debug!(error = %err, "connection ended"),
    }
}

/// Runs the handshake, then the frame loop.
async fn serve(
    mut stream: UnixStream,
    context: &ConnectionContext,
    peer_pid: u32,
) -> Result<(), ConnError> {
    let (session, buffered) = handshake(&mut stream, context, peer_pid).await?;
    debug!(role = ?session.role, proto = %session.proto, "client connected");
    let (read, write) = stream.into_split();
    let (queue, out) = OutboundQueue::new(context.limits.outbound_bytes);
    let mut writer = tokio::spawn(write_loop(write, out, queue.clone()));
    Connection {
        context,
        session,
        queue,
        subs: HashMap::new(),
    }
    .run(read, buffered, &mut writer)
    .await
}

/// Drains one connection's queue into its socket until the queue is closed.
async fn write_loop(
    mut write: OwnedWriteHalf,
    mut out: mpsc::Receiver<Outbound>,
    queue: OutboundQueue,
) -> io::Result<()> {
    while let Some(queued) = out.recv().await {
        write.write_all(&queued.frame).await?;
        queue.release(queued.frame.len());
    }
    write.shutdown().await
}

/// Reads the preamble and the `Hello`, answers `Welcome` or `Rejected`, and returns the
/// session plus any frames that arrived together with the `Hello`.
async fn handshake(
    stream: &mut UnixStream,
    context: &ConnectionContext,
    peer_pid: u32,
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
    let ClientMsg::Hello(hello) = first else {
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
    if let Some(reason) = role::role_rejection(hello.role, &hello.auth, peer_pid, context.pid) {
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

/// One client connection after the handshake.
struct Connection<'a> {
    context: &'a ConnectionContext,
    session: Session,
    queue: OutboundQueue,
    subs: HashMap<SubId, JoinHandle<()>>,
}

impl Connection<'_> {
    /// The frame loop: reads client frames until the client or the daemon closes, then
    /// stops the writer.
    async fn run(
        mut self,
        mut read: OwnedReadHalf,
        mut buffered: Vec<u8>,
        writer: &mut JoinHandle<io::Result<()>>,
    ) -> Result<(), ConnError> {
        let mut stop = self.context.shutdown.subscribe();
        loop {
            tokio::select! {
                biased;
                _ = shutdown::wait(&mut stop) => break,
                msg = read_msg(&mut read, &mut buffered) => {
                    match msg? {
                        Some(msg) => self.handle(msg).await?,
                        None => break,
                    }
                }
            }
        }
        self.stop(writer).await;
        Ok(())
    }

    /// Handles one client frame.
    async fn handle(&mut self, msg: ClientMsg) -> Result<(), ConnError> {
        match msg {
            ClientMsg::Hello(_) => {
                debug!("a second Hello was ignored");
                Ok(())
            }
            ClientMsg::Ping { nonce } => self.send(ServerMsg::Pong { nonce }, None).await,
            ClientMsg::Request { id, body } => self.request(id, body).await,
            ClientMsg::Subscribe { sub, topic, resume } => self.subscribe(sub, topic, resume).await,
            ClientMsg::Unsubscribe { sub } => {
                if let Some(task) = self.subs.remove(&sub) {
                    task.abort();
                    let _ = task.await;
                }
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
        if let Some(command) = request.command()
            && let Some(reply) = self.context.commands.reply(command)
        {
            debug!(
                request = request.kind(),
                "a repeated command got its recorded reply"
            );
            return self.respond(id, Ok(reply)).await;
        }
        let shuts_down = matches!(request, Request::Shutdown(_));
        debug!(request = request.kind(), "request");
        let result = if shuts_down {
            Ok(Reply::Done)
        } else {
            self.context.router.route(&request)
        };
        if let Ok(reply) = &result
            && let Some(command) = request.command()
        {
            self.context.commands.record(command, reply);
        }
        self.respond(id, result).await?;
        if shuts_down {
            self.context.shutdown.trigger();
        }
        Ok(())
    }

    /// Answers a request.
    async fn respond(
        &mut self,
        id: RequestId,
        result: Result<Reply, ProtoError>,
    ) -> Result<(), ConnError> {
        self.send(ServerMsg::Response { id, result }, None).await
    }

    /// Starts one subscription, or ends it with the reason it cannot run.
    async fn subscribe(
        &mut self,
        sub: SubId,
        topic: Topic,
        resume: Option<Resume>,
    ) -> Result<(), ConnError> {
        if self.subs.contains_key(&sub) {
            debug!(sub = sub.get(), "a subscription id was reused");
            return self
                .send(
                    ServerMsg::SubscriptionEnded {
                        sub,
                        reason: EndReason::Closed,
                    },
                    Some(sub),
                )
                .await;
        }
        if !topic_allowed(self.session.role) {
            return self
                .send(
                    ServerMsg::SubscriptionEnded {
                        sub,
                        reason: EndReason::Forbidden,
                    },
                    Some(sub),
                )
                .await;
        }
        match hub::spawn(
            Arc::clone(&self.context.source),
            self.queue.clone(),
            sub,
            topic,
            resume,
        ) {
            Ok(task) => {
                self.subs.insert(sub, task);
                Ok(())
            }
            Err(reason) => {
                self.send(ServerMsg::SubscriptionEnded { sub, reason }, Some(sub))
                    .await
            }
        }
    }

    /// Queues a frame. The writer drains the queue, so this waits, never deadlocks.
    async fn send(&mut self, msg: ServerMsg, sub: Option<SubId>) -> Result<(), ConnError> {
        self.queue.send(msg, sub).await?;
        Ok(())
    }

    /// Ends the connection cleanly: tells the client, stops the subscriptions, and gives
    /// the writer a moment to flush before it is cut.
    async fn stop(self, writer: &mut JoinHandle<io::Result<()>>) {
        let Self {
            queue, mut subs, ..
        } = self;
        let notice = queue.send(
            ServerMsg::Notice(simmr_proto::Notice::ShuttingDown { restart: false }),
            None,
        );
        let _ = tokio::time::timeout(WRITE_TIMEOUT, notice).await;
        let tasks: Vec<_> = subs.drain().map(|(_, task)| task).collect();
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
        drop(queue);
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

/// Remembers applied commands, so a client that retries after a dropped link gets the same
/// reply instead of the command running twice.
struct CommandLog {
    ttl: Duration,
    entries: Mutex<HashMap<simmr_proto::CommandId, (Instant, Reply)>>,
}

impl CommandLog {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }

    fn reply(&self, command: simmr_proto::CommandId) -> Option<Reply> {
        let mut entries = self.entries.lock().ok()?;
        let now = Instant::now();
        entries.retain(|_, (at, _)| now.duration_since(*at) < self.ttl);
        entries.get(&command).map(|(_, reply)| reply.clone())
    }

    fn record(&self, command: simmr_proto::CommandId, reply: &Reply) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.insert(command, (Instant::now(), reply.clone()));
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

/// Reads one `ClientMsg` from `stream`, buffering until a whole frame is there.
async fn read_msg<R: AsyncRead + Unpin>(
    stream: &mut R,
    buf: &mut Vec<u8>,
) -> Result<Option<ClientMsg>, ConnError> {
    loop {
        if let Some(decoded) = decode_frame::<ClientMsg>(buf)? {
            // A frame from a role that can send a secret may hold one; do not leave a copy
            // in the buffer after it is decoded.
            buf[..decoded.consumed].fill(0);
            buf.drain(..decoded.consumed);
            return Ok(Some(decoded.msg));
        }
        let mut chunk = [0u8; READ_CHUNK];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&chunk[..read]);
    }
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
    /// The other side closed the connection.
    #[error("the connection is closed")]
    Closed,
    /// The outbound queue refused a frame.
    #[error(transparent)]
    Outbound(#[from] SendError),
}
