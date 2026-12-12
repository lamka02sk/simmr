//! The task behind a [`Client`](crate::Client): it owns the connection, routes
//! frames, and reconnects.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use simmr_proto::{
    ClientMsg, CodecError, EndReason, ErrorCode, JournalPos, Noise, Notice, Rejected, Reply,
    Request, RequestId, Retry, ServerMsg, SubId, Topic, TopicDelta, TopicSnapshot, Welcome,
    decode_frame, encode_frame,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::UnixStream;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::debug;

use crate::config::ClientConfig;
use crate::connect::{ConnectError, handshake};
use crate::error::{ConnectionState, DisconnectReason, Outcome, RequestError};
use crate::subscription::{SeqCheck, SubscriptionEvent};

/// The most requests one connection may have in flight, matching the daemon's
/// limit; beyond it a request is answered with a busy error instead of being
/// queued.
pub(crate) const MAX_PENDING: usize = 32;

/// The most frames that may wait to be written to the socket. Beyond it the
/// connection is treated as gone rather than growing memory.
const WRITER_QUEUE: usize = 64;

/// A byte stream that can carry a connection: the unix socket today, an SSH
/// pipe later.
pub(crate) trait Duplex: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Duplex for T {}

/// One connection's transport.
pub(crate) type Stream = Box<dyn Duplex>;

/// How a connection is made, and whether it can be made again.
pub(crate) enum Endpoint {
    /// A unix socket, reconnected by connecting to the path again.
    Path(PathBuf),
    /// A stream handed in by the caller. Used once: there is nothing to
    /// reconnect to.
    Stream(Option<Stream>),
}

impl Endpoint {
    async fn connect(&mut self) -> io::Result<Stream> {
        match self {
            Self::Path(path) => Ok(Box::new(UnixStream::connect(path).await?)),
            Self::Stream(slot) => slot.take().ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "the stream was already used")
            }),
        }
    }

    /// Whether a lost connection can be made again.
    fn reconnectable(&self) -> bool {
        matches!(self, Self::Path(_))
    }

    /// How much noise before the preamble the transport may carry.
    fn noise(&self) -> Noise {
        match self {
            Self::Path(_) => Noise::Forbidden,
            Self::Stream(_) => Noise::Allowed,
        }
    }
}

/// What one connection attempt produced, and the endpoint to try again with.
type AttemptOutcome = (Result<(Stream, Welcome, Vec<u8>), ConnectError>, Endpoint);

/// Names one subscription for its whole life, across resubscribes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SubscriptionKey(pub(crate) u64);

/// What a [`Client`](crate::Client) or [`Subscription`](crate::Subscription)
/// asks of its manager.
pub(crate) enum Command {
    /// Send a request and answer on `reply`.
    Request {
        id: RequestId,
        request: Request,
        reply: oneshot::Sender<Result<Reply, RequestError>>,
    },
    /// The caller stopped waiting for `id`.
    Cancel { id: RequestId },
    /// Start a subscription that delivers into `events`.
    Subscribe {
        key: SubscriptionKey,
        topic: Topic,
        events: broadcast::Sender<SubscriptionEvent>,
    },
    /// End a subscription.
    Unsubscribe { key: SubscriptionKey },
    /// The consumer fell behind; start the subscription over with backoff.
    Resubscribe { key: SubscriptionKey },
    /// Stop the manager, answering on `ack` when it is done.
    Close { ack: Option<oneshot::Sender<()>> },
}

/// One subscription as the manager sees it.
struct SubState {
    topic: Topic,
    /// The id the daemon knows it by, while it is live.
    sub: Option<SubId>,
    seq: SeqCheck,
    events: broadcast::Sender<SubscriptionEvent>,
    /// Failed resubscribes in a row, for the backoff.
    attempts: u32,
    /// When to subscribe again, after a gap or a lag.
    retry_at: Option<Instant>,
}

/// The connection task. It runs on the caller's runtime; nothing in this
/// crate builds a runtime of its own.
pub(crate) struct Manager {
    endpoint: Endpoint,
    config: ClientConfig,
    commands: mpsc::UnboundedReceiver<Command>,
    state: watch::Sender<ConnectionState>,
    welcome: watch::Sender<Option<Arc<Welcome>>>,
    reader: Option<ReadHalf<Stream>>,
    writer: Option<mpsc::Sender<Vec<u8>>>,
    writer_task: Option<JoinHandle<()>>,
    /// The connection attempt running in its own task, so commands are still
    /// served while it waits.
    attempt_result: Option<oneshot::Receiver<AttemptOutcome>>,
    attempt_task: Option<JoinHandle<()>>,
    buffer: Vec<u8>,
    pending: HashMap<RequestId, oneshot::Sender<Result<Reply, RequestError>>>,
    subs: HashMap<SubscriptionKey, SubState>,
    next_sub: u32,
    /// Reconnect attempts since the last good connection.
    attempt: u32,
    /// When to try the daemon again.
    connection_retry: Option<Instant>,
    /// Set when the daemon announced its shutdown and whether it restarts.
    shutting_down: Option<bool>,
    close_ack: Option<oneshot::Sender<()>>,
    /// Set when the manager should stop for good.
    stopped: bool,
}

impl Manager {
    /// Builds a manager that has not connected yet.
    pub(crate) fn new(
        endpoint: Endpoint,
        config: ClientConfig,
        commands: mpsc::UnboundedReceiver<Command>,
        state: watch::Sender<ConnectionState>,
        welcome: watch::Sender<Option<Arc<Welcome>>>,
    ) -> Self {
        Self {
            endpoint,
            config,
            commands,
            state,
            welcome,
            reader: None,
            writer: None,
            writer_task: None,
            attempt_result: None,
            attempt_task: None,
            buffer: Vec::new(),
            pending: HashMap::new(),
            subs: HashMap::new(),
            next_sub: 1,
            attempt: 0,
            connection_retry: None,
            shutting_down: None,
            close_ack: None,
            stopped: false,
        }
    }

    /// Performs the first connection.
    ///
    /// # Errors
    ///
    /// [`ConnectError`] when the daemon cannot be reached or refuses.
    pub(crate) async fn open(&mut self) -> Result<(), ConnectError> {
        let endpoint = std::mem::replace(&mut self.endpoint, Endpoint::Stream(None));
        let (result, endpoint) = connect_once(endpoint, &self.config).await;
        self.endpoint = endpoint;
        let (stream, welcome, leftover) = result?;
        self.connected(stream, welcome, leftover);
        Ok(())
    }

    /// Runs until the client is closed or the connection is gone for good.
    pub(crate) async fn run(mut self) {
        loop {
            let deadline = self.next_deadline();
            let reading = self.reader.is_some();
            let attempting = self.attempt_result.is_some();
            tokio::select! {
                biased;
                command = self.commands.recv() => match command {
                    Some(command) => {
                        if !self.handle(command) {
                            break;
                        }
                    }
                    None => break,
                },
                frame = read_frame(&mut self.reader, &mut self.buffer), if reading => match frame {
                    Ok(Some(frame)) => self.on_frame(frame),
                    Ok(None) => self.lost(DisconnectReason::Closed),
                    Err(err) => self.lost(DisconnectReason::Failed(err.to_string())),
                },
                outcome = attempt_result(&mut self.attempt_result), if attempting => {
                    self.attempt_finished(outcome);
                }
                () = wait_until(deadline) => self.tick(),
            }
            if self.stopped {
                break;
            }
        }
        self.finish().await;
    }

    /// Handles one command; `false` means the manager is closing.
    fn handle(&mut self, command: Command) -> bool {
        match command {
            Command::Request { id, request, reply } => {
                if self.reader.is_none() {
                    let _ = reply.send(Err(RequestError::Disconnected {
                        outcome: Outcome::NotSent,
                    }));
                    return true;
                }
                if self.pending.len() >= MAX_PENDING {
                    let _ = reply.send(Err(RequestError::Proto(
                        simmr_proto::ProtoError::new(
                            ErrorCode::Busy,
                            format!("{MAX_PENDING} requests are already in flight"),
                        )
                        .with_retry(Retry::After { ms: 100 }),
                    )));
                    return true;
                }
                debug!(request = request.kind(), id = id.get(), "sending a request");
                self.pending.insert(id, reply);
                if let Err(err) = self.send(ClientMsg::Request { id, body: request })
                    && let Some(reply) = self.pending.remove(&id)
                {
                    let _ = reply.send(Err(err));
                }
                true
            }
            Command::Cancel { id } => {
                self.pending.remove(&id);
                true
            }
            Command::Subscribe { key, topic, events } => {
                self.subs.insert(
                    key,
                    SubState {
                        topic,
                        sub: None,
                        seq: SeqCheck::default(),
                        events,
                        attempts: 0,
                        retry_at: None,
                    },
                );
                self.subscribe(key);
                true
            }
            Command::Unsubscribe { key } => {
                if let Some(state) = self.subs.remove(&key)
                    && let Some(sub) = state.sub
                {
                    let _ = self.send(ClientMsg::Unsubscribe { sub });
                }
                true
            }
            Command::Resubscribe { key } => {
                self.recover(key);
                true
            }
            Command::Close { ack } => {
                self.close_ack = ack;
                false
            }
        }
    }

    /// Sends one frame, or says why it could not.
    fn send(&mut self, msg: ClientMsg) -> Result<(), RequestError> {
        let Some(writer) = self.writer.as_ref() else {
            return Err(RequestError::Disconnected {
                outcome: Outcome::NotSent,
            });
        };
        let mut frame = Vec::new();
        encode_frame(&msg, &mut frame).map_err(|_| RequestError::Unencodable)?;
        debug!(frame = msg.kind(), "sending");
        writer.try_send(frame).map_err(|err| {
            debug!(error = ?err, "the outbound queue is full or gone");
            RequestError::Disconnected {
                outcome: Outcome::NotSent,
            }
        })
    }

    /// Routes one frame from the daemon. Logs carry kinds, never contents.
    fn on_frame(&mut self, msg: ServerMsg) {
        debug!(frame = msg.kind(), "received");
        match msg {
            ServerMsg::Response { id, result } => match self.pending.remove(&id) {
                Some(reply) => {
                    let _ = reply.send(result.map_err(RequestError::Proto));
                }
                None => debug!(id = id.get(), "answer to a request nobody waits for"),
            },
            ServerMsg::Snapshot {
                sub,
                seq,
                as_of,
                body,
            } => self.on_snapshot(sub, seq, as_of, *body),
            ServerMsg::Delta {
                sub,
                seq,
                as_of,
                body,
            } => self.on_delta(sub, seq, as_of, body),
            ServerMsg::SubscriptionEnded { sub, reason } => self.on_ended(sub, reason),
            ServerMsg::Notice(Notice::ShuttingDown { restart }) => {
                debug!(restart, "the daemon is shutting down");
                self.shutting_down = Some(restart);
            }
            ServerMsg::Pong { .. } => {}
            ServerMsg::Welcome(_) | ServerMsg::Rejected(_) => {
                debug!("ignoring a handshake frame after the handshake");
            }
        }
    }

    fn on_snapshot(&mut self, sub: SubId, seq: u64, as_of: JournalPos, body: TopicSnapshot) {
        let Some(key) = self.key_of(sub) else {
            debug!(sub = sub.get(), "ignoring a frame for a stale subscription");
            return;
        };
        let accepted = self.subs.get_mut(&key).is_some_and(|state| {
            if state.seq.check_snapshot(seq) {
                // A good snapshot means the subscription is healthy again.
                state.attempts = 0;
                state.retry_at = None;
                true
            } else {
                false
            }
        });
        if accepted {
            if let Some(state) = self.subs.get(&key) {
                let _ = state
                    .events
                    .send(SubscriptionEvent::Snapshot { seq, as_of, body });
            }
        } else {
            self.recover(key);
        }
    }

    fn on_delta(&mut self, sub: SubId, seq: u64, as_of: JournalPos, body: TopicDelta) {
        let Some(key) = self.key_of(sub) else {
            debug!(sub = sub.get(), "ignoring a frame for a stale subscription");
            return;
        };
        let accepted = self
            .subs
            .get_mut(&key)
            .is_some_and(|state| state.seq.check_delta(seq));
        if accepted {
            if let Some(state) = self.subs.get(&key) {
                let _ = state
                    .events
                    .send(SubscriptionEvent::Delta { seq, as_of, body });
            }
        } else {
            self.recover(key);
        }
    }

    fn on_ended(&mut self, sub: SubId, reason: EndReason) {
        let Some(key) = self.key_of(sub) else {
            debug!(sub = sub.get(), "ignoring an end for a stale subscription");
            return;
        };
        if reason == EndReason::Lagging {
            self.recover(key);
            return;
        }
        if let Some(state) = self.subs.remove(&key) {
            let _ = state.events.send(SubscriptionEvent::Ended { reason });
        }
    }

    /// The subscription a daemon id names now, if any.
    fn key_of(&self, sub: SubId) -> Option<SubscriptionKey> {
        self.subs
            .iter()
            .find_map(|(key, state)| (state.sub == Some(sub)).then_some(*key))
    }

    /// Starts `key`'s subscription over with a fresh id after losing state,
    /// and ends the old one on the daemon.
    fn recover(&mut self, key: SubscriptionKey) {
        let Some(state) = self.subs.get_mut(&key) else {
            return;
        };
        let old = state.sub.take();
        state.seq.reset();
        state.attempts = state.attempts.saturating_add(1);
        let delay = self
            .config
            .reconnect
            .delay(state.attempts, self.config.reconnect.jitter_seed());
        state.retry_at = Some(Instant::now() + delay);
        let attempts = state.attempts;
        debug!(attempts, "resubscribing after a broken subscription");
        if let Some(old) = old {
            let _ = self.send(ClientMsg::Unsubscribe { sub: old });
        }
    }

    /// Sends `Subscribe` for `key` with a new id, if connected.
    fn subscribe(&mut self, key: SubscriptionKey) {
        if self.reader.is_none() {
            return;
        }
        let sub = SubId::new(self.next_sub);
        self.next_sub = self.next_sub.wrapping_add(1);
        let Some(state) = self.subs.get_mut(&key) else {
            return;
        };
        state.sub = Some(sub);
        state.seq.reset();
        let topic = state.topic.clone();
        if let Err(err) = self.send(ClientMsg::Subscribe {
            sub,
            topic,
            resume: None,
        }) {
            debug!(error = %err, "subscribing failed");
            if let Some(state) = self.subs.get_mut(&key) {
                state.sub = None;
                state.attempts = state.attempts.saturating_add(1);
                let delay = self
                    .config
                    .reconnect
                    .delay(state.attempts, self.config.reconnect.jitter_seed());
                state.retry_at = Some(Instant::now() + delay);
            }
        }
    }

    /// Subscribes every live subscription again, after a reconnect.
    fn resubscribe_all(&mut self) {
        let keys: Vec<_> = self.subs.keys().copied().collect();
        for key in keys {
            if let Some(state) = self.subs.get_mut(&key) {
                state.sub = None;
                state.seq.reset();
                state.retry_at = None;
                state.attempts = 0;
            }
            self.subscribe(key);
        }
    }

    /// Handles a lost connection: fails what waits on it, resets subscriptions
    /// and schedules the next attempt.
    fn lost(&mut self, mut reason: DisconnectReason) {
        debug!(reason = ?reason, "connection lost");
        if let Some(restart) = self.shutting_down.take() {
            reason = DisconnectReason::ShuttingDown { restart };
        }
        self.reader = None;
        self.writer = None;
        self.buffer.clear();
        if let Some(task) = self.writer_task.take() {
            task.abort();
        }
        for (_, reply) in self.pending.drain() {
            let _ = reply.send(Err(RequestError::Disconnected {
                outcome: Outcome::Unknown,
            }));
        }
        for sub in self.subs.values_mut() {
            sub.sub = None;
            sub.seq.reset();
            sub.retry_at = None;
            sub.attempts = 0;
        }
        self.set_state(ConnectionState::Disconnected { reason });
        self.schedule_retry();
    }

    /// Schedules the next connection attempt, or gives up.
    fn schedule_retry(&mut self) {
        if !self.config.reconnect.enabled || !self.endpoint.reconnectable() {
            self.stopped = true;
            return;
        }
        let next = self.attempt.saturating_add(1);
        if let Some(max) = self.config.reconnect.attempts
            && next > max
        {
            debug!(attempts = max, "giving up on reconnecting");
            self.stopped = true;
            return;
        }
        let delay = self
            .config
            .reconnect
            .delay(next, self.config.reconnect.jitter_seed());
        debug!(attempt = next, delay = ?delay, "reconnecting");
        self.connection_retry = Some(Instant::now() + delay);
        self.set_state(ConnectionState::Reconnecting {
            attempt: next,
            delay,
        });
    }

    /// Runs whatever is due: pending resubscribes and the next connection attempt.
    fn tick(&mut self) {
        let now = Instant::now();
        let due: Vec<SubscriptionKey> = self
            .subs
            .iter()
            .filter(|(_, state)| state.retry_at.is_some_and(|at| at <= now))
            .map(|(key, _)| *key)
            .collect();
        for key in due {
            if let Some(state) = self.subs.get_mut(&key) {
                state.retry_at = None;
            }
            self.subscribe(key);
        }
        if self.connection_retry.is_some_and(|at| at <= now) && self.attempt_result.is_none() {
            self.connection_retry = None;
            self.attempt = self.attempt.saturating_add(1);
            self.start_attempt();
        }
    }

    /// Starts a connection attempt in its own task, so the loop keeps serving
    /// commands while it runs.
    fn start_attempt(&mut self) {
        let endpoint = std::mem::replace(&mut self.endpoint, Endpoint::Stream(None));
        let config = self.config.clone();
        let (sender, result) = oneshot::channel();
        self.attempt_result = Some(result);
        self.attempt_task = Some(tokio::spawn(async move {
            let outcome = connect_once(endpoint, &config).await;
            let _ = sender.send(outcome);
        }));
    }

    /// Applies a finished connection attempt.
    fn attempt_finished(&mut self, outcome: Option<AttemptOutcome>) {
        self.attempt_result = None;
        self.attempt_task = None;
        let Some((result, endpoint)) = outcome else {
            self.set_state(ConnectionState::Disconnected {
                reason: DisconnectReason::Failed("the connection attempt ended".to_owned()),
            });
            self.schedule_retry();
            return;
        };
        self.endpoint = endpoint;
        match result {
            Ok((stream, welcome, leftover)) => self.connected(stream, welcome, leftover),
            Err(err) => self.reconnect_failed(err),
        }
    }

    /// Takes over a freshly handshaken connection.
    fn connected(&mut self, stream: Stream, welcome: Welcome, leftover: Vec<u8>) {
        let (read, write) = tokio::io::split(stream);
        let (writer, frames) = mpsc::channel(WRITER_QUEUE);
        self.writer_task = Some(tokio::spawn(write_loop(write, frames)));
        self.reader = Some(read);
        self.writer = Some(writer);
        self.buffer = leftover;
        self.shutting_down = None;
        self.attempt = 0;
        self.welcome.send_replace(Some(Arc::new(welcome)));
        self.set_state(ConnectionState::Connected);
        self.resubscribe_all();
    }

    /// Decides what a failed reconnect means: a refusal is final, anything
    /// else is retried.
    fn reconnect_failed(&mut self, err: ConnectError) {
        debug!(error = %err, "reconnecting failed");
        let rejected = match &err {
            ConnectError::Rejected(rejected) => Some(rejected.clone()),
            ConnectError::VersionMismatch { .. } => Some(Rejected {
                code: ErrorCode::VersionMismatch,
                message: err.to_string(),
                detail: None,
            }),
            _ => None,
        };
        if let Some(rejected) = rejected {
            self.set_state(ConnectionState::Disconnected {
                reason: DisconnectReason::Rejected(rejected),
            });
            self.stopped = true;
            return;
        }
        self.set_state(ConnectionState::Disconnected {
            reason: DisconnectReason::Failed(err.to_string()),
        });
        self.schedule_retry();
    }

    /// The nearest deadline: a subscription retry or the connection retry.
    fn next_deadline(&self) -> Option<Instant> {
        self.subs
            .values()
            .filter_map(|state| state.retry_at)
            .chain(self.connection_retry)
            .min()
    }

    fn set_state(&mut self, state: ConnectionState) {
        self.state.send_replace(state);
    }

    /// Counts the waiting requests, for tests.
    #[cfg(test)]
    fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Ends the manager: stops the tasks, fails what is left and closes the
    /// subscriptions.
    async fn finish(&mut self) {
        self.reader = None;
        self.writer = None;
        if let Some(task) = self.writer_task.take() {
            task.abort();
        }
        if let Some(task) = self.attempt_task.take() {
            task.abort();
        }
        for (_, reply) in self.pending.drain() {
            let _ = reply.send(Err(RequestError::Closed));
        }
        self.subs.clear();
        if !matches!(*self.state.borrow(), ConnectionState::Disconnected { .. }) {
            self.set_state(ConnectionState::Disconnected {
                reason: DisconnectReason::Closed,
            });
        }
        if let Some(ack) = self.close_ack.take() {
            let _ = ack.send(());
        }
    }
}

/// Opens a connection and performs the handshake, all within the handshake
/// timeout, returning the endpoint for a later attempt.
async fn connect_once(mut endpoint: Endpoint, config: &ClientConfig) -> AttemptOutcome {
    let deadline = Instant::now() + config.handshake_timeout;
    let outcome = async {
        let mut stream = tokio::time::timeout_at(deadline, endpoint.connect())
            .await
            .map_err(|_| ConnectError::Timeout)??;
        let noise = endpoint.noise();
        let (welcome, leftover) =
            tokio::time::timeout_at(deadline, handshake(&mut stream, config, noise))
                .await
                .map_err(|_| ConnectError::Timeout)??;
        Ok((stream, welcome, leftover))
    }
    .await;
    (outcome, endpoint)
}

/// Waits on a running connection attempt; forever when there is none.
async fn attempt_result(
    slot: &mut Option<oneshot::Receiver<AttemptOutcome>>,
) -> Option<AttemptOutcome> {
    match slot {
        Some(receiver) => receiver.await.ok(),
        None => std::future::pending().await,
    }
}

/// Why a frame could not be read.
#[derive(Debug, thiserror::Error)]
enum ReadError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Codec(#[from] CodecError),
}

/// Reads one `ServerMsg`, buffering until a whole frame arrives.
///
/// Cancel safe: it only keeps whole reads, and the decoded prefix is dropped
/// before returning.
async fn read_frame(
    reader: &mut Option<ReadHalf<Stream>>,
    buffer: &mut Vec<u8>,
) -> Result<Option<ServerMsg>, ReadError> {
    let Some(reader) = reader.as_mut() else {
        return Ok(None);
    };
    loop {
        match decode_frame::<ServerMsg>(buffer) {
            Ok(Some(decoded)) => {
                // A frame can hold a secret; do not leave a copy behind.
                buffer[..decoded.consumed].fill(0);
                buffer.drain(..decoded.consumed);
                return Ok(Some(decoded.msg));
            }
            Ok(None) => {}
            Err(err) => return Err(ReadError::Codec(err)),
        }
        let mut chunk = [0u8; 8 * 1024];
        let read = reader.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

/// Drains encoded frames into the socket.
async fn write_loop(mut writer: WriteHalf<Stream>, mut frames: mpsc::Receiver<Vec<u8>>) {
    while let Some(frame) = frames.recv().await {
        if writer.write_all(&frame).await.is_err() {
            break;
        }
    }
    let _ = writer.shutdown().await;
}

/// Waits for a deadline, or forever when there is none.
async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending::<()>().await,
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::{ClientRole, SidebarView};

    use super::*;

    fn test_manager() -> Manager {
        let (_commands, commands) = mpsc::unbounded_channel();
        let (state, _) = watch::channel(ConnectionState::Connecting);
        let (welcome, _) = watch::channel(None);
        Manager::new(
            Endpoint::Stream(None),
            ClientConfig::new(ClientRole::Desktop),
            commands,
            state,
            welcome,
        )
    }

    #[test]
    fn a_cancelled_request_leaves_the_pending_set() {
        let mut manager = test_manager();
        let (reply, _answer) = oneshot::channel();
        manager.pending.insert(RequestId::new(5), reply);
        assert_eq!(manager.pending_count(), 1);
        assert!(manager.handle(Command::Cancel {
            id: RequestId::new(5)
        }));
        assert_eq!(manager.pending_count(), 0, "the cancel released the slot");
    }

    #[test]
    fn a_snapshot_resets_the_resubscribe_backoff() {
        let mut manager = test_manager();
        let (events, mut received) = broadcast::channel(4);
        let key = SubscriptionKey(1);
        manager.subs.insert(
            key,
            SubState {
                topic: Topic::Sidebar,
                sub: Some(SubId::new(1)),
                seq: SeqCheck::default(),
                events,
                attempts: 5,
                retry_at: Some(Instant::now()),
            },
        );
        manager.on_snapshot(
            SubId::new(1),
            0,
            JournalPos::new(0),
            TopicSnapshot::Sidebar(SidebarView { chats: Vec::new() }),
        );
        let state = manager.subs.get(&key).expect("the subscription stays");
        assert_eq!(state.attempts, 0, "a good snapshot resets the backoff");
        assert!(state.retry_at.is_none());
        assert!(matches!(
            received.try_recv(),
            Ok(SubscriptionEvent::Snapshot { .. })
        ));
    }

    #[test]
    fn a_full_writer_queue_is_reported_not_awaited() {
        let mut manager = test_manager();
        let (writer, _frames) = mpsc::channel(1);
        manager.writer = Some(writer);
        assert!(manager.send(ClientMsg::Ping { nonce: 1 }).is_ok());
        assert!(matches!(
            manager.send(ClientMsg::Ping { nonce: 2 }),
            Err(RequestError::Disconnected {
                outcome: Outcome::NotSent
            })
        ));
    }
}
