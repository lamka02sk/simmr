//! The handle an app holds: connect, request, subscribe, close.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use simmr_proto::{Reply, Request, RequestId, Topic, Welcome};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{broadcast, mpsc, oneshot, watch};

use crate::config::ClientConfig;
use crate::connect::ConnectError;
use crate::error::{ConnectionState, RequestError};
use crate::manager::{Command, Endpoint, Manager, SubscriptionKey};
use crate::subscription::{Subscription, SubscriptionEvent};

/// A connection to a Simmr daemon.
///
/// Connect once and share the handle: requests run concurrently on it, and
/// each subscription is its own event stream. The client never creates a
/// runtime; every future runs on the runtime of the caller. A desktop app
/// therefore owns a small tokio runtime, connects on it, and forwards events
/// to the UI through an async channel it awaits from its own tasks.
///
/// `Client` is not `Clone`: wrap it in an `Arc` when several places need it.
/// [`Client::request`] uses tokio's timer, so it must be awaited inside a
/// tokio runtime context, not directly in a GPUI `cx.spawn` task: run it on
/// the app's tokio runtime and pass the result back over a channel.
///
/// ```
/// use simmr_client::{Client, ClientConfig, SubscriptionEvent};
/// use simmr_proto::{ClientRole, Topic};
///
/// # async fn example(socket: std::path::PathBuf) -> Result<(), Box<dyn std::error::Error>> {
/// let client = Client::connect(&socket, ClientConfig::new(ClientRole::Desktop)).await?;
/// let mut events = client.subscribe(Topic::Sidebar);
/// while let Some(event) = events.next().await {
///     match event {
///         SubscriptionEvent::Snapshot { body, .. } => { let _ = body; }
///         SubscriptionEvent::Delta { body, .. } => { let _ = body; }
///         SubscriptionEvent::Ended { reason } => { let _ = reason; break; }
///         _ => {}
///     }
/// }
/// # Ok(())
/// # }
/// ```
pub struct Client {
    /// Commands to the manager. Unbounded on purpose: dropping a handle cannot
    /// await, and each handle has only a handful of commands in flight at once,
    /// so the queue is bounded by the callers, not by the daemon's reads.
    commands: mpsc::UnboundedSender<Command>,
    state: watch::Receiver<ConnectionState>,
    welcome: watch::Receiver<Option<Arc<Welcome>>>,
    next_request: AtomicU64,
    next_subscription: AtomicU64,
    request_timeout: Duration,
    subscription_capacity: usize,
}

impl Client {
    /// Connects to the daemon listening on the unix socket at `path`.
    ///
    /// # Errors
    ///
    /// [`ConnectError`] when the socket cannot be reached or the daemon
    /// refuses the handshake.
    pub async fn connect(
        path: impl AsRef<Path>,
        config: ClientConfig,
    ) -> Result<Self, ConnectError> {
        Self::start(Endpoint::Path(path.as_ref().to_path_buf()), config).await
    }

    /// Connects over a stream the caller opened, for tests and for transports
    /// like SSH.
    ///
    /// A stream cannot be reopened, so this connection never reconnects: when
    /// it is lost the client reports [`ConnectionState::Disconnected`] and
    /// closes.
    ///
    /// # Errors
    ///
    /// [`ConnectError`] when the handshake fails.
    pub async fn connect_stream<S>(stream: S, config: ClientConfig) -> Result<Self, ConnectError>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        Self::start(Endpoint::Stream(Some(Box::new(stream))), config).await
    }

    /// Connects, then starts the manager task on the current runtime.
    async fn start(endpoint: Endpoint, config: ClientConfig) -> Result<Self, ConnectError> {
        let (commands, command_rx) = mpsc::unbounded_channel();
        let (state, state_rx) = watch::channel(ConnectionState::Connecting);
        let (welcome, welcome_rx) = watch::channel(None);
        let mut manager = Manager::new(endpoint, config.clone(), command_rx, state, welcome);
        manager.open().await?;
        tokio::spawn(manager.run());
        Ok(Self {
            commands,
            state: state_rx,
            welcome: welcome_rx,
            next_request: AtomicU64::new(1),
            next_subscription: AtomicU64::new(1),
            request_timeout: config.request_timeout,
            subscription_capacity: config.subscription_capacity.max(1),
        })
    }

    /// The daemon's answer to the handshake, from the last successful
    /// connection.
    #[must_use]
    pub fn welcome(&self) -> Option<Arc<Welcome>> {
        self.welcome.borrow().clone()
    }

    /// Watches the connection state. The current value is available at once,
    /// and later changes wake the receiver.
    #[must_use]
    pub fn state(&self) -> watch::Receiver<ConnectionState> {
        self.state.clone()
    }

    /// Sends a request and waits for its reply.
    ///
    /// Each call gets a fresh request id. A mutating request carries its own
    /// [`CommandId`](simmr_proto::CommandId): make one for a new command, and
    /// reuse the same request after a reconnect, so the daemon applies it
    /// once. Must run inside a tokio runtime context, because the timeout uses
    /// tokio's timer.
    ///
    /// # Errors
    ///
    /// [`RequestError`] for a typed daemon error, a timeout, a lost
    /// connection (which says whether the command may have been applied) or
    /// a closed client.
    pub async fn request(&self, request: Request) -> Result<Reply, RequestError> {
        let id = RequestId::new(self.next_request.fetch_add(1, Ordering::Relaxed));
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Request { id, request, reply })
            .map_err(|_| RequestError::Closed)?;
        // Dropping this future cancels the wait; the id is then released.
        let _cancel = CancelOnDrop {
            id,
            commands: self.commands.clone(),
        };
        match tokio::time::timeout(self.request_timeout, answer).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(RequestError::Closed),
            Err(_) => Err(RequestError::Timeout),
        }
    }

    /// Subscribes to `topic`.
    ///
    /// The subscription starts in the background; its first event is the
    /// snapshot. A topic the daemon refuses ends the stream with
    /// [`SubscriptionEvent::Ended`].
    #[must_use]
    pub fn subscribe(&self, topic: Topic) -> Subscription {
        let key = SubscriptionKey(self.next_subscription.fetch_add(1, Ordering::Relaxed));
        let (events, receiver) = broadcast::channel(self.subscription_capacity);
        if let Err(err) = self.commands.send(Command::Subscribe {
            key,
            topic,
            events: events.clone(),
        }) {
            tracing::debug!(error = %err, "the subscription could not be started");
            let _ = events.send(SubscriptionEvent::Ended {
                reason: simmr_proto::EndReason::Closed,
            });
        }
        Subscription::new(key, receiver, self.commands.downgrade())
    }

    /// Closes the connection and waits until its task has stopped.
    ///
    /// Subscriptions end and pending requests fail with
    /// [`RequestError::Closed`]. Dropping the client does the same in the
    /// background once its last handle is gone.
    pub async fn close(self) {
        let (ack, done) = oneshot::channel();
        if self
            .commands
            .send(Command::Close { ack: Some(ack) })
            .is_ok()
        {
            let _ = done.await;
        }
    }
}

/// Tells the manager that a request's caller stopped waiting, so its slot is
/// freed without waiting for the daemon's answer.
struct CancelOnDrop {
    id: RequestId,
    commands: mpsc::UnboundedSender<Command>,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Cancel { id: self.id });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropping_a_request_future_releases_its_slot() {
        let (commands, mut received) = mpsc::unbounded_channel();
        let guard = CancelOnDrop {
            id: RequestId::new(9),
            commands,
        };
        drop(guard);
        let Some(Command::Cancel { id }) = received.try_recv().ok() else {
            panic!("the cancel was not sent");
        };
        assert_eq!(id, RequestId::new(9));
    }
}
