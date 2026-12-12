//! What a request can fail with, and what the connection is doing.

use simmr_proto::{ProtoError, Rejected};

/// Why a request did not return a reply.
///
/// `#[non_exhaustive]`: match it with a wildcard, as new ways to fail may be
/// added.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum RequestError {
    /// The daemon answered with a typed error. Its `retry` field says whether
    /// sending the same request again may help; the command id stays the same.
    #[error(transparent)]
    Proto(#[from] ProtoError),
    /// No answer arrived within the configured timeout. The command may have
    /// been applied, so retry it with the same command id.
    #[error("the daemon did not answer in time")]
    Timeout,
    /// The connection ended before the answer arrived.
    #[error("the connection to the daemon was lost")]
    Disconnected {
        /// Whether the request may have reached the daemon.
        outcome: Outcome,
    },
    /// The client is closed, so nothing was sent.
    #[error("the client is closed")]
    Closed,
    /// The request could not be encoded as a frame, for example because it
    /// was too large.
    #[error("the request could not be encoded")]
    Unencodable,
}

/// Whether a request that failed with [`RequestError::Disconnected`] may
/// have reached the daemon.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The frame was never written, so sending it again cannot run the
    /// command twice.
    NotSent,
    /// The frame was written but no answer came back: the command may have
    /// been applied. Retrying it with the same command id is safe, because
    /// the daemon applies a command once.
    Unknown,
}

/// What the client's link to the daemon is doing.
///
/// Read it from [`Client::state`](crate::Client::state). `#[non_exhaustive]`:
/// match it with a wildcard.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    /// The connection is being made.
    Connecting,
    /// The handshake is done and frames flow.
    Connected,
    /// The link is gone; the reason says why.
    Disconnected {
        /// Why it was lost.
        reason: DisconnectReason,
    },
    /// The link is gone and another attempt is scheduled.
    Reconnecting {
        /// Which attempt is next, counting from 1.
        attempt: u32,
        /// How long the client waits before it.
        delay: std::time::Duration,
    },
}

/// Why a connection ended.
///
/// `#[non_exhaustive]`: match it with a wildcard.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DisconnectReason {
    /// The client closed it, or the daemon closed the connection.
    Closed,
    /// The daemon said it is shutting down, and may start again.
    ShuttingDown {
        /// Whether it starts again after draining.
        restart: bool,
    },
    /// The daemon refused the client during a reconnect, with the details it
    /// gave. Retrying will not help.
    Rejected(Rejected),
    /// The transport failed or the daemon spoke something unreadable. The
    /// text never holds frame contents.
    Failed(String),
}
