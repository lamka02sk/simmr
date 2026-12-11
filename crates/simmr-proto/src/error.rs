//! Errors returned to clients in responses.

use serde::{Deserialize, Serialize};

use crate::handshake::{ClientRole, Grant};
use crate::ids::Timestamp;
use crate::message::PartKind;
use crate::version::VersionRange;

/// An error the daemon returns for a request, a subscription or a stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{code:?}: {message}")]
pub struct ProtoError {
    /// What went wrong, as a code clients branch on.
    pub code: ErrorCode,
    /// Explanation safe to show to the user. Never contains secrets or paths outside the
    /// project.
    pub message: String,
    /// Whether and when retrying may help.
    #[serde(default)]
    pub retry: Retry,
    /// Typed extras for some codes.
    #[serde(default)]
    pub detail: Option<ErrorDetail>,
    /// For [`ErrorCode::Internal`]: an id that also appears in the daemon's log line.
    #[serde(default)]
    pub incident: Option<String>,
}

impl ProtoError {
    /// An error with a code and a message, no retry, no detail.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retry: Retry::No,
            detail: None,
            incident: None,
        }
    }

    /// Adds typed extras.
    #[must_use]
    pub fn with_detail(mut self, detail: ErrorDetail) -> Self {
        self.detail = Some(detail);
        self
    }

    /// Sets the retry advice.
    #[must_use]
    pub fn with_retry(mut self, retry: Retry) -> Self {
        self.retry = retry;
        self
    }
}

/// What went wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ErrorCode {
    /// The request is malformed or not valid in this context.
    BadRequest,
    /// No protocol version satisfies both sides.
    VersionMismatch,
    /// The connection did not prove who it is.
    Unauthorized,
    /// The role or a phone grant does not allow this request.
    Forbidden,
    /// The entity does not exist.
    NotFound,
    /// The state moved: already answered, not idle, or a command id reused for something else.
    Conflict,
    /// The host that owns the entity is not connected.
    HostOffline,
    /// The host runs a protocol version home cannot use.
    HostIncompatible,
    /// The agent is not installed, outside the supported versions, or not signed in.
    AgentUnavailable,
    /// The agent or this version of Simmr cannot do this yet.
    Unsupported,
    /// A usage limit was reached.
    LimitReached,
    /// Too many requests in flight.
    Busy,
    /// The daemon is shutting down.
    ShuttingDown,
    /// A bug or an unexpected failure; see the incident id.
    Internal,
}

/// Whether retrying may help.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Retry {
    /// Retrying the same request will fail the same way.
    #[default]
    No,
    /// Retrying at once may succeed.
    Now,
    /// Retrying after a delay may succeed.
    After {
        /// Milliseconds to wait.
        ms: u32,
    },
}

/// Typed extras of a [`ProtoError`] or a [`Rejected`](crate::Rejected).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorDetail {
    /// The versions the daemon supports ([`ErrorCode::VersionMismatch`]).
    Versions {
        /// Lowest and highest version supported.
        supported: VersionRange,
    },
    /// The roles allowed to send the request ([`ErrorCode::Forbidden`]).
    MissingRole {
        /// Roles that would be allowed.
        allowed: Vec<ClientRole>,
    },
    /// The phone grant the request needs ([`ErrorCode::Forbidden`]).
    MissingGrant {
        /// The grant that is missing.
        grant: Grant,
    },
    /// A message part this version cannot deliver ([`ErrorCode::Unsupported`]).
    UnsupportedPart {
        /// Position of the part in the message.
        index: u32,
        /// Kind of the part.
        kind: PartKind,
    },
    /// When a limit resets ([`ErrorCode::LimitReached`]).
    LimitResets {
        /// Reset time, if the agent reported one.
        at: Option<Timestamp>,
    },
}
