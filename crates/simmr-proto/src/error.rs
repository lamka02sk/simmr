//! Errors returned to clients in responses.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::handshake::{ClientRole, Grant};
use crate::ids::Timestamp;
use crate::lenient::Variants;
use crate::message::PartKind;
use crate::version::VersionRange;

/// An error the daemon returns for a request, a subscription or a stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{code}: {message}")]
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
    /// A code this build does not know, sent by a newer daemon. Clients treat it like
    /// [`ErrorCode::Internal`]; nobody sends it.
    #[serde(other)]
    Unknown,
}

impl ErrorCode {
    /// A short description for messages and logs.
    #[must_use]
    pub const fn description(self) -> &'static str {
        match self {
            Self::BadRequest => "bad request",
            Self::VersionMismatch => "version mismatch",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not found",
            Self::Conflict => "conflict",
            Self::HostOffline => "host offline",
            Self::HostIncompatible => "host incompatible",
            Self::AgentUnavailable => "agent unavailable",
            Self::Unsupported => "unsupported",
            Self::LimitReached => "limit reached",
            Self::Busy => "busy",
            Self::ShuttingDown => "shutting down",
            Self::Internal => "internal error",
            Self::Unknown => "unknown error",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.description())
    }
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

impl Variants for ErrorDetail {
    const NAMES: &'static [&'static str] = &[
        "Versions",
        "MissingRole",
        "MissingGrant",
        "UnsupportedPart",
        "LimitResets",
    ];
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_read_as_words() {
        let err = ProtoError::new(ErrorCode::NotFound, "No such chat");
        assert_eq!(err.to_string(), "not found: No such chat");
    }

    #[test]
    fn detail_names_match_the_variants() {
        let details = [
            ErrorDetail::Versions {
                supported: VersionRange::exactly(crate::ProtoVersion::CURRENT),
            },
            ErrorDetail::MissingRole { allowed: vec![] },
            ErrorDetail::MissingGrant {
                grant: Grant::AnswerPrompts,
            },
            ErrorDetail::UnsupportedPart {
                index: 0,
                kind: PartKind::Image,
            },
            ErrorDetail::LimitResets { at: None },
        ];
        assert_eq!(details.len(), ErrorDetail::NAMES.len());
        for (detail, name) in details.iter().zip(ErrorDetail::NAMES) {
            let json = serde_json::to_value(detail).unwrap();
            assert!(json.get(name).is_some(), "{json}");
        }
    }
}
