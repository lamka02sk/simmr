//! Errors of driver operations.

use crate::ids::AgentRequestId;
use crate::probe::AgentVersion;

/// Result of a driver operation.
pub type DriverResult<T> = Result<T, DriverError>;

/// Why a driver operation failed.
///
/// These are failures of a call the engine made. What the agent itself reports during a
/// turn arrives as [`DriverEvent::Error`](crate::DriverEvent::Error) instead.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DriverError {
    /// The operation is part of the interface but this driver does not do it yet.
    #[error("{what} is not implemented yet")]
    NotImplemented {
        /// What was asked for.
        what: &'static str,
    },
    /// The agent cannot be used on this host.
    #[error("the agent cannot be used: {0}")]
    Unavailable(Unavailable),
    /// The agent lacks the capability the call needs; see
    /// [`Capabilities`](crate::Capabilities).
    #[error("the agent does not support {0}")]
    Unsupported(&'static str),
    /// No open request has this id: it was answered, withdrawn, or never raised.
    #[error("no open request {0}")]
    UnknownRequest(AgentRequestId),
    /// The reply does not fit the request, such as answers to a permission request.
    #[error("the reply does not fit the request: {0}")]
    ReplyMismatch(String),
    /// The call needs an idle session and a turn is running, or the reverse.
    #[error("the session is {0}")]
    WrongState(&'static str),
    /// The session's process has ended.
    #[error("the session has ended")]
    SessionEnded,
    /// The agent answered something the driver cannot read.
    #[error("the agent broke its protocol: {0}")]
    Protocol(String),
    /// The agent refused a control request, with its own explanation.
    #[error("the agent refused: {0}")]
    Refused(String),
    /// Starting or talking to the agent process, or reading a file, failed.
    #[error("{context}")]
    Io {
        /// What the driver was doing, such as "starting the agent".
        context: &'static str,
        /// The I/O error.
        #[source]
        source: std::io::Error,
    },
    /// A [`FakeDriver`](crate::FakeDriver) script saw a call it did not expect. The line is
    /// the script's, counted from 1.
    #[error("script line {line}: {message}")]
    Script {
        /// Line of the script that did not match.
        line: usize,
        /// What was expected and what happened.
        message: String,
    },
}

/// Why an agent cannot be used on a host.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unavailable {
    /// No binary was found on the login `PATH`.
    #[error("it is not installed")]
    NotInstalled,
    /// The installed version is older than the oldest supported one.
    #[error("version {found} is older than {minimum}, the oldest supported")]
    TooOld {
        /// The installed version.
        found: AgentVersion,
        /// The oldest supported version.
        minimum: AgentVersion,
    },
    /// The version could not be read from the agent's output.
    #[error("its version could not be read")]
    UnknownVersion,
}
