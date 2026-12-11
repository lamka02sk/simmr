//! The driver traits and what flows through them.

use std::fmt;
use std::future::Future;
use std::pin::Pin;

use serde::{Deserialize, Serialize};
use simmr_proto::{AgentKind, ContextUse, Effort, ModelId, PermissionMode, QuestionAnswer};
use tokio::sync::mpsc;

use crate::error::DriverResult;
use crate::event::{DriverEvent, LimitsReading};
use crate::ids::AgentRequestId;
use crate::probe::{AgentProbe, SessionInfo};
use crate::spec::{HostEnv, SessionSpec, TurnInput};

/// A boxed future that can move between threads, as the driver traits return.
///
/// The traits box their futures so that [`SessionControl`] stays usable as a trait object.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What a deny tells the agent when the user gave no message. Agents reject an empty one.
pub const DEFAULT_DENY_MESSAGE: &str = "The user denied this.";

/// One kind of coding agent: Claude Code, Codex, OpenCode, or the fake.
pub trait Driver: Send + Sync + 'static {
    /// The agent this driver runs.
    fn kind(&self) -> AgentKind;

    /// Finds the agent on a host: binary, version, whether the version is supported, how
    /// the agent is signed in as it reports it, models with their effort levels, and
    /// capabilities.
    ///
    /// # Errors
    ///
    /// [`DriverError::Io`](crate::DriverError::Io) when the binary cannot be run, and
    /// [`DriverError::Protocol`](crate::DriverError::Protocol) when its answer cannot be
    /// read. An agent that is missing or too old is a successful probe that says so.
    fn probe<'a>(&'a self, env: &'a HostEnv) -> BoxFuture<'a, DriverResult<AgentProbe>>;

    /// Starts a session: new, resumed or forked. Returns once the agent has answered its
    /// own handshake, before any turn.
    ///
    /// # Errors
    ///
    /// [`DriverError::Unavailable`](crate::DriverError::Unavailable) when the agent is
    /// missing or too old, and the I/O and protocol errors of starting a process.
    fn start(&self, spec: SessionSpec) -> BoxFuture<'_, DriverResult<Session>>;
}

/// A running agent session.
pub struct Session {
    /// Controls the session.
    pub control: Box<dyn SessionControl>,
    /// The session's events, in order. Bounded to [`Session::EVENT_CAPACITY`]; the driver
    /// waits when it is full, so a slow reader slows the agent rather than losing events.
    pub events: mpsc::Receiver<DriverEvent>,
    /// What the driver learned while starting.
    pub info: SessionInfo,
}

impl Session {
    /// Capacity of the event channel.
    pub const EVENT_CAPACITY: usize = 1024;
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

/// Controls one running session.
///
/// Calls return when the agent has accepted them, not when their effect is over: the
/// effect arrives as events. A call whose future is dropped before it completes may still
/// take effect, because the driver may already have written to the agent; the events tell
/// what happened.
pub trait SessionControl: Send {
    /// Sends user input. Starts a turn when idle; while a turn runs, does what
    /// [`Capabilities::input_while_busy`](crate::Capabilities::input_while_busy) says.
    ///
    /// # Errors
    ///
    /// [`DriverError::WrongState`](crate::DriverError::WrongState) when a turn runs and the
    /// agent rejects input meanwhile; [`DriverError::SessionEnded`](crate::DriverError::SessionEnded).
    fn send(&mut self, input: TurnInput) -> BoxFuture<'_, DriverResult<()>>;

    /// Answers a permission request, a question or a plan the agent raised.
    ///
    /// # Errors
    ///
    /// [`DriverError::UnknownRequest`](crate::DriverError::UnknownRequest) when the request
    /// is not open, for example because the agent withdrew it;
    /// [`DriverError::ReplyMismatch`](crate::DriverError::ReplyMismatch) when the reply does
    /// not fit the request.
    fn respond(
        &mut self,
        req: AgentRequestId,
        reply: AgentReply,
    ) -> BoxFuture<'_, DriverResult<()>>;

    /// Stops the current turn. The session stays usable. Does nothing between turns.
    ///
    /// # Errors
    ///
    /// [`DriverError::Unsupported`](crate::DriverError::Unsupported) when the agent cannot
    /// be interrupted.
    fn interrupt(&mut self) -> BoxFuture<'_, DriverResult<()>>;

    /// Changes model, effort or permission mode. The engine calls it between turns only.
    ///
    /// # Errors
    ///
    /// [`DriverError::Refused`](crate::DriverError::Refused) when the agent refuses the
    /// value, such as an unknown model.
    fn configure(&mut self, change: SessionChange) -> BoxFuture<'_, DriverResult<()>>;

    /// Compacts the context now.
    ///
    /// # Errors
    ///
    /// [`DriverError::Unsupported`](crate::DriverError::Unsupported) when the agent cannot.
    fn compact(&mut self) -> BoxFuture<'_, DriverResult<()>>;

    /// Reads numbers the event stream does not carry: exact context use, plan usage, the
    /// settings in effect.
    ///
    /// # Errors
    ///
    /// [`DriverError::Unsupported`](crate::DriverError::Unsupported) for a query the agent
    /// cannot answer.
    fn query(&mut self, query: SessionQuery) -> BoxFuture<'_, DriverResult<QueryReply>>;

    /// Ends the session. [`Shutdown::Graceful`] interrupts a running turn, closes the
    /// agent's input and waits; [`Shutdown::Kill`] ends the whole process group at once.
    ///
    /// # Errors
    ///
    /// I/O errors of stopping the process.
    fn shutdown(self: Box<Self>, how: Shutdown) -> BoxFuture<'static, DriverResult<ExitInfo>>;
}

/// An answer to a request the agent raised.
///
/// Carries no secret: a password never goes to an agent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AgentReply {
    /// Allow the tool call once, with the input the agent proposed.
    Allow,
    /// Deny the tool call. The agent continues its turn.
    Deny {
        /// What the agent is told; [`DEFAULT_DENY_MESSAGE`] when absent or empty.
        message: Option<String>,
    },
    /// Answers to a question request, one per question, in order.
    Answers(Vec<QuestionAnswer>),
    /// The decision on a plan.
    Plan {
        /// Whether the agent may carry the plan out.
        approve: bool,
        /// The permission mode to carry it out in, when approving. Claude Code leaves plan
        /// mode for its default mode on approval; the driver then applies this one, so the
        /// next requests already follow it. `None` keeps the agent's choice.
        then_mode: Option<PermissionMode>,
        /// A note for the agent, such as what to change.
        note: Option<String>,
    },
}

/// A change of session settings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionChange {
    /// Use another model.
    Model(ModelId),
    /// Use another reasoning effort.
    Effort(Effort),
    /// Use another permission mode.
    Mode(PermissionMode),
}

/// A question about the session that the event stream does not answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SessionQuery {
    /// Exact context use.
    Context,
    /// Plan or spending limits.
    Limits,
    /// The model, effort and mode in effect.
    Settings,
}

/// The answer to a [`SessionQuery`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum QueryReply {
    /// Context use.
    Context(ContextUse),
    /// Limits.
    Limits(LimitsReading),
    /// Settings in effect.
    Settings(EffectiveSettings),
}

/// The settings in effect, as the agent reports them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveSettings {
    /// The model.
    pub model: Option<ModelId>,
    /// The effort.
    pub effort: Option<Effort>,
    /// The permission mode.
    pub mode: Option<PermissionMode>,
}

/// How to end a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Shutdown {
    /// Interrupt a running turn, close the agent's input, wait, then escalate to signals.
    Graceful,
    /// Kill the agent's process group now.
    Kill,
}

/// How an agent process ended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExitInfo {
    /// The exit code, when it exited.
    pub code: Option<i32>,
    /// The signal that ended it, when one did.
    pub signal: Option<i32>,
}

impl fmt::Display for ExitInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.code, self.signal) {
            (_, Some(signal)) => write!(f, "signal {signal}"),
            (Some(code), None) => write!(f, "exit code {code}"),
            (None, None) => f.write_str("unknown exit"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_info_reads_well() {
        let killed = ExitInfo {
            code: None,
            signal: Some(9),
        };
        assert_eq!(killed.to_string(), "signal 9");
        let exited = ExitInfo {
            code: Some(1),
            signal: None,
        };
        assert_eq!(exited.to_string(), "exit code 1");
    }

    #[test]
    fn traits_are_object_safe() {
        fn _driver(_: &dyn Driver) {}
        fn _control(_: &dyn SessionControl) {}
    }
}
