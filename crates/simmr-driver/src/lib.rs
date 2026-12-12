//! The interface between Simmr and a coding agent.
//!
//! Each agent (Claude Code, Codex, OpenCode) speaks its own native protocol. A driver
//! translates that protocol into one normalised model, so the engine above it never sees
//! an agent's own message shapes:
//!
//! - [`Driver`] finds an agent on a host ([`Driver::probe`]) and starts sessions
//!   ([`Driver::start`]).
//! - A [`Session`] is a running agent process: a [`SessionControl`] to send input, answer
//!   requests, interrupt, change settings and shut down, and a channel of [`DriverEvent`]s.
//! - [`Capabilities`] say what an agent can do, so the engine adapts instead of asking each
//!   driver for special cases.
//!
//! Drivers hold no Simmr state and touch no store. They own the agent process and nothing
//! else; all policy (permission rules, retries, recovery) belongs to the engine.
//!
//! # Rules every driver follows
//!
//! - **One turn can answer several inputs.** [`DriverEvent::TurnEnded`] lists them; there is
//!   not one turn per [`SessionControl::send`].
//! - **Tool input arrives after the call starts.** [`DriverEvent::ToolCallStarted`] may
//!   carry no input; [`DriverEvent::ToolCallInput`] completes it. A request about a tool can
//!   arrive at any point after the call is known.
//! - **Requests can be withdrawn** by the agent ([`DriverEvent::RequestCancelled`]), not
//!   only by an interrupt.
//! - **API failures are errors even when the protocol calls them a success.**
//! - **An exit code is not a crash report.** [`AgentError::ProcessExited`] is reported only
//!   when the agent's output ended with a turn still open.
//! - **Unknown messages and fields are ignored**: agents add them between patch releases.
//!
//! # Secrets and credentials
//!
//! Simmr never reads, stores or forwards an agent's credentials: a driver spawns the user's
//! own binary and the agent signs itself in. No type here can hold a
//! [`SecretString`](simmr_proto::SecretString): every event and reply type implements
//! `Serialize`, which `SecretString` does not. Environments ([`EnvVars`]) and account
//! details ([`AccountKind`]) print without their values in `Debug` output.
//!
//! # Testing without an agent
//!
//! [`FakeDriver`] implements [`Driver`] by replaying a [`FakeScript`] of events, waiting
//! for the calls the script expects, so the engine, store, daemon and app can be tested
//! without spending anyone's quota.

#![warn(missing_docs)]

mod caps;
mod control;
mod error;
mod event;
pub mod fake;
mod ids;
mod probe;
mod spawn;
mod spec;

pub use caps::{BusyInput, Capabilities, ConfigWhen, CostBasis, CostKind, LimitsKind};
pub use control::{
    AgentReply, BoxFuture, DEFAULT_DENY_MESSAGE, Driver, EffectiveSettings, ExitInfo, QueryReply,
    Session, SessionChange, SessionControl, SessionQuery, Shutdown,
};
pub use error::{AgentOutput, DriverError, DriverResult, Unavailable};
pub use event::{
    AgentError, BlockBody, CompactTrigger, DriverEvent, InterruptCause, ItemKey, LimitStatus,
    LimitWindow, LimitsReading, NoticeKind, ToolResult, TurnCost, TurnEnd, WindowKind,
};
pub use fake::{FakeDriver, FakeScript};
pub use ids::{AgentRequestId, InputId, NativeSessionId};
pub use probe::{
    AccountKind, AgentProbe, AgentVersion, SessionInfo, VersionError, VersionPolicy, VersionSupport,
};
pub use spawn::{ChildRegistration, DirectSpawner, ProcessSpawner, SpawnedChild};
pub use spec::{
    EnvVars, HostEnv, McpServerSpec, NativeStart, SessionLabels, SessionSpec, ThinkingDisplay,
    TurnInput,
};
