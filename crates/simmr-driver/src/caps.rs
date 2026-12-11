//! What an agent can do, so the engine adapts to it.

use serde::{Deserialize, Serialize};
use simmr_proto::{PartKind, PermissionMode};

/// The capabilities of an agent, or of one session of it.
///
/// The engine reads these instead of asking which agent it talks to: a missing
/// capability changes what the engine offers or how it gets the same result (questions
/// through Simmr's own tool instead of the agent's, input held until a turn ends, and so
/// on).
///
/// Build one with [`Capabilities::none`] and set the fields that apply, so adding a
/// capability later does not break existing code.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Capabilities {
    /// A running turn can be stopped with the session kept.
    pub interrupt: bool,
    /// A session can be continued in a new process.
    pub resume: bool,
    /// A session can be copied into a new one with the same history.
    pub fork: bool,
    /// What happens to input sent while a turn runs.
    pub input_while_busy: BusyInput,
    /// When model, effort and mode may change.
    pub configure: ConfigWhen,
    /// The permission modes the agent supports. A driver that cannot express a mode
    /// exactly maps it to the stricter neighbour and leaves the mode out of this list.
    pub modes: Vec<PermissionMode>,
    /// The agent asks the user questions itself. Without it, questions go through
    /// Simmr's own ask tool.
    pub native_questions: bool,
    /// The agent asks before leaving plan mode, with its plan.
    pub plan_approval: bool,
    /// The context can be compacted on request.
    pub compact: bool,
    /// Tool output streams while the tool runs
    /// ([`DriverEvent::ToolOutputDelta`](crate::DriverEvent::ToolOutputDelta)).
    pub streams_tool_output: bool,
    /// Message part kinds the agent takes natively. The engine lowers the others, for
    /// example a file part to a path in the text.
    pub parts: Vec<PartKind>,
    /// Whether and how the agent reports the cost of a turn.
    pub cost: CostKind,
    /// What the agent reports about plan or spending limits.
    pub limits: LimitsKind,
}

impl Capabilities {
    /// An agent that can do nothing optional: no interrupt, resume, fork, native
    /// questions, plan approval or compaction; input refused while a turn runs; settings
    /// changed between turns; no permission modes; text parts only; no cost or limits.
    #[must_use]
    pub fn none() -> Self {
        Self {
            interrupt: false,
            resume: false,
            fork: false,
            input_while_busy: BusyInput::Reject,
            configure: ConfigWhen::BetweenTurns,
            modes: Vec::new(),
            native_questions: false,
            plan_approval: false,
            compact: false,
            streams_tool_output: false,
            parts: vec![PartKind::Text],
            cost: CostKind::None,
            limits: LimitsKind::Unknown,
        }
    }
}

/// What happens to input sent while a turn runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BusyInput {
    /// The input joins the running turn
    /// ([`DriverEvent::InputFolded`](crate::DriverEvent::InputFolded)).
    Fold,
    /// The driver holds the input and starts a turn with it when the running one ends.
    Queue,
    /// The input is refused while a turn runs; the engine holds it instead.
    Reject,
}

/// When model, effort and mode may change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ConfigWhen {
    /// Only while no turn runs. The engine waits for the turn to end.
    BetweenTurns,
    /// At any time.
    Anytime,
}

/// Whether and how an agent reports the cost of a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CostKind {
    /// Each finished turn carries its cost.
    PerTurn {
        /// What the figure means.
        basis: CostBasis,
    },
    /// The agent reports no cost.
    None,
}

/// What a reported cost means.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CostBasis {
    /// What the tokens would cost at API list prices, whatever the user pays. Claude Code
    /// reports this on subscriptions too.
    ListPrice,
    /// What the user is billed.
    Billed,
}

/// What an agent reports about limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LimitsKind {
    /// Usage windows of a plan, such as a session and a week.
    Windows,
    /// Spend on the user's own API keys.
    Spend,
    /// Nothing.
    Unknown,
}
