//! Agents, their models and settings, and the numbers a session reports.

use serde::{Deserialize, Serialize};

/// A coding agent Simmr can drive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AgentKind {
    /// Claude Code.
    ClaudeCode,
    /// Codex, through `codex app-server`.
    Codex,
    /// OpenCode, through `opencode serve`.
    OpenCode,
}

/// A model id exactly as the agent names it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ModelId(pub String);

/// How much reasoning the agent spends. Which levels a model takes is listed in
/// [`ModelInfo::efforts`](crate::ModelInfo::efforts).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Effort {
    /// The least reasoning the agent allows.
    Minimal,
    /// Low.
    Low,
    /// Medium.
    Medium,
    /// High.
    High,
    /// Extra high.
    XHigh,
    /// The most reasoning the agent allows.
    Max,
}

/// What the agent may do without asking. The agent enforces it; Simmr answers its requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PermissionMode {
    /// Asks before edits and commands.
    AskFirst,
    /// Edits freely, asks before commands.
    AcceptEdits,
    /// Reads and plans, changes nothing.
    PlanOnly,
    /// Never asks.
    FullAccess,
}

/// The agent, model, effort and mode of a session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionConfig {
    /// Which agent runs the session.
    pub agent: AgentKind,
    /// The model it uses.
    pub model: ModelId,
    /// The reasoning effort, if the model takes one.
    pub effort: Option<Effort>,
    /// The permission mode.
    pub mode: PermissionMode,
}

/// Where a session is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SessionState {
    /// The agent process is starting.
    Starting,
    /// Idle, waiting for input.
    Ready,
    /// A turn is running.
    InTurn,
    /// A turn is waiting on an answer from the user.
    Waiting,
    /// Stopped by a shutdown; the next input resumes it.
    Suspended,
    /// The agent process died or the daemon restarted while it was active.
    Lost,
    /// Ended for good.
    Ended,
}

/// Token counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    /// Input tokens not read from the cache.
    pub input: u64,
    /// Output tokens.
    pub output: u64,
    /// Input tokens read from the cache.
    pub cache_read: u64,
    /// Input tokens written to the cache.
    pub cache_write: u64,
    /// Reasoning tokens, where the agent reports them apart from output.
    pub reasoning: u64,
}

/// How full the context window is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextUse {
    /// Tokens in use.
    pub used: u64,
    /// Size of the window.
    pub window: u64,
}
