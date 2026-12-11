//! The normalised events every driver emits.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use simmr_proto::{
    ContextUse, Effort, ModelId, PermissionMode, Question, Timestamp, ToolKind, ToolOutcome, Usage,
    UsdMicros,
};

use crate::caps::CostBasis;
use crate::control::ExitInfo;
use crate::ids::{AgentRequestId, InputId, NativeSessionId};

/// Something that happened in a session, in the agent-independent model.
///
/// Events arrive in the order the agent produced them. Deltas (`TextDelta`,
/// `ThinkingDelta`, `ToolOutputDelta`) are for live display and are never journaled; the
/// complete item follows. Requests (`PermissionRequested`, `QuestionAsked`, `PlanReady`)
/// stay open until [`SessionControl::respond`](crate::SessionControl::respond) answers
/// them or the agent withdraws them with `RequestCancelled`.
///
/// No variant can hold a secret: the type implements `Serialize`, and
/// [`SecretString`](simmr_proto::SecretString) does not.
///
/// Deliberately not `#[non_exhaustive]`: a new event should break every `match` that
/// does not handle it yet.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum DriverEvent {
    /// The agent assigned the conversation's id. Sent only when the id was not known at
    /// start, as for a fork.
    NativeSessionAssigned {
        /// The id.
        native: NativeSessionId,
    },
    /// A turn started, answering these inputs.
    TurnStarted {
        /// The inputs the turn starts with, in the order they were sent.
        inputs: Vec<InputId>,
    },
    /// An input sent while a turn ran joined that turn.
    InputFolded {
        /// The input.
        input: InputId,
    },
    /// Text of an assistant message as it streams. Not journaled.
    TextDelta {
        /// The block the text belongs to.
        item: ItemKey,
        /// Text to append.
        text: String,
        /// The tool call this text comes from, for output of a subagent.
        parent: Option<ItemKey>,
    },
    /// Progress of the agent's reasoning. Not journaled.
    ThinkingDelta {
        /// The block the reasoning belongs to.
        item: ItemKey,
        /// Summary text to append, when the agent shows any.
        text: Option<String>,
        /// Estimate of the reasoning tokens so far, when the agent sends one.
        estimated_tokens: Option<u32>,
        /// The tool call this reasoning comes from, for a subagent.
        parent: Option<ItemKey>,
    },
    /// Output of a running tool. Not journaled. Claude Code sends none.
    ToolOutputDelta {
        /// The tool call.
        item: ItemKey,
        /// Output to append.
        text: String,
    },
    /// A text or reasoning block is complete.
    ItemCompleted {
        /// The block.
        item: ItemKey,
        /// Its whole content.
        body: BlockBody,
        /// The tool call this block comes from, for output of a subagent.
        parent: Option<ItemKey>,
    },
    /// The agent called a tool. Its input may not be known yet.
    ToolCallStarted {
        /// The call.
        item: ItemKey,
        /// The kind of tool.
        tool: ToolKind,
        /// The tool's name as the agent knows it.
        name: String,
        /// The MCP server providing the tool, for MCP tools.
        mcp_server: Option<String>,
        /// The call this one runs under, for calls made by a subagent.
        parent: Option<ItemKey>,
    },
    /// The complete input of a tool call. Arrives after
    /// [`ToolCallStarted`](Self::ToolCallStarted).
    ToolCallInput {
        /// The call.
        item: ItemKey,
        /// The input, as the agent sent it.
        input: serde_json::Value,
        /// One line describing the call.
        title: String,
        /// The exact command, path, address or pattern the call acts on, when it has one.
        subject: Option<String>,
    },
    /// A tool is still running. Agents send this as a heartbeat for long tools.
    ToolCallProgress {
        /// The call.
        item: ItemKey,
        /// Time since the tool started.
        elapsed_ms: u64,
    },
    /// A tool call ended.
    ToolCallFinished {
        /// The call.
        item: ItemKey,
        /// How it ended.
        outcome: ToolOutcome,
        /// What it returned.
        output: ToolResult,
    },
    /// The agent asks to use a tool.
    PermissionRequested {
        /// The request, to answer with [`AgentReply::Allow`](crate::AgentReply::Allow) or
        /// [`AgentReply::Deny`](crate::AgentReply::Deny).
        req: AgentRequestId,
        /// The tool call it is about.
        item: ItemKey,
        /// The kind of tool.
        tool: ToolKind,
        /// The exact command or path, as the user must see it before allowing.
        subject: String,
        /// The agent's explanation, when it gave one.
        reason: Option<String>,
        /// The path the agent named as the reason it asks, when it named one.
        blocked_path: Option<PathBuf>,
    },
    /// The agent asks the user questions.
    QuestionAsked {
        /// The request, to answer with [`AgentReply::Answers`](crate::AgentReply::Answers).
        req: AgentRequestId,
        /// The tool call that carries the questions.
        item: ItemKey,
        /// The questions, in order.
        questions: Vec<Question>,
    },
    /// The agent has a plan and asks to leave plan mode to carry it out.
    PlanReady {
        /// The request, to answer with [`AgentReply::Plan`](crate::AgentReply::Plan).
        req: AgentRequestId,
        /// The tool call that carries the plan.
        item: ItemKey,
        /// The plan, in markdown.
        plan: String,
    },
    /// The agent withdrew an open request, for example after an interrupt. It must not be
    /// answered any more.
    RequestCancelled {
        /// The request.
        req: AgentRequestId,
    },
    /// A tool call was denied by the agent's mode or rules without asking.
    PermissionAutoDenied {
        /// The call.
        item: ItemKey,
        /// The tool's name as the agent knows it.
        tool: String,
        /// The agent's explanation.
        reason: String,
    },
    /// How full the context window is.
    ContextUpdated {
        /// Tokens in use and the window's size.
        context: ContextUse,
    },
    /// A reading of the agent's plan or spending limits.
    LimitsObserved {
        /// The reading.
        limits: LimitsReading,
    },
    /// The model, effort or mode in effect changed, or became known. Fields that did not
    /// change are `None`.
    ConfigChanged {
        /// The model now in effect, as the agent resolved it.
        model: Option<ModelId>,
        /// The effort now in effect.
        effort: Option<Effort>,
        /// The permission mode now in effect.
        mode: Option<PermissionMode>,
    },
    /// The agent started compacting its context.
    Compacting,
    /// The agent compacted its context.
    Compacted {
        /// Who asked for it.
        trigger: CompactTrigger,
        /// Context tokens before.
        before: u64,
        /// Context tokens after.
        after: u64,
    },
    /// A turn ended.
    TurnEnded {
        /// Every input the turn answered, folded ones included.
        inputs: Vec<InputId>,
        /// Why it ended.
        reason: TurnEnd,
        /// Tokens used by this turn alone.
        usage: Usage,
        /// What this turn alone cost.
        cost: TurnCost,
        /// How long the turn took, as the agent measured it.
        duration_ms: u64,
    },
    /// Something the user may want to know that is not part of the conversation.
    Notice {
        /// What kind of notice.
        kind: NoticeKind,
        /// Text safe to show.
        text: String,
    },
    /// The agent reported an error. A turn in progress ends with
    /// [`TurnEnd::Failed`] after it.
    Error(AgentError),
    /// The agent process ended. Nothing follows.
    SessionEnded {
        /// How it ended.
        exit: ExitInfo,
    },
}

/// Identity of an item within a session.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ItemKey {
    /// A tool call, by the agent's id for it.
    Tool(String),
    /// A content block of an agent message that has no id of its own: the message's id
    /// and the block's position in it, from 0.
    Block {
        /// The message's id.
        message: String,
        /// The block's position in the message.
        index: u32,
    },
    /// Anything else, by an id the agent gave it.
    Other(String),
}

/// The content of a completed text or reasoning block.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BlockBody {
    /// Text from the agent, in markdown.
    Text {
        /// The text.
        text: String,
    },
    /// The agent's reasoning.
    Thinking {
        /// Summary text, when the agent shows it.
        text: Option<String>,
    },
}

/// What a tool returned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResult {
    /// The result as text, as the model saw it.
    pub text: String,
    /// The agent's structured form of the result, when it has one. Tool-specific and not
    /// a stable contract: useful for rendering, never for decisions.
    pub structured: Option<serde_json::Value>,
}

/// Why a turn ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TurnEnd {
    /// The agent finished.
    Completed,
    /// The turn was stopped.
    Interrupted(InterruptCause),
    /// The turn compacted the context and did nothing else.
    Compaction,
    /// The agent reached its limit of model calls for one turn.
    MaxTurns,
    /// The turn failed; an [`DriverEvent::Error`] came before.
    Failed,
}

/// Who stopped a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum InterruptCause {
    /// The engine called [`SessionControl::interrupt`](crate::SessionControl::interrupt).
    User,
    /// The session was shutting down.
    Shutdown,
    /// The agent stopped it without being asked.
    Agent,
}

/// The cost of one turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TurnCost {
    /// The agent reported it.
    Reported {
        /// The cost of this turn alone.
        usd: UsdMicros,
        /// What the figure means.
        basis: CostBasis,
    },
    /// The turn had a cost, but the agent never reported it, for example because its
    /// process was killed.
    Lost,
    /// The agent reports no cost.
    None,
}

/// A reading of an agent's limits.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum LimitsReading {
    /// Usage windows of a subscription plan.
    Windows(Vec<LimitWindow>),
    /// Spend on the user's own API keys.
    Spend {
        /// Spend so far.
        total: UsdMicros,
    },
    /// The agent reported nothing usable.
    Unknown,
}

/// One usage window of a plan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LimitWindow {
    /// Which window.
    pub kind: WindowKind,
    /// How much of it is used, from 0 to 100, when the agent says.
    pub used_pct: Option<f32>,
    /// When it resets, when the agent says.
    pub resets_at: Option<Timestamp>,
    /// Whether requests are still allowed.
    pub status: LimitStatus,
}

/// Which usage window.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WindowKind {
    /// The short window (Claude Code: five hours).
    Session,
    /// The weekly window.
    Week,
    /// Another window, by the agent's name for it.
    Other(String),
}

/// Whether a usage window still allows requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LimitStatus {
    /// Allowed.
    Allowed,
    /// Allowed, but close to the limit.
    Warning,
    /// Limit reached; requests are refused until the reset.
    Rejected,
    /// The agent sent a status this version does not know.
    Unknown,
}

/// Who asked for a compaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CompactTrigger {
    /// The user or the engine.
    Manual,
    /// The agent, because the context was full.
    Auto,
}

/// What kind of notice.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum NoticeKind {
    /// The agent is newer than any version the driver was tested with.
    NewerThanTested,
    /// The agent retries a failed API request.
    ApiRetry,
    /// Anything else.
    Other,
}

/// An error the agent reported.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[non_exhaustive]
pub enum AgentError {
    /// The agent is not signed in.
    #[error("the agent is not signed in")]
    NotSignedIn,
    /// The account has a billing problem.
    #[error("the account has a billing problem")]
    Billing,
    /// A usage limit was reached.
    #[error("a usage limit was reached")]
    RateLimited {
        /// When the limit resets, when known.
        resets_at: Option<Timestamp>,
    },
    /// The model does not exist or is not available to the account.
    #[error("the model {0} is not available")]
    InvalidModel(String),
    /// The provider is overloaded.
    #[error("the provider is overloaded")]
    Overloaded,
    /// The provider refused the request.
    #[error("the request was refused: {0}")]
    InvalidRequest(String),
    /// The provider failed.
    #[error("the provider failed: {0}")]
    Server(String),
    /// The answer reached the output token limit.
    #[error("the answer reached the output limit")]
    MaxOutputTokens,
    /// The agent's output ended while a turn was open.
    #[error("the agent stopped unexpectedly ({exit})")]
    ProcessExited {
        /// How the process ended.
        exit: ExitInfo,
        /// The end of what it wrote to stderr, for the user; never parsed.
        stderr_tail: String,
    },
    /// The agent sent something the driver cannot read.
    #[error("the agent broke its protocol: {0}")]
    Protocol(String),
    /// Anything else.
    #[error("{message}")]
    Other {
        /// Explanation safe to show.
        message: String,
        /// Whether trying again may help.
        retryable: bool,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_have_a_readable_json_form() {
        let event = DriverEvent::TextDelta {
            item: ItemKey::Block {
                message: "msg_1".to_owned(),
                index: 0,
            },
            text: "hi".to_owned(),
            parent: None,
        };
        let json = serde_json::to_string(&event).unwrap();
        assert_eq!(
            json,
            r#"{"TextDelta":{"item":{"Block":{"message":"msg_1","index":0}},"text":"hi","parent":null}}"#
        );
        assert_eq!(serde_json::from_str::<DriverEvent>(&json).unwrap(), event);
        assert_eq!(
            serde_json::to_string(&DriverEvent::Compacting).unwrap(),
            r#""Compacting""#
        );
    }
}
