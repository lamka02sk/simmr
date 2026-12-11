//! Needs-you items: things an agent or the engine waits on the user for.

use serde::{Deserialize, Serialize};

use crate::answer::RecordedAnswer;
use crate::ids::{ChatId, DeviceId, NeedsYouRef, Timestamp};

/// One item waiting on the user, as views show it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NeedsYou {
    /// The item, on the host whose agent raised it.
    pub id: NeedsYouRef,
    /// What the item belongs to.
    pub owner: NeedsYouOwner,
    /// Who asks, as shown to the user: "Tofu", "implementer".
    pub asker: String,
    /// When it was raised.
    pub raised_at: Timestamp,
    /// What is asked.
    pub kind: NeedsYouKind,
    /// Whether it is still open.
    pub state: NeedsYouState,
}

/// What a needs-you item belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NeedsYouOwner {
    /// A chat.
    Chat(ChatId),
}

/// What a needs-you item asks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NeedsYouKind {
    /// The agent wants to use a tool.
    Permission {
        /// The kind of tool.
        tool: ToolKind,
        /// The exact command or path.
        subject: String,
        /// The agent's explanation, if it gave one.
        reason: Option<String>,
        /// Name of the host the tool would run on.
        host_name: String,
    },
    /// The agent asks one or more questions.
    Question {
        /// The questions, in order.
        questions: Vec<Question>,
    },
    /// The agent has a plan and asks to leave plan mode to carry it out.
    Plan {
        /// The plan, in markdown.
        plan: String,
    },
}

/// One question of a question item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Question {
    /// Short label shown above the question.
    pub header: String,
    /// The question.
    pub text: String,
    /// The choices offered.
    pub options: Vec<QuestionOption>,
    /// Whether several options may be chosen.
    pub multi_select: bool,
}

/// One choice offered by a [`Question`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuestionOption {
    /// The choice.
    pub label: String,
    /// What it means, if the agent explained.
    pub description: Option<String>,
}

/// Whether a needs-you item is still open.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NeedsYouState {
    /// Waiting for an answer.
    Open,
    /// Answered; later answers get a conflict.
    Answered {
        /// Who answered.
        by: Answerer,
        /// When.
        at: Timestamp,
        /// The answer, without secrets.
        answer: RecordedAnswer,
    },
    /// No longer needs an answer.
    Voided {
        /// Why.
        reason: VoidReason,
    },
}

/// Who answered a needs-you item.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Answerer {
    /// The user, in the desktop app.
    Desktop,
    /// The user, on a paired phone.
    Phone(DeviceId),
    /// The user, through `simmrd ctl`.
    Ctl,
    /// A permission rule the user made earlier.
    Rule,
}

/// Why a needs-you item was voided.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VoidReason {
    /// The agent withdrew the request, for example after an interrupt.
    Withdrawn,
    /// The session that asked is gone.
    SessionLost,
}

/// The kind of a tool an agent calls, across agents.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ToolKind {
    /// Reads a file.
    Read,
    /// Changes part of a file.
    Edit,
    /// Writes a whole file.
    Write,
    /// Runs a command.
    Run,
    /// Searches files.
    Search,
    /// Fetches from the web.
    Fetch,
    /// A tool of an MCP server.
    Mcp {
        /// The server's name.
        server: String,
        /// The tool's name.
        tool: String,
    },
    /// Starts a subagent.
    Subagent,
    /// Asks the user a question.
    Ask,
    /// Asks to leave plan mode.
    Plan,
    /// Anything else, by the agent's name for it.
    Other(String),
}
