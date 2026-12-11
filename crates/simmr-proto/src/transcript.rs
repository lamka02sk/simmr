//! Transcript items: the entries of one session's conversation.

use serde::{Deserialize, Serialize};

use crate::ids::{BlobRef, ItemIdx, Timestamp, TurnIdx};
use crate::message::Message;
use crate::needs_you::{NeedsYou, ToolKind};
use crate::session::SessionConfig;

/// One entry of a transcript.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TranscriptItem {
    /// Position in the session, dense from 0. Stable: clients key rows by it.
    pub idx: ItemIdx,
    /// The turn the item belongs to.
    pub turn: TurnIdx,
    /// When the item started.
    pub at: Timestamp,
    /// Whether the item is still streaming.
    pub state: ItemState,
    /// What the item is.
    pub body: ItemBody,
}

/// Whether an item is complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ItemState {
    /// Text is still arriving through deltas.
    Streaming,
    /// Complete and journaled.
    Complete,
}

/// What a transcript item is.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ItemBody {
    /// A message from the user.
    User {
        /// The message, as ordered parts.
        message: Message,
        /// Whether it was sent while a turn was running and joined that turn.
        whisper: bool,
    },
    /// Text from the agent, in markdown.
    Assistant {
        /// The text so far.
        text: String,
    },
    /// The agent's reasoning, when the agent shows it.
    Thinking {
        /// Summary text, if the agent sends any.
        text: Option<String>,
    },
    /// A tool call.
    ToolCall(ToolCall),
    /// A needs-you item raised in this turn, with its current state.
    NeedsYou(NeedsYou),
    /// A marker between items.
    Marker(Marker),
    /// An error the agent reported.
    Error {
        /// Explanation safe to show.
        message: String,
    },
}

/// A tool call as the transcript shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    /// The kind of tool.
    pub tool: ToolKind,
    /// The tool's name as the agent knows it.
    pub name: String,
    /// One line describing the call.
    pub title: String,
    /// The exact command or path, when there is one.
    pub subject: Option<String>,
    /// How it ended; absent while it runs.
    pub outcome: Option<ToolOutcome>,
    /// What it printed, if anything.
    pub output: Option<ToolOutput>,
}

/// How a tool call ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ToolOutcome {
    /// It ran and succeeded.
    Ok,
    /// It ran and failed.
    Error,
    /// The user or a rule denied it.
    Denied,
    /// It was stopped while running and may have partly run.
    StoppedDuringRun,
    /// It was stopped before it ran.
    StoppedBeforeRun,
}

/// Output of a tool call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolOutput {
    /// The output, possibly cut short.
    pub text: String,
    /// Whether `text` was cut short.
    pub truncated: bool,
    /// The full output, when it was cut short.
    pub full: Option<BlobRef>,
}

/// A marker between transcript items.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Marker {
    /// The user stopped the turn.
    Interrupted,
    /// The daemon restarted while the session was active.
    DaemonRestarted,
    /// The session was resumed in a new agent process.
    Resumed,
    /// The conversation was compacted.
    Compacted {
        /// Context tokens before.
        before: u64,
        /// Context tokens after.
        after: u64,
    },
    /// The model, effort or mode changed.
    ConfigChanged(SessionConfig),
}
