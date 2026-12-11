//! Subscription topics with their snapshots and deltas.
//!
//! A topic is a view model shaped for a screen. A subscription receives one snapshot with
//! `seq` 0, then deltas numbered `1, 2, …`. Entities in deltas are whole replacements, so a
//! client applies them without merging fields.

use serde::{Deserialize, Serialize};

use crate::ids::{ChatId, HostId, ItemIdx, SessionRef, Timestamp, UsdMicros};
use crate::needs_you::NeedsYou;
use crate::session::{
    AgentKind, ContextUse, Effort, ModelId, PermissionMode, SessionConfig, SessionState, Usage,
};
use crate::transcript::TranscriptItem;

/// What a client can subscribe to.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Topic {
    /// The sidebar: recent chats.
    Sidebar,
    /// One chat: header, session, settings, numbers, open needs-you items.
    Chat(ChatId),
    /// The items of one session, starting with the newest `tail`.
    Transcript {
        /// The session.
        session: SessionRef,
        /// How many of the newest items the snapshot holds.
        tail: u32,
    },
    /// The agents on this machine: whether each is ready, and its models.
    Agents,
}

/// Where a resubscription continues.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Resume {
    /// For transcripts: send only items after this one.
    AfterItem(ItemIdx),
}

/// Why a subscription ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EndReason {
    /// The client fell too far behind; subscribe again for a fresh snapshot.
    Lagging,
    /// The topic's entity does not exist.
    NotFound,
    /// The role or grants do not allow the topic.
    Forbidden,
    /// The entity is gone, or the client unsubscribed.
    Closed,
}

/// The whole view of a topic.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TopicSnapshot {
    /// For [`Topic::Sidebar`].
    Sidebar(SidebarView),
    /// For [`Topic::Chat`].
    Chat(ChatView),
    /// For [`Topic::Transcript`].
    Transcript(TranscriptView),
    /// For [`Topic::Agents`].
    Agents(AgentsView),
}

/// A change to a topic's view.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TopicDelta {
    /// For [`Topic::Sidebar`].
    Sidebar(SidebarDelta),
    /// For [`Topic::Chat`].
    Chat(ChatDelta),
    /// For [`Topic::Transcript`].
    Transcript(TranscriptDelta),
    /// For [`Topic::Agents`].
    Agents(AgentsDelta),
}

/// The sidebar view.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidebarView {
    /// Chats, most recently active first.
    pub chats: Vec<ChatRow>,
}

/// One chat in the sidebar.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatRow {
    /// The chat.
    pub id: ChatId,
    /// Its title.
    pub title: String,
    /// When something last happened in it.
    pub last_activity: Timestamp,
    /// What it is doing.
    pub activity: ChatActivity,
    /// How many needs-you items are open.
    pub open_needs_you: u32,
}

/// What a chat is doing, for its status icon.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChatActivity {
    /// Nothing running.
    Idle,
    /// A turn is running.
    Working,
    /// Waiting on the user.
    NeedsYou,
}

/// A change to the sidebar.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidebarDelta {
    /// A chat row was added or replaced. Rows are reordered by `last_activity`.
    ChatUpserted(ChatRow),
    /// A chat row was removed (archived).
    ChatRemoved(ChatId),
}

/// The view of one chat.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatView {
    /// Title and dates.
    pub header: ChatHeader,
    /// The agent session behind the chat, once one has started.
    pub session: Option<ChatSession>,
    /// Agent, model, effort and mode for the next turn.
    pub config: SessionConfig,
    /// Context use and totals.
    pub stats: ChatStats,
    /// Open needs-you items, oldest first.
    pub needs_you: Vec<NeedsYou>,
}

/// Title and dates of a chat.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatHeader {
    /// The chat.
    pub id: ChatId,
    /// Its title.
    pub title: String,
    /// When it was created.
    pub created_at: Timestamp,
}

/// The session currently backing a chat.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatSession {
    /// The session; subscribe to its transcript with [`Topic::Transcript`].
    pub session: SessionRef,
    /// Where it is in its life.
    pub state: SessionState,
}

/// Numbers shown in a chat's stats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatStats {
    /// How full the context window is, once known.
    pub context: Option<ContextUse>,
    /// Turns so far.
    pub turns: u32,
    /// Tokens so far.
    pub usage: Usage,
    /// Cost so far, where the agent reports cost.
    pub cost: Option<UsdMicros>,
}

/// A change to a chat's view.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChatDelta {
    /// Title or dates changed.
    HeaderChanged(ChatHeader),
    /// A session started, changed state, or went away.
    SessionChanged(Option<ChatSession>),
    /// The settings for the next turn changed.
    ConfigChanged(SessionConfig),
    /// The numbers changed.
    StatsChanged(ChatStats),
    /// A needs-you item opened.
    NeedsYouOpened(NeedsYou),
    /// A needs-you item was answered or voided; the full item says which.
    NeedsYouClosed(NeedsYou),
}

/// The newest items of one session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TranscriptView {
    /// The session.
    pub session: SessionRef,
    /// Items in order, including any still streaming with their text so far.
    pub items: Vec<TranscriptItem>,
    /// Whether older items exist; read them with
    /// [`Request::ReadTranscript`](crate::Request::ReadTranscript).
    pub more_before: bool,
}

/// A change to a transcript.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TranscriptDelta {
    /// A new item, possibly still streaming.
    ItemAppended(TranscriptItem),
    /// An existing item replaced as a whole, for example when it completes.
    ItemUpdated(TranscriptItem),
    /// Text appended to a streaming item. Not journaled.
    TextDelta {
        /// The item.
        item: ItemIdx,
        /// Text to append.
        text: String,
    },
    /// Progress of a streaming thinking item. Not journaled.
    ThinkingDelta {
        /// The item.
        item: ItemIdx,
        /// Text to append, when the agent sends any.
        text: Option<String>,
        /// Estimate of the reasoning tokens so far, when the agent sends one.
        estimated_tokens: Option<u32>,
    },
}

/// The agents found on this machine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentsView {
    /// One entry per agent and host.
    pub agents: Vec<AgentEntry>,
}

/// One agent on one host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentEntry {
    /// The host it was probed on.
    pub host: HostId,
    /// Which agent.
    pub agent: AgentKind,
    /// Whether it can be used.
    pub status: AgentStatus,
    /// Models it offers, with the default first.
    pub models: Vec<ModelInfo>,
    /// Permission modes it supports.
    pub modes: Vec<PermissionMode>,
}

/// Whether an agent can be used.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AgentStatus {
    /// Being probed.
    Probing,
    /// Installed and usable.
    Ready {
        /// The installed version.
        version: String,
        /// Whether the version is newer than any Simmr was tested with.
        newer_than_tested: bool,
    },
    /// Not installed, or not on the login `PATH`.
    NotInstalled,
    /// Installed, but older than the oldest supported version.
    TooOld {
        /// The installed version.
        version: String,
        /// The oldest supported version.
        minimum: String,
    },
    /// Installed, but not signed in. Sign-in happens in the agent's own flow.
    SignedOut,
}

/// A model an agent offers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfo {
    /// The id to send in a [`SessionConfig`].
    pub id: ModelId,
    /// Name for menus.
    pub display_name: String,
    /// Effort levels it takes; empty when it takes none.
    pub efforts: Vec<Effort>,
    /// Size of its context window, when known.
    pub context_window: Option<u64>,
}

/// A change to the agents view.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AgentsDelta {
    /// An entry was added or replaced.
    AgentUpserted(AgentEntry),
    /// An entry was removed.
    AgentRemoved {
        /// The host.
        host: HostId,
        /// The agent.
        agent: AgentKind,
    },
}
