//! Payloads of the journal's events, one struct per event kind, and the value types they use.
//!
//! Payloads are MessagePack maps with named fields. They reuse the types of
//! [`simmr_proto`] wherever one exists. Every payload and every type inside one implements
//! [`NoSecret`](crate::NoSecret), which is what keeps secrets out of the journal: answers
//! are recorded as [`RecordedAnswer`], which has no field for one.
//!
//! Host ids in payloads are relative to the daemon that wrote the event: every daemon calls
//! itself host `0`, and home stamps a remote host's real id into the envelope when it
//! mirrors the event. A host therefore never writes another host's id; home may, to name a
//! remote host's entity.

use serde::{Deserialize, Serialize};
use simmr_proto::{
    Answerer, BlobRef, ChatId, ContextUse, HostId, ItemIdx, Marker, Message, MessagePart,
    NeedsYouKind, NeedsYouOwner, RecordedAnswer, SessionConfig, SessionRef, Timestamp, ToolCall,
    TurnIdx, Usage, UsdMicros, VoidReason,
};

// ---- chat.* ------------------------------------------------------------------------------

/// `chat.created`: a chat was started.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatCreated {
    /// The chat's title.
    pub title: String,
    /// The host its agent runs on, as picked in the environment menu.
    pub host: HostId,
    /// Agent, model, effort and mode for its first turn.
    pub config: SessionConfig,
}

/// `chat.renamed`: the chat got a new title.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatRenamed {
    /// The new title.
    pub title: String,
}

/// `chat.archived`: the chat left the sidebar. Its journal stays.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatArchived {}

/// `chat.message_sent`: the user sent a message to the chat.
///
/// The message is kept as ordered parts, in the order the user wrote them; the agent
/// receives them in that order. The session records the same message as a transcript item
/// when it takes it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MessageSent {
    /// The message.
    pub message: Message,
}

/// `chat.session_attached`: a session now backs the chat.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionAttached {
    /// The session, on the host that runs it.
    pub session: SessionRef,
}

/// `chat.config_set`: the user picked agent, model, effort or mode for the chat's next turn.
///
/// The session applies it between turns and records `session.config_changed` when it does,
/// so until then the chat box shows the pending choice.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatConfigSet {
    /// The settings for the next turn, in full.
    pub config: SessionConfig,
}

// ---- session.* ---------------------------------------------------------------------------

/// What a session works for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SessionOwner {
    /// A chat.
    Chat(ChatId),
}

/// `session.started`: an agent session began.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionStarted {
    /// What the session works for.
    pub owner: SessionOwner,
    /// Agent, model, effort and mode it started with.
    pub config: SessionConfig,
    /// The agent's own session id, when known at start.
    pub native_id: Option<String>,
}

/// `session.resumed`: a suspended or lost session continues in a new agent process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionResumed {
    /// The agent's own session id, when it changed or became known.
    pub native_id: Option<String>,
}

/// `session.config_changed`: the session now runs with these settings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionConfigChanged {
    /// The settings in effect, in full.
    pub config: SessionConfig,
}

/// `session.turn_started`: the agent began a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnStarted {
    /// The turn, dense from 0 within the session.
    pub turn: TurnIdx,
}

/// `session.item_completed`: a transcript item is complete and takes the next index.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ItemCompleted {
    /// The item's index, dense from 0 within the session and never reused.
    pub idx: ItemIdx,
    /// The turn it belongs to.
    pub turn: TurnIdx,
    /// When the item started, which may be before it completed.
    pub at: Timestamp,
    /// What the item is.
    pub content: ItemContent,
}

/// `session.item_updated`: a journaled item changed, for example a tool call that finished.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ItemUpdated {
    /// The item.
    pub idx: ItemIdx,
    /// Its new content, replacing the old as a whole.
    pub content: ItemContent,
}

/// The content of a journaled transcript item.
///
/// This is [`simmr_proto::ItemBody`] without its `NeedsYou` variant: a needs-you item is
/// journaled by `needs_you.raised`, which takes its own index, and its state comes from the
/// needs-you events, so it is never copied into an item.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ItemContent {
    /// A message from the user, as ordered parts.
    User {
        /// The message.
        message: Message,
        /// Whether it was sent during a turn and joined that turn.
        whisper: bool,
    },
    /// Text from the agent, in markdown.
    Assistant {
        /// The text.
        text: String,
    },
    /// The agent's reasoning.
    Thinking {
        /// Summary text, if the agent sent any.
        text: Option<String>,
    },
    /// A tool call, with its outcome and output once it finished.
    ToolCall(ToolCall),
    /// A marker between items.
    Marker(Marker),
    /// An error the agent reported.
    Error {
        /// Explanation safe to show.
        message: String,
    },
}

impl ItemContent {
    /// The value of the `kind` column of `transcript_items` for this content.
    #[must_use]
    pub const fn tag(&self) -> &'static str {
        match self {
            Self::User { .. } => "user",
            Self::Assistant { .. } => "assistant",
            Self::Thinking { .. } => "thinking",
            Self::ToolCall(_) => "tool_call",
            Self::Marker(_) => "marker",
            Self::Error { .. } => "error",
        }
    }
}

/// `session.usage_recorded`: tokens and cost of one turn, as the agent reported them.
///
/// Drivers report per-turn amounts only, so projections sum them without double counting.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRecorded {
    /// The turn.
    pub turn: TurnIdx,
    /// Its tokens.
    pub usage: Usage,
    /// Its cost.
    pub cost: TurnCost,
    /// How full the context window was at the end of the turn, when known.
    pub context: Option<ContextUse>,
}

/// The cost of a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnCost {
    /// The agent reported a cost.
    Reported {
        /// The amount.
        usd: UsdMicros,
        /// What the amount means.
        basis: CostBasis,
    },
    /// The agent process was stopped before it reported a cost.
    Lost,
    /// The agent does not report cost, for example on a subscription.
    NotReported,
}

/// What a reported cost means.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CostBasis {
    /// What the user is billed.
    Billed,
    /// What the turn would cost at API prices; the user pays a subscription instead.
    ApiPrices,
}

/// `session.limits_observed`: the agent reported its usage limits.
///
/// No projection reads it yet. The latest reading per agent will be cached outside the
/// projections, because only the newest one matters; the events keep the history.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitsObserved {
    /// The reading.
    pub reading: LimitsReading,
}

/// A reading of an agent's usage limits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LimitsReading {
    /// Rolling windows with a share used each.
    Windows(Vec<LimitWindow>),
    /// A spend total, for agents that report money instead of windows.
    Spend {
        /// Spent so far.
        total: UsdMicros,
    },
    /// The agent reported limits in a form not understood.
    Unknown,
}

/// One usage window of an agent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitWindow {
    /// Which window.
    pub kind: LimitWindowKind,
    /// Share used, in percent, when reported.
    pub used_pct: Option<u8>,
    /// When the window resets, when reported.
    pub resets_at: Option<Timestamp>,
    /// Whether requests are still allowed.
    pub status: LimitStatus,
}

/// Which usage window a reading is for.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LimitWindowKind {
    /// The short session window, such as five hours.
    Session,
    /// The week.
    Week,
    /// Another window, by the agent's name for it.
    Other(String),
}

/// Whether an agent still accepts requests in a window.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LimitStatus {
    /// Allowed.
    Allowed,
    /// Allowed, but close to the limit.
    Warning,
    /// Refused until the window resets.
    Rejected,
}

/// `session.compacted`: the conversation was compacted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCompacted {
    /// Context tokens before.
    pub before: u64,
    /// Context tokens after.
    pub after: u64,
}

/// `session.turn_ended`: the agent stopped working on a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnEnded {
    /// The turn.
    pub turn: TurnIdx,
    /// Why it ended.
    pub reason: TurnEndReason,
    /// How long it ran, from the host's monotonic clock.
    pub duration_ms: u64,
}

/// Why a turn ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TurnEndReason {
    /// The agent finished.
    Completed,
    /// The user stopped it.
    Interrupted,
    /// It was a compaction turn.
    Compaction,
    /// The agent hit its own turn limit.
    MaxTurns,
    /// It failed with an error.
    Failed,
}

impl TurnEndReason {
    /// The value of the `end_reason` column of `turns`.
    #[must_use]
    pub const fn tag(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::Compaction => "compaction",
            Self::MaxTurns => "max_turns",
            Self::Failed => "failed",
        }
    }
}

/// `session.suspended`: the agent process was stopped by a shutdown; the next input resumes it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSuspended {}

/// `session.lost`: the agent process died, or the daemon restarted while it was active.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionLost {}

/// `session.ended`: the session is over for good.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionEnded {}

// ---- needs_you.* -------------------------------------------------------------------------

/// `needs_you.raised`: something waits on the user. The item's id is the id of its
/// [`Aggregate::NeedsYou`](crate::Aggregate::NeedsYou).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NeedsYouRaised {
    /// Where the item shows in a session's transcript; `None` for an item no session
    /// raised, such as one about a lost host.
    pub place: Option<ItemPlace>,
    /// What it belongs to.
    pub owner: NeedsYouOwner,
    /// Who asks, as shown to the user.
    pub asker: String,
    /// What is asked.
    pub kind: NeedsYouKind,
}

/// The place of a needs-you item in a session's transcript.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemPlace {
    /// The session that raised the item.
    ///
    /// Its host is relative to the daemon that wrote the event, like every host id in a
    /// payload: [`HostId::LOCAL`] means the event's origin host, so a host names its own
    /// sessions with `0` and home's projector reads them as the envelope's host. Home names
    /// a remote host's session by that host's id.
    pub session: SessionRef,
    /// The turn that asked.
    pub turn: TurnIdx,
    /// The item's index in the session's transcript, taken from the same sequence as the
    /// session's other items.
    pub item: ItemIdx,
}

/// `needs_you.answered`: the user, or a rule, answered the item.
///
/// A password answer is recorded with its scope and no value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NeedsYouAnswered {
    /// Who answered.
    pub by: Answerer,
    /// The answer, as recorded.
    pub answer: RecordedAnswer,
}

/// `needs_you.voided`: the item no longer needs an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NeedsYouVoided {
    /// Why.
    pub reason: VoidReason,
}

// ---- settings.* --------------------------------------------------------------------------

/// `settings.changed`: one setting got a new value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettingsChanged {
    /// The setting and its new value.
    pub setting: Setting,
}

/// A setting with its value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Setting {
    /// Agent, model, effort and mode a new chat starts with.
    NewChatDefaults(SessionConfig),
}

impl Setting {
    /// Which setting this is.
    #[must_use]
    pub const fn key(&self) -> SettingKey {
        match self {
            Self::NewChatDefaults(_) => SettingKey::NewChatDefaults,
        }
    }
}

/// The name of a setting, without its value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SettingKey {
    /// [`Setting::NewChatDefaults`].
    NewChatDefaults,
}

impl SettingKey {
    /// The value of the `key` column of `settings`. Part of the file format.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::NewChatDefaults => "new_chat.defaults",
        }
    }
}

// ---- blobs -------------------------------------------------------------------------------

/// Adds the blobs a message refers to.
pub(crate) fn message_blobs(message: &Message, out: &mut Vec<BlobRef>) {
    for part in &message.parts {
        match part {
            MessagePart::Image { blob, .. } => out.push(*blob),
            MessagePart::Annotation(annotation) => out.push(annotation.crop),
            MessagePart::Text { .. } | MessagePart::File { .. } | MessagePart::Skill { .. } => {}
        }
    }
}

/// Adds the blobs an item refers to.
pub(crate) fn item_blobs(content: &ItemContent, out: &mut Vec<BlobRef>) {
    match content {
        ItemContent::User { message, .. } => message_blobs(message, out),
        ItemContent::ToolCall(call) => {
            if let Some(full) = call.output.as_ref().and_then(|output| output.full) {
                out.push(full);
            }
        }
        ItemContent::Assistant { .. }
        | ItemContent::Thinking { .. }
        | ItemContent::Marker(_)
        | ItemContent::Error { .. } => {}
    }
}
