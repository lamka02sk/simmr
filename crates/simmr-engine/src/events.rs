//! Driver events: what each [`DriverEvent`] becomes in the journal and on the live path.
//!
//! [`row_for_event`] matches every variant without a wildcard, so a new event does not
//! compile without a row. The engine handles the events of one session in order, each
//! as one input: one commit, then its live deltas, then its driver calls.
//!
//! # Indices
//!
//! - **Turns** are numbered from 0 per session and keep counting across resumes.
//! - **Items** are numbered from 0 per session, in the order they *start*: a text block at
//!   its first delta, a tool call at `ToolCallStarted`, a user message when it is
//!   accepted, a needs-you item when it is raised. The completed item keeps its index, so
//!   the client replaces the streaming row in place. Within a daemon's lifetime the indices
//!   journaled are dense: an item still open when its turn or session ends is journaled
//!   with what it has. After a crash the next index is one past the highest journaled
//!   one, so an index that only ever streamed goes to the next item: only live
//!   subscribers saw it, and every client subscribes again after a restart.
//! - **Item keys** ([`ItemKey`](simmr_driver::ItemKey)) map to indices in memory, per
//!   session process.
//!
//! # Actors
//!
//! Events caused by the agent's own output have [`Actor::Agent`](simmr_store::Actor::Agent);
//! turn bookkeeping, usage, markers and recovery have [`Actor::Engine`](simmr_store::Actor::Engine);
//! a rule's answer has [`Actor::Rule`](simmr_store::Actor::Rule).
//!
//! # Event table
//!
//! | Event | Journal | Live | Driver call |
//! | --- | --- | --- | --- |
//! | `NativeSessionAssigned` | nothing yet (needs a `session.native_assigned` kind for forks) | – | – |
//! | `TurnStarted` | `session.turn_started`; `session.item_completed` (user, not whisper) per input it names that is not journaled yet | – | – |
//! | `InputFolded` | `session.item_completed` (user, whisper) | – | – |
//! | `TextDelta` | – | `ItemAppended` (streaming) for a new block, else `TextDelta` | – |
//! | `ThinkingDelta` | – | `ItemAppended` (streaming) for a new block, else `ThinkingDelta` | – |
//! | `ToolOutputDelta` | – | `TextDelta` on the tool call's item: output so far | – |
//! | `ItemCompleted` | `session.item_completed` (assistant or thinking) | – | – |
//! | `ToolCallStarted` | – | `ItemAppended` (streaming tool call, no subject yet) | – |
//! | `ToolCallInput` | `session.item_completed` (tool call with title and subject) | – | – |
//! | `ToolCallProgress` | – | – (activity lines come with a later protocol) | – |
//! | `ToolCallFinished` | `session.item_updated` (outcome, output cut to 16 KiB); the tool call first if not journaled yet | – | – |
//! | `PermissionRequested` | `needs_you.raised` (permission); with a matching rule also `needs_you.answered` by the rule | – | `respond(Allow)` when a rule matched |
//! | `QuestionAsked` | `needs_you.raised` (question) | – | – |
//! | `PlanReady` | `needs_you.raised` (plan) | – | – |
//! | `RequestCancelled` | `needs_you.voided { Withdrawn }` when the item is open; nothing when answered | – | – |
//! | `PermissionAutoDenied` | the tool call with outcome `Denied` (completed or updated) | – | – |
//! | `ContextUpdated` | – (kept, journaled with the turn's usage) | – | – |
//! | `LimitsObserved` | `session.limits_observed` | – | – |
//! | `ConfigChanged` | `session.config_changed` when it differs from the config in effect | – | – |
//! | `Compacting` | – | – | – |
//! | `Compacted` | `session.compacted`, `session.item_completed` (marker) | – | – |
//! | `TurnEnded` | open items journaled, open needs-you voided, `session.usage_recorded`, `session.turn_ended` | – | `configure` for a waiting change; `send` for held inputs |
//! | `Notice` | – | – | – |
//! | `Error` | `session.item_completed` (error) | Agents entry for `NotSignedIn` | – |
//! | `SessionEnded` | open turn ended failed, open needs-you voided (`SessionLost`), `session.lost`; nothing after the engine stopped the session itself | – | – |
//!
//! # Coalescing streaming text
//!
//! An agent can send a text delta per token. The engine merges consecutive `TextDelta`s
//! (and `ThinkingDelta`s) of one item and publishes at most one delta per item every
//! [`TEXT_DELTA_INTERVAL`](crate::TEXT_DELTA_INTERVAL) (33 ms). The first delta of a new
//! block is published at once as `ItemAppended`, so the row appears without delay. Before
//! any commit that touches a session (an item's completion, a needs-you item, a turn's
//! end), the engine publishes whatever is pending for that session, so a delta never
//! follows the commit that completes its item. The [`LiveView`](crate::LiveView) is
//! changed when the merged delta is published, not when each piece arrives.
//!
//! # A session actor that goes away
//!
//! When a session's actor task ends without having forwarded `SessionEnded` (it panicked,
//! or the driver's event channel closed first), the engine handles it as `SessionEnded`
//! with an unknown exit (no code, no signal), by the row below.
//!
//! # Sequences worth spelling out
//!
//! **Input folding.** A message sent during a turn of an agent with
//! [`BusyInput::Fold`](simmr_driver::BusyInput::Fold) is sent at once and shown from the
//! overlay. `InputFolded` journals it as a whisper item of the running turn; the turn's
//! `TurnEnded` lists both inputs. With `Queue` the driver holds it and a later `TurnStarted`
//! names it; with `Reject` the engine holds it and sends it after `TurnEnded`.
//!
//! **Permission, allowed always.** `PermissionRequested` → `needs_you.raised`; the answer
//! `AllowAlways` → `needs_you.answered` and a rule; a later identical request →
//! `needs_you.raised` + `needs_you.answered` (by the rule) in one commit, and `respond(Allow)`.
//!
//! **Interrupt.** The user's interrupt journals a marker; the agent withdraws open requests
//! (`RequestCancelled` → voided), a running tool ends `StoppedDuringRun`, one waiting for
//! permission `StoppedBeforeRun`, then `TurnEnded { Interrupted(User) }`. An answer that
//! arrives after the withdrawal gets `Conflict` and is never sent.
//!
//! **Process exit mid-turn.** `Error(ProcessExited)` → an error item naming how the process
//! ended (never its stderr; agent text in other errors is cut to 2 KiB); `TurnEnded { Failed }` → usage with cost `Lost` when the agent
//! reported none, turn failed; `SessionEnded` → open items voided, `session.lost`. The next
//! message resumes the session.
//!
//! **Per-turn cost.** Drivers report each turn's own tokens and cost; the engine records
//! them as they are, with the context reading last seen in the turn, and the projections
//! sum them. The engine never adds up cumulative figures.

use simmr_driver::DriverEvent;
use simmr_store::EventKind;

use crate::requests::DriverCall;

/// A live (unjournaled) delta an event produces.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LiveKind {
    /// [`TranscriptDelta::ItemAppended`](simmr_proto::TranscriptDelta::ItemAppended) of an
    /// item still streaming.
    ItemAppended,
    /// [`TranscriptDelta::TextDelta`](simmr_proto::TranscriptDelta::TextDelta).
    TextDelta,
    /// [`TranscriptDelta::ThinkingDelta`](simmr_proto::TranscriptDelta::ThinkingDelta).
    ThinkingDelta,
    /// [`AgentsDelta::AgentUpserted`](simmr_proto::AgentsDelta::AgentUpserted).
    AgentUpserted,
}

/// One row of the event table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventRow {
    /// The variant's name.
    pub event: &'static str,
    /// Events journaled for it, in one commit, in this order; some only in some states, as
    /// `rule` says.
    pub journal: &'static [EventKind],
    /// Live deltas it produces.
    pub live: &'static [LiveKind],
    /// Driver calls it leads to.
    pub calls: &'static [DriverCall],
    /// The rule in words.
    pub rule: &'static str,
}

/// `NativeSessionAssigned`.
pub const NATIVE_SESSION_ASSIGNED: EventRow = EventRow {
    event: "NativeSessionAssigned",
    journal: &[],
    live: &[],
    calls: &[],
    rule: "Only forks produce it, and chats do not fork yet. Keep the id in memory and log at \
           debug. Side chats need a session.native_assigned kind to journal it.",
};

/// `TurnStarted`.
pub const TURN_STARTED: EventRow = EventRow {
    event: "TurnStarted",
    journal: &[EventKind::TurnStarted, EventKind::ItemCompleted],
    live: &[],
    calls: &[],
    rule: "Journal session.turn_started with the next turn index (actor: engine). For each \
           input it names that the engine sent and has not journaled yet, journal its user \
           item with the index reserved at acceptance, whisper false, and remove it from the \
           overlay. Input ids the engine never sent are ignored (logged at debug). A \
           TurnStarted while a turn is open ends the open one as failed first.",
};

/// `InputFolded`.
pub const INPUT_FOLDED: EventRow = EventRow {
    event: "InputFolded",
    journal: &[EventKind::ItemCompleted],
    live: &[],
    calls: &[],
    rule: "Journal the input's user item in the running turn with whisper true and remove it \
           from the overlay. An input already journaled is ignored.",
};

/// `TextDelta`.
pub const TEXT_DELTA: EventRow = EventRow {
    event: "TextDelta",
    journal: &[],
    live: &[LiveKind::ItemAppended, LiveKind::TextDelta],
    calls: &[],
    rule: "For a block not seen before, reserve the next item index and add a streaming \
           assistant item to the overlay (ItemAppended, at once); otherwise merge into the \
           item's pending text, published as one TextDelta at most every 33 ms and before \
           any commit touching the session. A subagent's text (parent set) is shown like \
           any other.",
};

/// `ThinkingDelta`.
pub const THINKING_DELTA: EventRow = EventRow {
    event: "ThinkingDelta",
    journal: &[],
    live: &[LiveKind::ItemAppended, LiveKind::ThinkingDelta],
    calls: &[],
    rule: "As TextDelta, merged and published the same way, with a streaming thinking item \
           and ThinkingDelta carrying the text and the latest token estimate.",
};

/// `ToolOutputDelta`.
pub const TOOL_OUTPUT_DELTA: EventRow = EventRow {
    event: "ToolOutputDelta",
    journal: &[],
    live: &[LiveKind::TextDelta],
    calls: &[],
    rule: "Append to the tool call's output in the overlay and send TextDelta on the tool \
           call's index (on a tool-call item, TextDelta means output), merged as for \
           TextDelta. The overlay keeps at most 16 KiB of it, as the journal does. Claude \
           Code sends none.",
};

/// `ItemCompleted`.
pub const ITEM_COMPLETED: EventRow = EventRow {
    event: "ItemCompleted",
    journal: &[EventKind::ItemCompleted],
    live: &[],
    calls: &[],
    rule: "Journal session.item_completed with the block's reserved index (or the next one \
           if it never streamed) and its whole content (convert::block_content), actor \
           agent; then remove it from the overlay.",
};

/// `ToolCallStarted`.
pub const TOOL_CALL_STARTED: EventRow = EventRow {
    event: "ToolCallStarted",
    journal: &[],
    live: &[LiveKind::ItemAppended],
    calls: &[],
    rule: "Reserve the next index; show a streaming tool call (kind, name, title = name, no \
           subject) in the overlay. It is journaled when its input arrives, or earlier when \
           a request or its end needs it.",
};

/// `ToolCallInput`.
pub const TOOL_CALL_INPUT: EventRow = EventRow {
    event: "ToolCallInput",
    journal: &[EventKind::ItemCompleted],
    live: &[],
    calls: &[],
    rule: "Journal the tool call with its title and subject (the raw input is not journaled) \
           and remove it from the overlay. A second input for a journaled call becomes \
           session.item_updated.",
};

/// `ToolCallProgress`.
pub const TOOL_CALL_PROGRESS: EventRow = EventRow {
    event: "ToolCallProgress",
    journal: &[],
    live: &[],
    calls: &[],
    rule: "Nothing yet: the protocol has no activity line. Keep the elapsed time in memory.",
};

/// `ToolCallFinished`.
pub const TOOL_CALL_FINISHED: EventRow = EventRow {
    event: "ToolCallFinished",
    journal: &[EventKind::ItemCompleted, EventKind::ItemUpdated],
    live: &[],
    calls: &[],
    rule: "Journal the call first if it is not (item_completed), then session.item_updated \
           with the outcome and the output (convert::tool_output). Stopped outcomes come from \
           interrupts.",
};

/// `PermissionRequested`.
pub const PERMISSION_REQUESTED: EventRow = EventRow {
    event: "PermissionRequested",
    journal: &[
        EventKind::ItemCompleted,
        EventKind::NeedsYouRaised,
        EventKind::NeedsYouAnswered,
    ],
    live: &[],
    calls: &[DriverCall::Respond],
    rule: "Journal the tool call first if it is not. Raise a permission item: new \
           NeedsYouId, place = (session, current turn, next index), owner = the chat, asker \
           = the configured asker, kind = Permission { tool, subject, reason, host name }, \
           actor agent. Remember the agent's request id. If a rule of the chat matches \
           (permission::RuleSet::find), add needs_you.answered { Rule, AllowOnce } with \
           actor Rule { created_by } in the same commit and respond Allow.",
};

/// `QuestionAsked`.
pub const QUESTION_ASKED: EventRow = EventRow {
    event: "QuestionAsked",
    journal: &[EventKind::NeedsYouRaised],
    live: &[],
    calls: &[],
    rule: "Raise a question item as for a permission, kind Question { questions }. Rules \
           never answer questions.",
};

/// `PlanReady`.
pub const PLAN_READY: EventRow = EventRow {
    event: "PlanReady",
    journal: &[EventKind::NeedsYouRaised],
    live: &[],
    calls: &[],
    rule: "Raise a plan item, kind Plan { plan }. The plan text is the agent's; the file the \
           agent may have written is not read.",
};

/// `RequestCancelled`.
pub const REQUEST_CANCELLED: EventRow = EventRow {
    event: "RequestCancelled",
    journal: &[EventKind::NeedsYouVoided],
    live: &[],
    calls: &[],
    rule: "Void the item (Withdrawn, actor agent) when it is still open. When it was answered \
           first, nothing: the answer stands in the journal. Forget the request id either way.",
};

/// `PermissionAutoDenied`.
pub const PERMISSION_AUTO_DENIED: EventRow = EventRow {
    event: "PermissionAutoDenied",
    journal: &[EventKind::ItemCompleted, EventKind::ItemUpdated],
    live: &[],
    calls: &[],
    rule: "Mark the tool call Denied with the agent's reason as its output: journaled as a \
           completed tool call if it is not yet, else updated. Nobody was asked, so no item \
           is raised.",
};

/// `ContextUpdated`.
pub const CONTEXT_UPDATED: EventRow = EventRow {
    event: "ContextUpdated",
    journal: &[],
    live: &[],
    calls: &[],
    rule: "Keep the latest reading for the session; it is journaled with the turn's \
           session.usage_recorded.",
};

/// `LimitsObserved`.
pub const LIMITS_OBSERVED: EventRow = EventRow {
    event: "LimitsObserved",
    journal: &[EventKind::LimitsObserved],
    live: &[],
    calls: &[],
    rule: "Journal session.limits_observed (convert::limits_of), actor engine.",
};

/// `ConfigChanged`.
pub const CONFIG_CHANGED: EventRow = EventRow {
    event: "ConfigChanged",
    journal: &[EventKind::SessionConfigChanged],
    live: &[],
    calls: &[],
    rule: "Merge the given fields into the session's config in effect; when it differs, \
           journal session.config_changed with the whole config, actor agent. This is how a \
           plan approval's mode change and the agent's model resolution are recorded.",
};

/// `Compacting`.
pub const COMPACTING: EventRow = EventRow {
    event: "Compacting",
    journal: &[],
    live: &[],
    calls: &[],
    rule: "Nothing: the chat already shows Working for the compaction's turn.",
};

/// `Compacted`.
pub const COMPACTED: EventRow = EventRow {
    event: "Compacted",
    journal: &[EventKind::SessionCompacted, EventKind::ItemCompleted],
    live: &[],
    calls: &[],
    rule: "Journal session.compacted { before, after } and a Compacted marker item, actor \
           engine, whether the user or the agent asked for it.",
};

/// `TurnEnded`.
pub const TURN_ENDED: EventRow = EventRow {
    event: "TurnEnded",
    journal: &[
        EventKind::ItemCompleted,
        EventKind::NeedsYouVoided,
        EventKind::UsageRecorded,
        EventKind::TurnEnded,
    ],
    live: &[],
    calls: &[DriverCall::Configure, DriverCall::Send],
    rule: "In one commit: journal items still open with what they have (streaming text, tool \
           calls without input, user inputs the turn names that are not journaled), void \
           needs-you items still open in this turn (Withdrawn), then \
           session.usage_recorded { usage, cost: convert::cost_of, context: latest } and \
           session.turn_ended { reason: convert::turn_end_reason, duration }. Then apply a \
           configuration that waited for the turn's end, then send inputs the engine held.",
};

/// `Notice`.
pub const NOTICE: EventRow = EventRow {
    event: "Notice",
    journal: &[],
    live: &[],
    calls: &[],
    rule: "Not journaled. NewerThanTested is already in the Agents view; ApiRetry and the \
           rest are logged at debug by kind, without their text.",
};

/// `Error`.
pub const ERROR: EventRow = EventRow {
    event: "Error",
    journal: &[EventKind::ItemCompleted],
    live: &[LiveKind::AgentUpserted],
    calls: &[],
    rule: "Journal an error item with convert::safe_error_message, actor agent. NotSignedIn \
           also turns the agent's entry SignedOut. The turn's end follows as TurnEnded { \
           Failed }.",
};

/// `SessionEnded`.
pub const SESSION_ENDED: EventRow = EventRow {
    event: "SessionEnded",
    journal: &[
        EventKind::ItemCompleted,
        EventKind::UsageRecorded,
        EventKind::TurnEnded,
        EventKind::NeedsYouVoided,
        EventKind::SessionLost,
    ],
    live: &[],
    calls: &[],
    rule: "Only for a session that ended on its own: close what is open (items as at \
           TurnEnded, a turn still open as failed with cost Lost, needs-you items voided \
           with SessionLost) and journal session.lost. Drop the actor. The next message \
           resumes the session. After the engine stopped the session itself (shutdown, \
           archive) the journal already holds its end, and this event, like every later \
           event of the session, is ignored. An actor that ends without this event is \
           handled as this event with an unknown exit.",
};

/// Every row, in the order of [`DriverEvent`]'s variants.
pub const ROWS: &[&EventRow] = &[
    &NATIVE_SESSION_ASSIGNED,
    &TURN_STARTED,
    &INPUT_FOLDED,
    &TEXT_DELTA,
    &THINKING_DELTA,
    &TOOL_OUTPUT_DELTA,
    &ITEM_COMPLETED,
    &TOOL_CALL_STARTED,
    &TOOL_CALL_INPUT,
    &TOOL_CALL_PROGRESS,
    &TOOL_CALL_FINISHED,
    &PERMISSION_REQUESTED,
    &QUESTION_ASKED,
    &PLAN_READY,
    &REQUEST_CANCELLED,
    &PERMISSION_AUTO_DENIED,
    &CONTEXT_UPDATED,
    &LIMITS_OBSERVED,
    &CONFIG_CHANGED,
    &COMPACTING,
    &COMPACTED,
    &TURN_ENDED,
    &NOTICE,
    &ERROR,
    &SESSION_ENDED,
];

/// The row of a driver event.
#[must_use]
pub const fn row_for_event(event: &DriverEvent) -> &'static EventRow {
    match event {
        DriverEvent::NativeSessionAssigned { .. } => &NATIVE_SESSION_ASSIGNED,
        DriverEvent::TurnStarted { .. } => &TURN_STARTED,
        DriverEvent::InputFolded { .. } => &INPUT_FOLDED,
        DriverEvent::TextDelta { .. } => &TEXT_DELTA,
        DriverEvent::ThinkingDelta { .. } => &THINKING_DELTA,
        DriverEvent::ToolOutputDelta { .. } => &TOOL_OUTPUT_DELTA,
        DriverEvent::ItemCompleted { .. } => &ITEM_COMPLETED,
        DriverEvent::ToolCallStarted { .. } => &TOOL_CALL_STARTED,
        DriverEvent::ToolCallInput { .. } => &TOOL_CALL_INPUT,
        DriverEvent::ToolCallProgress { .. } => &TOOL_CALL_PROGRESS,
        DriverEvent::ToolCallFinished { .. } => &TOOL_CALL_FINISHED,
        DriverEvent::PermissionRequested { .. } => &PERMISSION_REQUESTED,
        DriverEvent::QuestionAsked { .. } => &QUESTION_ASKED,
        DriverEvent::PlanReady { .. } => &PLAN_READY,
        DriverEvent::RequestCancelled { .. } => &REQUEST_CANCELLED,
        DriverEvent::PermissionAutoDenied { .. } => &PERMISSION_AUTO_DENIED,
        DriverEvent::ContextUpdated { .. } => &CONTEXT_UPDATED,
        DriverEvent::LimitsObserved { .. } => &LIMITS_OBSERVED,
        DriverEvent::ConfigChanged { .. } => &CONFIG_CHANGED,
        DriverEvent::Compacting => &COMPACTING,
        DriverEvent::Compacted { .. } => &COMPACTED,
        DriverEvent::TurnEnded { .. } => &TURN_ENDED,
        DriverEvent::Notice { .. } => &NOTICE,
        DriverEvent::Error(_) => &ERROR,
        DriverEvent::SessionEnded { .. } => &SESSION_ENDED,
    }
}

#[cfg(test)]
mod tests {
    use simmr_driver::{
        AgentError, AgentRequestId, BlockBody, CompactTrigger, ExitInfo, InputId, ItemKey,
        LimitsReading, NativeSessionId, NoticeKind, ToolResult, TurnCost, TurnEnd,
    };
    use simmr_proto::{ContextUse, ToolKind, ToolOutcome, Usage};
    use uuid::Uuid;

    use super::*;

    /// One event of every variant. Adding a variant breaks [`row_for_event`] first; this
    /// list keeps the name check below honest.
    fn every_event() -> Vec<DriverEvent> {
        let item = || ItemKey::Tool("t1".to_owned());
        let req = || AgentRequestId::new("r1");
        let input = InputId::from_uuid(Uuid::nil());
        vec![
            DriverEvent::NativeSessionAssigned {
                native: NativeSessionId::new("n"),
            },
            DriverEvent::TurnStarted {
                inputs: vec![input],
            },
            DriverEvent::InputFolded { input },
            DriverEvent::TextDelta {
                item: item(),
                text: String::new(),
                parent: None,
            },
            DriverEvent::ThinkingDelta {
                item: item(),
                text: None,
                estimated_tokens: None,
                parent: None,
            },
            DriverEvent::ToolOutputDelta {
                item: item(),
                text: String::new(),
            },
            DriverEvent::ItemCompleted {
                item: item(),
                body: BlockBody::Text {
                    text: String::new(),
                },
                parent: None,
            },
            DriverEvent::ToolCallStarted {
                item: item(),
                tool: ToolKind::Run,
                name: "Bash".to_owned(),
                mcp_server: None,
                parent: None,
            },
            DriverEvent::ToolCallInput {
                item: item(),
                input: serde_json::json!({}),
                title: String::new(),
                subject: None,
            },
            DriverEvent::ToolCallProgress {
                item: item(),
                elapsed_ms: 0,
            },
            DriverEvent::ToolCallFinished {
                item: item(),
                outcome: ToolOutcome::Ok,
                output: ToolResult {
                    text: String::new(),
                    structured: None,
                },
            },
            DriverEvent::PermissionRequested {
                req: req(),
                item: item(),
                tool: ToolKind::Run,
                subject: String::new(),
                reason: None,
                blocked_path: None,
            },
            DriverEvent::QuestionAsked {
                req: req(),
                item: item(),
                questions: Vec::new(),
            },
            DriverEvent::PlanReady {
                req: req(),
                item: item(),
                plan: String::new(),
            },
            DriverEvent::RequestCancelled { req: req() },
            DriverEvent::PermissionAutoDenied {
                item: item(),
                tool: "Bash".to_owned(),
                reason: String::new(),
            },
            DriverEvent::ContextUpdated {
                context: ContextUse { used: 0, window: 1 },
            },
            DriverEvent::LimitsObserved {
                limits: LimitsReading::Unknown,
            },
            DriverEvent::ConfigChanged {
                model: None,
                effort: None,
                mode: None,
            },
            DriverEvent::Compacting,
            DriverEvent::Compacted {
                trigger: CompactTrigger::Manual,
                before: 2,
                after: 1,
            },
            DriverEvent::TurnEnded {
                inputs: vec![input],
                reason: TurnEnd::Completed,
                usage: Usage::default(),
                cost: TurnCost::None,
                duration_ms: 0,
            },
            DriverEvent::Notice {
                kind: NoticeKind::Other,
                text: String::new(),
            },
            DriverEvent::Error(AgentError::Overloaded),
            DriverEvent::SessionEnded {
                exit: ExitInfo::default(),
            },
        ]
    }

    /// The variant's name as serde writes it: the key of its externally tagged form.
    fn variant_name(event: &DriverEvent) -> String {
        match serde_json::to_value(event).unwrap() {
            serde_json::Value::String(name) => name,
            serde_json::Value::Object(map) => map.keys().next().unwrap().clone(),
            other => panic!("unexpected form {other}"),
        }
    }

    #[test]
    fn every_driver_event_has_a_row_under_its_own_name() {
        let events = every_event();
        assert_eq!(events.len(), ROWS.len());
        for (event, listed) in events.iter().zip(ROWS) {
            let row = row_for_event(event);
            assert_eq!(row.event, variant_name(event));
            assert_eq!(&row, listed, "ROWS follows the order of the variants");
        }
    }

    #[test]
    fn deltas_are_never_journaled() {
        for row in [
            &TEXT_DELTA,
            &THINKING_DELTA,
            &TOOL_OUTPUT_DELTA,
            &TOOL_CALL_PROGRESS,
        ] {
            assert!(row.journal.is_empty(), "{}", row.event);
        }
    }

    #[test]
    fn only_rules_answer_the_agent_from_an_event() {
        let answering: Vec<_> = ROWS
            .iter()
            .filter(|row| row.calls.contains(&DriverCall::Respond))
            .map(|row| row.event)
            .collect();
        assert_eq!(answering, ["PermissionRequested"]);
    }
}
