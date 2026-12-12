//! A small, hand-written journal for tests: one chat with one session, through every event
//! kind, in an order the engine could produce.

use std::collections::HashMap;

use simmr_proto::{
    AgentKind, Answerer, BlobRef, ChatId, CommandId, ContextUse, Effort, EventId, HostId, ItemIdx,
    Marker, Message, MessagePart, ModelId, NeedsYouId, NeedsYouKind, NeedsYouOwner,
    PermissionDecision, PermissionMode, PlanDecision, Question, QuestionOption, RecordedAnswer,
    RuleMatcher, SessionConfig, SessionId, SessionRef, Sha256Digest, Timestamp, ToolCall, ToolKind,
    ToolOutcome, ToolOutput, TurnIdx, Usage, UsdMicros, VoidReason,
};
use uuid::Uuid;

use crate::actor::{Actor, DeviceRef};
use crate::aggregate::{AggSeq, Aggregate};
use crate::envelope::NewEvent;
use crate::event::Event;
use crate::payload::{
    ChatArchived, ChatConfigSet, ChatCreated, ChatRenamed, CostBasis, ItemCompleted, ItemContent,
    ItemPlace, ItemUpdated, LimitStatus, LimitWindow, LimitWindowKind, LimitsObserved,
    LimitsReading, MessageSent, NeedsYouAnswered, NeedsYouRaised, NeedsYouVoided, SessionAttached,
    SessionCompacted, SessionConfigChanged, SessionEnded, SessionLost, SessionOwner,
    SessionResumed, SessionStarted, SessionSuspended, Setting, SettingsChanged, TurnCost,
    TurnEndReason, TurnEnded, TurnStarted, UsageRecorded,
};

/// The chat of [`chat_sequence`].
pub(crate) const CHAT: ChatId =
    ChatId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_c4a7));
/// The session of [`chat_sequence`].
pub(crate) const SESSION: SessionId =
    SessionId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_5e55));
/// How many `blob_refs` rows [`chat_sequence`] creates: the image in the sent message, the
/// same image in the session's user item, and the full output of the tool call.
pub(crate) const BLOB_REFS_IN_CHAT_SEQUENCE: i64 = 3;

/// The payloads of [`chat_sequence`], which include every event kind.
pub(crate) fn all_kinds() -> Vec<Event> {
    chat_sequence().into_iter().map(|new| new.event).collect()
}

/// A store with [`chat_sequence`] appended in small commits, shared by tests that read the
/// projections or rebuild them.
pub(crate) fn seeded_store() -> (tempfile::TempDir, crate::Store) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = crate::Store::open(&dir.path().join("simmr.db")).unwrap();
    for chunk in chat_sequence().chunks(3) {
        store
            .append(&crate::Commit {
                events: chunk.to_vec(),
                applied: None,
            })
            .unwrap();
    }
    (dir, store)
}

/// Builds events with dense aggregate versions, rising times and fixed ids.
struct Journal {
    events: Vec<NewEvent>,
    seqs: HashMap<Aggregate, u32>,
}

impl Journal {
    fn push(&mut self, aggregate: Aggregate, actor: Actor, event: impl Into<Event>) {
        let seq = self.seqs.entry(aggregate).or_insert(0);
        *seq += 1;
        let n = u128::try_from(self.events.len()).unwrap() + 1;
        let user = matches!(actor, Actor::User { .. });
        self.events.push(NewEvent {
            event_id: EventId::from_uuid(Uuid::from_u128(
                0x0193_0000_0000_7000_8000_0001_0000_0000 + n,
            )),
            at: Timestamp::new(1_765_000_000_000 + i64::try_from(n).unwrap() * 1_000),
            aggregate,
            agg_seq: AggSeq::new(*seq),
            actor,
            cause: user.then(|| {
                CommandId::from_uuid(Uuid::from_u128(
                    0x0193_0000_0000_7000_8000_0002_0000_0000 + n,
                ))
            }),
            event: event.into(),
        });
    }
}

fn config(effort: Effort) -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId("example-model".to_owned()),
        effort: Some(effort),
        mode: PermissionMode::AskFirst,
    }
}

fn image() -> BlobRef {
    BlobRef {
        hash: Sha256Digest::from_bytes([0x1a; 32]),
        size: 48_213,
    }
}

fn message() -> Message {
    Message {
        parts: vec![
            MessagePart::Text {
                text: "The VAT total is off by a cent here:".to_owned(),
            },
            MessagePart::Image {
                blob: image(),
                mime: "image/png".to_owned(),
                name: Some("invoice.png".to_owned()),
            },
            MessagePart::Text {
                text: "Can you find out why?".to_owned(),
            },
        ],
    }
}

fn tool_call(finished: bool) -> ToolCall {
    ToolCall {
        tool: ToolKind::Run,
        name: "Bash".to_owned(),
        title: "cargo test".to_owned(),
        subject: Some("cargo test".to_owned()),
        outcome: finished.then_some(ToolOutcome::Ok),
        output: finished.then(|| ToolOutput {
            text: "test result: ok. 42 passed".to_owned(),
            truncated: true,
            full: Some(BlobRef {
                hash: Sha256Digest::from_bytes([0x2b; 32]),
                size: 90_000,
            }),
        }),
    }
}

/// One chat through every event kind: created, a message with an image between two
/// sentences, a session with two turns, a permission answered with "allow always", a
/// question withdrawn, a plan approved, an approval that belongs to no transcript item,
/// compaction, suspend, resume, loss, end, archive.
pub(crate) fn chat_sequence() -> Vec<NewEvent> {
    let desktop = Actor::User {
        device: DeviceRef::Desktop,
    };
    let agent = Actor::Agent { session: SESSION };
    let chat = Aggregate::Chat(CHAT);
    let session = Aggregate::Session(SESSION);
    let turn0 = TurnIdx::new(0);
    let turn1 = TurnIdx::new(1);
    let ask_cargo = NeedsYouId::from_uuid(Uuid::from_u128(1));
    let ask_rounding = NeedsYouId::from_uuid(Uuid::from_u128(2));
    let ask_plan = NeedsYouId::from_uuid(Uuid::from_u128(3));
    let ask_approval = NeedsYouId::from_uuid(Uuid::from_u128(4));
    let owner = NeedsYouOwner::Chat(CHAT);

    let mut j = Journal {
        events: Vec::new(),
        seqs: HashMap::new(),
    };
    j.push(
        Aggregate::Settings,
        desktop,
        SettingsChanged {
            setting: Setting::NewChatDefaults(config(Effort::Medium)),
        },
    );
    j.push(
        chat,
        desktop,
        ChatCreated {
            title: "New chat".to_owned(),
            host: HostId::LOCAL,
            config: config(Effort::Medium),
        },
    );
    j.push(chat, desktop, MessageSent { message: message() });
    j.push(
        session,
        Actor::Engine,
        SessionStarted {
            owner: SessionOwner::Chat(CHAT),
            config: config(Effort::Medium),
            native_id: Some("5d1c9a52-0000-4000-8000-000000000001".to_owned()),
        },
    );
    j.push(
        chat,
        Actor::Engine,
        SessionAttached {
            session: SessionRef::new(HostId::LOCAL, SESSION),
        },
    );
    j.push(session, Actor::Engine, TurnStarted { turn: turn0 });
    j.push(
        session,
        desktop,
        ItemCompleted {
            idx: ItemIdx::new(0),
            turn: turn0,
            at: Timestamp::new(1_765_000_003_000),
            content: ItemContent::User {
                message: message(),
                whisper: false,
            },
        },
    );
    j.push(
        session,
        agent,
        ItemCompleted {
            idx: ItemIdx::new(1),
            turn: turn0,
            at: Timestamp::new(1_765_000_004_000),
            content: ItemContent::Assistant {
                text: "Let me run the tests first.".to_owned(),
            },
        },
    );
    j.push(
        session,
        agent,
        ItemCompleted {
            idx: ItemIdx::new(2),
            turn: turn0,
            at: Timestamp::new(1_765_000_005_000),
            content: ItemContent::ToolCall(tool_call(false)),
        },
    );
    j.push(
        Aggregate::NeedsYou(ask_cargo),
        agent,
        NeedsYouRaised {
            place: Some(ItemPlace {
                session: SessionRef::new(HostId::LOCAL, SESSION),
                turn: turn0,
                item: ItemIdx::new(3),
            }),
            owner,
            asker: "Tofu".to_owned(),
            kind: NeedsYouKind::Permission {
                tool: ToolKind::Run,
                subject: "cargo test".to_owned(),
                reason: Some("Run the test suite".to_owned()),
                host_name: "laptop".to_owned(),
            },
        },
    );
    j.push(
        Aggregate::NeedsYou(ask_cargo),
        desktop,
        NeedsYouAnswered {
            by: Answerer::Desktop,
            answer: RecordedAnswer::Permission(PermissionDecision::AllowAlways {
                matcher: RuleMatcher::ExactCommand("cargo test".to_owned()),
            }),
        },
    );
    j.push(
        session,
        agent,
        ItemUpdated {
            idx: ItemIdx::new(2),
            content: ItemContent::ToolCall(tool_call(true)),
        },
    );
    j.push(
        session,
        agent,
        ItemCompleted {
            idx: ItemIdx::new(4),
            turn: turn0,
            at: Timestamp::new(1_765_000_009_000),
            content: ItemContent::Thinking {
                text: Some("Rounding happens per line.".to_owned()),
            },
        },
    );
    j.push(
        Aggregate::NeedsYou(ask_rounding),
        agent,
        NeedsYouRaised {
            place: Some(ItemPlace {
                session: SessionRef::new(HostId::LOCAL, SESSION),
                turn: turn0,
                item: ItemIdx::new(5),
            }),
            owner,
            asker: "Tofu".to_owned(),
            kind: NeedsYouKind::Question {
                questions: vec![Question {
                    header: "Rounding".to_owned(),
                    text: "Round per line or per invoice?".to_owned(),
                    options: vec![
                        QuestionOption {
                            label: "Per line".to_owned(),
                            description: None,
                        },
                        QuestionOption {
                            label: "Per invoice".to_owned(),
                            description: Some("What the tax office expects".to_owned()),
                        },
                    ],
                    multi_select: false,
                }],
            },
        },
    );
    j.push(
        Aggregate::NeedsYou(ask_rounding),
        agent,
        NeedsYouVoided {
            reason: VoidReason::Withdrawn,
        },
    );
    j.push(
        session,
        Actor::Engine,
        UsageRecorded {
            turn: turn0,
            usage: Usage {
                input: 1_200,
                output: 800,
                cache_read: 30_000,
                cache_write: 4_000,
                reasoning: 0,
            },
            cost: TurnCost::Reported {
                usd: UsdMicros::new(41_250),
                basis: CostBasis::ApiPrices,
            },
            context: Some(ContextUse {
                used: 36_000,
                window: 200_000,
            }),
        },
    );
    j.push(
        session,
        Actor::Engine,
        TurnEnded {
            turn: turn0,
            reason: TurnEndReason::Completed,
            duration_ms: 9_400,
        },
    );
    j.push(
        session,
        Actor::Engine,
        LimitsObserved {
            reading: LimitsReading::Windows(vec![
                LimitWindow {
                    kind: LimitWindowKind::Session,
                    used_pct: Some(12),
                    resets_at: Some(Timestamp::new(1_765_018_000_000)),
                    status: LimitStatus::Allowed,
                },
                LimitWindow {
                    kind: LimitWindowKind::Week,
                    used_pct: None,
                    resets_at: None,
                    status: LimitStatus::Warning,
                },
            ]),
        },
    );
    j.push(
        chat,
        desktop,
        ChatConfigSet {
            config: config(Effort::High),
        },
    );
    j.push(
        session,
        Actor::Engine,
        SessionConfigChanged {
            config: config(Effort::High),
        },
    );
    j.push(
        chat,
        Actor::Tofu { session: SESSION },
        ChatRenamed {
            title: "Fix the VAT rounding".to_owned(),
        },
    );
    j.push(
        session,
        Actor::Engine,
        SessionCompacted {
            before: 36_000,
            after: 9_000,
        },
    );
    j.push(session, Actor::Engine, SessionSuspended {});
    j.push(session, Actor::Engine, SessionResumed { native_id: None });
    j.push(session, Actor::Engine, TurnStarted { turn: turn1 });
    j.push(
        Aggregate::NeedsYou(ask_plan),
        agent,
        NeedsYouRaised {
            place: Some(ItemPlace {
                session: SessionRef::new(HostId::LOCAL, SESSION),
                turn: turn1,
                item: ItemIdx::new(6),
            }),
            owner,
            asker: "Tofu".to_owned(),
            kind: NeedsYouKind::Plan {
                plan: "1. Round per invoice.\n2. Add a test.".to_owned(),
            },
        },
    );
    j.push(
        Aggregate::NeedsYou(ask_plan),
        desktop,
        NeedsYouAnswered {
            by: Answerer::Desktop,
            answer: RecordedAnswer::Plan(PlanDecision {
                approve: true,
                then_mode: PermissionMode::AcceptEdits,
                note: None,
            }),
        },
    );
    j.push(
        Aggregate::NeedsYou(ask_approval),
        Actor::Engine,
        NeedsYouRaised {
            place: None,
            owner,
            asker: "engine".to_owned(),
            kind: NeedsYouKind::Permission {
                tool: ToolKind::Run,
                subject: "git push".to_owned(),
                reason: None,
                host_name: "laptop".to_owned(),
            },
        },
    );
    j.push(
        Aggregate::NeedsYou(ask_approval),
        desktop,
        NeedsYouAnswered {
            by: Answerer::Desktop,
            answer: RecordedAnswer::Permission(PermissionDecision::AllowOnce),
        },
    );
    j.push(
        session,
        Actor::Engine,
        ItemCompleted {
            idx: ItemIdx::new(7),
            turn: turn1,
            at: Timestamp::new(1_765_000_030_000),
            content: ItemContent::Marker(Marker::Interrupted),
        },
    );
    j.push(
        session,
        agent,
        ItemCompleted {
            idx: ItemIdx::new(8),
            turn: turn1,
            at: Timestamp::new(1_765_000_031_000),
            content: ItemContent::Error {
                message: "The request was interrupted.".to_owned(),
            },
        },
    );
    j.push(
        session,
        Actor::Engine,
        UsageRecorded {
            turn: turn1,
            usage: Usage::default(),
            cost: TurnCost::Lost,
            context: None,
        },
    );
    j.push(
        session,
        desktop,
        TurnEnded {
            turn: turn1,
            reason: TurnEndReason::Interrupted,
            duration_ms: 2_100,
        },
    );
    j.push(session, Actor::Engine, SessionLost {});
    j.push(session, Actor::Engine, SessionResumed { native_id: None });
    j.push(session, Actor::Engine, SessionEnded {});
    j.push(chat, desktop, ChatArchived {});
    j.events
}
