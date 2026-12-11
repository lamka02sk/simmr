//! [`NoSecret`]: the marker that keeps secrets out of the journal.
//!
//! Serde cannot tell a secret from any other string. `simmr-proto`'s wire types
//! ([`AnswerItem`](simmr_proto::AnswerItem), [`Request`](simmr_proto::Request),
//! [`ClientMsg`](simmr_proto::ClientMsg), [`ClientAuth`](simmr_proto::ClientAuth)) serialize
//! passwords and tokens on purpose, so "it implements `Serialize`" does not mean "it holds
//! no secret". This crate therefore asks for more: every event payload, and every type
//! inside one, implements [`NoSecret`].
//!
//! The trait is sealed, so only this crate implements it, and only through the
//! `no_secret!` macro below. For a struct or enum the macro also writes a function that
//! destructures every field of every variant, without `..`, and requires each field's type
//! to be `NoSecret` too. Adding a field to a payload, or to a `simmr-proto` type a payload
//! uses, fails to compile until the field's type is listed here; a wire type or a
//! [`SecretString`](simmr_proto::SecretString) never is.
//!
//! Leaf types (numbers, strings, booleans and id newtypes) are listed as such: they hold
//! no other types.

use simmr_proto::{
    AgentKind, Annotation, Answerer, BlobRef, ChatId, CommandId, ContextUse, DeviceId, Effort,
    EventId, HostId, HostRef, ItemIdx, JournalPos, Marker, Message, MessagePart, ModelId,
    NeedsYouId, NeedsYouKind, NeedsYouOwner, PermissionDecision, PermissionMode, PlanDecision,
    ProjectPath, Question, QuestionAnswer, QuestionOption, RecordedAnswer, RuleMatcher, ScheduleId,
    ScreenSize, SecretScope, SessionConfig, SessionId, Sha256Digest, SkillRef, Timestamp, ToolCall,
    ToolKind, ToolOutcome, ToolOutput, TurnIdx, Usage, UsdMicros, VoidReason,
};

use crate::actor::{Actor, DeviceRef};
use crate::payload::{
    ChatArchived, ChatConfigSet, ChatCreated, ChatRenamed, CostBasis, ItemCompleted, ItemContent,
    ItemPlace, ItemUpdated, LimitStatus, LimitWindow, LimitWindowKind, LimitsObserved,
    LimitsReading, MessageSent, NeedsYouAnswered, NeedsYouRaised, NeedsYouVoided, SessionAttached,
    SessionCompacted, SessionConfigChanged, SessionEnded, SessionLost, SessionOwner,
    SessionResumed, SessionStarted, SessionSuspended, Setting, SettingsChanged, TurnCost,
    TurnEndReason, TurnEnded, TurnStarted, UsageRecorded,
};

mod sealed {
    /// Keeps [`NoSecret`](super::NoSecret) implemented only in this crate.
    pub trait Sealed {}
}

/// A type that cannot hold a secret, checked field by field. Required of every event
/// payload and of the journal's [`Actor`].
///
/// Serde cannot tell a secret from any other string, and `simmr-proto`'s wire types
/// serialize passwords and tokens on purpose, so `Serialize` alone proves nothing. This
/// trait is sealed: only this crate implements it, and for a struct or enum it does so
/// together with a function that destructures every field of every variant, without `..`,
/// and requires each field's type to be `NoSecret` too. A new field in a payload, or in a
/// `simmr-proto` type a payload uses, does not compile until its type is checked; a wire
/// type or a [`SecretString`](simmr_proto::SecretString) never is. Leaf types (numbers,
/// strings, booleans, ids) hold no other types.
pub trait NoSecret: sealed::Sealed {}

/// Requires `T: NoSecret`; used by the field checks the macro writes.
const fn holds_no_secret<T: NoSecret + ?Sized>(_: &T) {}

macro_rules! no_secret {
    () => {};
    (leaf $($ty:ty),+ $(,)? ; $($rest:tt)*) => {
        $(
            impl sealed::Sealed for $ty {}
            impl NoSecret for $ty {}
        )+
        no_secret!($($rest)*);
    };
    (struct $ty:ident { $($field:ident),* $(,)? } $($rest:tt)*) => {
        impl sealed::Sealed for $ty {}
        impl NoSecret for $ty {}
        const _: () = {
            #[allow(dead_code)]
            fn every_field(value: &$ty) {
                let $ty { $($field),* } = value;
                $( holds_no_secret($field); )*
            }
        };
        no_secret!($($rest)*);
    };
    (tuple $ty:ident ( $($field:ident),* ) $($rest:tt)*) => {
        impl sealed::Sealed for $ty {}
        impl NoSecret for $ty {}
        const _: () = {
            #[allow(dead_code)]
            fn every_field(value: &$ty) {
                let $ty ( $($field),* ) = value;
                $( holds_no_secret($field); )*
            }
        };
        no_secret!($($rest)*);
    };
    (enum $ty:ident {
        $( $variant:ident $( ( $($tf:ident),* ) )? $( { $($sf:ident),* } )? ),* $(,)?
    } $($rest:tt)*) => {
        impl sealed::Sealed for $ty {}
        impl NoSecret for $ty {}
        const _: () = {
            #[allow(dead_code)]
            fn every_field(value: &$ty) {
                match value {
                    $(
                        $ty::$variant $( ( $($tf),* ) )? $( { $($sf),* } )? => {
                            $( $( holds_no_secret($tf); )* )?
                            $( $( holds_no_secret($sf); )* )?
                        }
                    )*
                }
            }
        };
        no_secret!($($rest)*);
    };
}

impl<T: NoSecret> sealed::Sealed for Option<T> {}
impl<T: NoSecret> NoSecret for Option<T> {}
impl<T: NoSecret> sealed::Sealed for Vec<T> {}
impl<T: NoSecret> NoSecret for Vec<T> {}
impl<T: NoSecret> sealed::Sealed for HostRef<T> {}
impl<T: NoSecret> NoSecret for HostRef<T> {}

const _: () = {
    #[allow(dead_code)]
    fn every_field<T: NoSecret>(value: &HostRef<T>) {
        let HostRef { host, id } = value;
        holds_no_secret(host);
        holds_no_secret(id);
    }
};

// Scalars, strings and ids.
no_secret! {
    leaf bool, u8, u16, u32, u64, i64, f32, String,
        ChatId, SessionId, NeedsYouId, DeviceId, EventId, ScheduleId, CommandId,
        HostId, ItemIdx, TurnIdx, JournalPos, Timestamp, UsdMicros, Sha256Digest;
}

// Types from simmr-proto that payloads contain.
no_secret! {
    struct Message { parts }
    enum MessagePart {
        Text { text },
        Image { blob, mime, name },
        File { path },
        Skill { skill },
        Annotation(annotation),
    }
    struct BlobRef { hash, size }
    struct ProjectPath { repo, path }
    struct SkillRef { name }
    struct Annotation { crop, url, screen, selector, markup, note }
    struct ScreenSize { width, height, scale }
    struct SessionConfig { agent, model, effort, mode }
    enum AgentKind { ClaudeCode, Codex, OpenCode }
    tuple ModelId(id)
    enum Effort { Minimal, Low, Medium, High, XHigh, Max }
    enum PermissionMode { AskFirst, AcceptEdits, PlanOnly, FullAccess }
    struct ToolCall { tool, name, title, subject, outcome, output }
    enum ToolKind {
        Read, Edit, Write, Run, Search, Fetch,
        Mcp { server, tool },
        Subagent, Ask, Plan,
        Other(name),
    }
    enum ToolOutcome { Ok, Error, Denied, StoppedDuringRun, StoppedBeforeRun }
    struct ToolOutput { text, truncated, full }
    enum Marker {
        Interrupted, DaemonRestarted, Resumed,
        Compacted { before, after },
        ConfigChanged(config),
    }
    enum NeedsYouKind {
        Permission { tool, subject, reason, host_name },
        Question { questions },
        Plan { plan },
    }
    struct Question { header, text, options, multi_select }
    struct QuestionOption { label, description }
    enum NeedsYouOwner { Chat(chat) }
    enum RecordedAnswer {
        Permission(decision),
        Question(answers),
        Plan(decision),
        Password { scope },
    }
    enum PermissionDecision { AllowOnce, AllowAlways { matcher }, Deny { message } }
    enum RuleMatcher { ExactCommand(command), PathUnder(path), McpTool { server, tool } }
    enum QuestionAnswer { Choices(choices), Text(text) }
    struct PlanDecision { approve, then_mode, note }
    enum SecretScope { ThisCommand, RestOfChatOrTask }
    enum Answerer { Desktop, Phone(device), Ctl, Rule }
    enum VoidReason { Withdrawn, SessionLost }
    struct Usage { input, output, cache_read, cache_write, reasoning }
    struct ContextUse { used, window }
}

// This crate's types.
no_secret! {
    enum Actor {
        User { device },
        Agent { session },
        Tofu { session },
        Rule { created_by },
        Schedule { schedule },
        Engine,
    }
    enum DeviceRef { Desktop, Phone(device), Ctl }
    enum SessionOwner { Chat(chat) }
    enum ItemContent {
        User { message, whisper },
        Assistant { text },
        Thinking { text },
        ToolCall(call),
        Marker(marker),
        Error { message },
    }
    struct ItemPlace { session, turn, item }
    enum TurnCost { Reported { usd, basis }, Lost, NotReported }
    enum CostBasis { Billed, ApiPrices }
    enum LimitsReading { Windows(windows), Spend { total }, Unknown }
    struct LimitWindow { kind, used_pct, resets_at, status }
    enum LimitWindowKind { Session, Week, Other(name) }
    enum LimitStatus { Allowed, Warning, Rejected }
    enum TurnEndReason { Completed, Interrupted, Compaction, MaxTurns, Failed }
    enum Setting { NewChatDefaults(config) }
}

// Event payloads.
no_secret! {
    struct ChatCreated { title, host, config }
    struct ChatRenamed { title }
    struct ChatArchived {}
    struct MessageSent { message }
    struct SessionAttached { session }
    struct ChatConfigSet { config }
    struct SessionStarted { owner, config, native_id }
    struct SessionResumed { native_id }
    struct SessionConfigChanged { config }
    struct TurnStarted { turn }
    struct ItemCompleted { idx, turn, at, content }
    struct ItemUpdated { idx, content }
    struct UsageRecorded { turn, usage, cost, context }
    struct LimitsObserved { reading }
    struct SessionCompacted { before, after }
    struct TurnEnded { turn, reason, duration_ms }
    struct SessionSuspended {}
    struct SessionLost {}
    struct SessionEnded {}
    struct NeedsYouRaised { place, owner, asker, kind }
    struct NeedsYouAnswered { by, answer }
    struct NeedsYouVoided { reason }
    struct SettingsChanged { setting }
}
