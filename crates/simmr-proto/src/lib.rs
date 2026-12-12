//! Wire types shared by the Simmr daemon and its clients, and the codec that frames them.
//!
//! # Connections
//!
//! A connection is a byte stream: the local unix socket, an SSH session to a remote host,
//! or the encrypted phone link. Each side first writes an 8-byte preamble: the bytes
//! `SIMMR`, a zero byte, and the protocol major as a big-endian `u16` (see [`preamble`]).
//! On SSH the reader skips up to 64 KiB of noise before it, because shell start-up files
//! sometimes print. If the majors differ, the connection ends there, with a readable error
//! and before any frame is decoded.
//!
//! After the preamble both sides exchange frames: a big-endian `u32` payload length, then
//! that many bytes holding one [`ClientMsg`] or [`ServerMsg`]. A payload is at most 8 MiB;
//! larger data is read in chunks. [`encode_frame`] and [`decode_frame`] work on byte
//! slices and do no I/O, so any runtime can drive them.
//!
//! # Encoding
//!
//! Payloads are MessagePack with named fields: structs are maps keyed by their
//! `snake_case` field names, enums are externally tagged (`{"Variant": value}`, or just
//! `"Variant"` for a variant without data), byte buffers are MessagePack `bin`, and ids are
//! 16 raw bytes. The same types serialize to JSON for debugging.
//!
//! # Handshake and versions
//!
//! The client's first frame is a [`Hello`] naming the lowest and highest [`ProtoVersion`]
//! it speaks. The daemon answers [`Welcome`] with the version the connection will use, or
//! [`Rejected`] and closes. [`negotiate`] holds the rule:
//!
//! - Below major 1, versions must be equal.
//! - From major 1, majors must be equal and the connection uses the lower minor; a daemon
//!   still serves clients two minors behind it.
//! - A home daemon and its hosts always match exactly.
//!
//! # Compatibility within a major
//!
//! - Readers ignore fields they do not know, and fields added later have defaults, so an
//!   older reader accepts a newer writer's structs.
//! - A sender never sends a variant, or a field that changes meaning, that the negotiated
//!   version does not include. An unknown variant is therefore a protocol error: the
//!   reader fails with [`CodecError::Decode`] and drops the connection.
//! - [`Hello`] and [`Rejected`] are read before any version is agreed, so they only grow by
//!   defaulted fields, and the enums inside them tolerate variants this build does not know:
//!   unknown [`Feature`] names are dropped, an unknown role or error code reads as
//!   `Unknown`, an unknown credential as [`ClientAuth::None`] and an unknown error detail as
//!   `None`.
//!
//! # Hosts
//!
//! Every reference to an entity owned by a host carries the host's id, through
//! [`HostRef`]. Host `0` is the daemon at the other end of the connection, which for every
//! client is the laptop.
//!
//! # Secrets
//!
//! A secret typed by the user travels in a [`SecretString`], which zeroes itself on drop,
//! prints as `[redacted]` and does not implement `Serialize`. Neither does [`Answer`], which
//! carries a password. Only the wire types [`AnswerItem`] and [`ClientAuth`] write a secret,
//! through a serializer private to this crate that refuses human-readable formats such as
//! JSON. Journal and view types use [`RecordedAnswer`], which has no field for a secret.
//!
//! [`ClientMsg`], [`Request`] and [`AnswerItem`] are wire-only: never embed them in a
//! journal event, a snapshot or a delta.

#![warn(missing_docs)]

mod answer;
mod codec;
mod error;
mod handshake;
mod ids;
mod lenient;
mod message;
mod needs_you;
mod request;
mod secret;
mod session;
mod topic;
mod transcript;
mod version;
mod wire;

pub use answer::{
    Answer, AnswerItem, PermissionDecision, PlanDecision, QuestionAnswer, RecordedAnswer,
    RuleMatcher, SecretScope,
};
pub use codec::{
    CodecError, Decoded, FRAME_HEADER_LEN, MAX_FRAME_LEN, MAX_PREAMBLE_NOISE, Noise, PREAMBLE_LEN,
    PREAMBLE_MAGIC, PreambleError, PreambleScan, check_major, decode_frame, encode_frame, preamble,
    scan_preamble,
};
pub use error::{ErrorCode, ErrorDetail, ProtoError, Retry};
pub use handshake::{
    BuildId, ClientAuth, ClientRole, DaemonState, Feature, Grant, Hello, Rejected, Welcome,
};
pub use ids::{
    BlobRef, ChatId, CommandId, DaemonId, DeviceId, EventId, HostId, HostRef, ItemIdx, JournalPos,
    NeedsYouId, NeedsYouRef, ProjectId, RequestId, RunId, ScheduleId, SessionId, SessionRef,
    Sha256Digest, SubId, TaskId, Timestamp, TurnIdx, UsdMicros, WorkflowId,
};
pub use message::{
    Annotation, Message, MessageError, MessagePart, PartKind, ProjectPath, ScreenSize, SkillRef,
};
pub use needs_you::{
    Answerer, NeedsYou, NeedsYouKind, NeedsYouOwner, NeedsYouState, Question, QuestionOption,
    ToolKind, VoidReason,
};
pub use request::{
    Access, AnyId, ArchiveChat, BlobChunk, BlobRead, ClientPresence, Compact, ConfigureSession,
    Delivery, Interrupt, RenameChat, Reply, Request, SendMessage, Shutdown, StartChat, Target,
    TranscriptPage, TranscriptWindow, View,
};
pub use secret::SecretString;
pub use session::{
    AgentKind, ContextUse, Effort, ModelId, PermissionMode, SessionConfig, SessionState, Usage,
};
pub use topic::{
    AgentEntry, AgentStatus, AgentsDelta, AgentsView, ChatActivity, ChatDelta, ChatHeader, ChatRow,
    ChatSession, ChatStats, ChatView, EndReason, ModelInfo, Resume, SidebarDelta, SidebarView,
    Topic, TopicDelta, TopicSnapshot, TranscriptDelta, TranscriptView,
};
pub use transcript::{
    ItemBody, ItemState, Marker, ToolCall, ToolOutcome, ToolOutput, TranscriptItem,
};
pub use version::{
    CLIENT_MINOR_LAG, LinkKind, ProtoVersion, VersionMismatch, VersionRange, negotiate,
};
pub use wire::{ClientMsg, Notice, ServerMsg};
