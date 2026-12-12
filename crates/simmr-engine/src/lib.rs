//! The Simmr engine: the one writer between client requests, agent sessions and the journal.
//!
//! This crate covers chats. Tasks, workflows, queueing and remote hosts come later and
//! extend the same loop. Everything runs on host `0`, the daemon itself.
//!
//! # The loop
//!
//! One Tokio task, [`Engine::run`], owns everything the engine knows in memory: the chats,
//! their sessions and live buffers, open needs-you items, permission rules and the agents
//! found on this machine. It is the only code that writes to the
//! [`Store`](simmr_store::Store). Its inputs arrive on one channel:
//!
//! - **commands** from clients, through an [`EngineHandle`] ([`ChatCommand`]);
//! - **driver events** from each session's actor task ([`DriverEvent`](simmr_driver::DriverEvent));
//! - **call results** from those actors, when a driver call they made for the engine
//!   returns;
//! - **timers** (the shutdown grace period) and the shutdown request itself.
//!
//! For each input the loop **validates** it against its state, **decides** what happens
//! (a [`Commit`](simmr_store::Commit) of journal events, live deltas, driver calls, a
//! reply), **commits** the events in one store transaction, **updates** its memory and
//! the [`LiveView`], **publishes** the commit's changes and the live deltas through the
//! [`ChangeSink`], and then **performs** the effects: replies to the client, calls to
//! the session actors. Then it takes the next input.
//!
//! ```text
//!  EngineHandle ──commands──┐
//!  session actors ─events──▶│ engine task: validate ─▶ decide ─▶ commit ─▶ publish ─▶ effects
//!  session actors ─results─▶│                                     │           │          │
//!  timers, shutdown ────────┘                                  Store      ChangeSink   replies,
//!                                                                          (hub)      driver calls
//! ```
//!
//! The loop never awaits a driver. Each live session has an actor task that owns its
//! [`SessionControl`](simmr_driver::SessionControl) and its event receiver: the loop sends
//! it calls, it forwards events and call results back as inputs. A slow agent therefore
//! slows only its own session, and the engine stays a function of its ordered inputs,
//! which is what makes it testable with the [`FakeDriver`](simmr_driver::FakeDriver).
//! The loop does await the store: a commit is a short local transaction on the writer
//! thread, and nothing may be published before it is durable.
//!
//! # Invariants
//!
//! 1. **Single writer.** Only the engine task appends to the journal. It assigns event
//!    ids, times and aggregate versions; the store checks the versions.
//! 2. **Journal first, then publish, then act.** A change reaches subscribers only after
//!    its commit returned, and a driver call that depends on a decision (an answer, an
//!    interrupt, a configuration) is made only after the decision is journaled. A crash
//!    can therefore lose an effect but never show or do something the journal does not
//!    hold.
//! 3. **One input, one commit.** Everything decided for one input is one
//!    [`Commit`](simmr_store::Commit); a failed commit changes nothing, in memory either.
//! 4. **Answer once.** A needs-you item is answered or voided exactly once. The store's
//!    projector refuses a second close; the engine checks first and replies
//!    [`ErrorCode::Conflict`](simmr_proto::ErrorCode::Conflict). An answer reaches the
//!    agent only after it is journaled, and never for an item that was voided.
//! 5. **Deltas are ephemeral.** Streaming text, thinking and tool output live in the
//!    [`LiveView`] and go out as live deltas; only completed items are journaled. A
//!    snapshot taken during a stream holds the text so far.
//! 6. **No secrets.** Nothing the engine journals, publishes or logs holds a
//!    [`SecretString`](simmr_proto::SecretString). Answers are journaled as
//!    [`RecordedAnswer`](simmr_proto::RecordedAnswer); a password answer is refused in
//!    this version and its value dropped at once. Log lines carry ids, kinds and counts,
//!    never message text, answers, tool input or environment values.
//! 7. **Drivers through the trait only.** The engine names no agent. What differs between
//!    agents it reads from [`Capabilities`](simmr_driver::Capabilities).
//!
//! # The tables
//!
//! - [`requests`]: every request, what the engine does, which driver call follows, which
//!   events it writes, the reply, the error cases and the idempotence rule.
//! - [`events`]: every [`DriverEvent`](simmr_driver::DriverEvent) variant, the journal
//!   events and live deltas it becomes.
//! - [`state`]: how a chat's `Idle` / `Working` / `NeedsYou` is derived and which topics
//!   each change touches.
//! - [`permission`]: permission modes, "allow always" rules and how they answer later
//!   requests.
//! - [`lifecycle`]: starting, resuming, shutting down and recovering sessions.
//! - [`agents`]: the Agents topic.
//! - [`wiring`]: how `simmrd` builds, connects and stops the engine.
//!
//! Each table is code: a match over the enum with no wildcard arm, so adding a request or
//! an event without a row does not compile.
//!
//! # Failure model
//!
//! | What fails | What the engine does |
//! | --- | --- |
//! | A command is invalid (unknown chat, stale answer, unsupported mode) | Nothing is journaled; the client gets the [`EngineError`]'s [`ProtoError`](simmr_proto::ProtoError). |
//! | A store commit fails | Nothing of the input is kept, in the journal or in memory. A command gets [`ErrorCode::Internal`](simmr_proto::ErrorCode::Internal) with an incident id that is also logged; a driver event is logged with an incident and dropped, and the session is stopped and journaled lost on the next commit that works, because memory and journal may now disagree about it. |
//! | A driver call fails | The engine journals what the user must know (an error item in the transcript) and keeps the session if the driver says it is usable. [`DriverError::SessionEnded`](simmr_driver::DriverError::SessionEnded) is treated like the session's end. |
//! | The agent process dies mid-turn | The driver reports `Error(ProcessExited)`, `TurnEnded { Failed }` and `SessionEnded`. The turn is journaled failed (cost lost), open items are voided, the session is journaled lost. The next message resumes it. |
//! | The daemon crashes | On the next start, recovery journals open turns as interrupted, active sessions as lost and their open items as voided, adds a "daemon restarted" marker, and resumes nothing. The next message resumes the chat's session. |
//! | The engine task panics | The daemon treats it as a crash: it stops, and recovery runs at the next start. Commands waiting on the handle get [`EngineError::Stopped`]. |
//!
//! # What this version implements
//!
//! The types, tables and pure rules are complete and tested. The loop itself answers
//! every command with [`EngineError::NotImplemented`]; the scenario tests in `tests/`
//! that define its behaviour are ignored until it is filled in.

#![warn(missing_docs)]

pub mod agents;
mod command;
mod convert;
mod engine;
mod error;
pub mod events;
pub mod lifecycle;
pub mod live;
pub mod permission;
pub mod requests;
pub mod state;
pub mod wiring;

pub use command::{ArchiveChat, ChatCommand, Origin, RenameChat};
pub use convert::{
    TOOL_OUTPUT_INLINE, block_content, cost_of, limits_of, safe_error_message, tool_output,
    turn_end_reason,
};
pub use engine::{
    AgentSetup, Clock, Engine, EngineConfig, EngineHandle, EngineParts, INPUT_CAPACITY, NoHooks,
    SpecHooks, SystemClock,
};
pub use error::{EngineError, StaleState};
pub use live::{ChangeSink, LiveAgents, LiveDelta, LiveTranscript, LiveView, NullSink};
