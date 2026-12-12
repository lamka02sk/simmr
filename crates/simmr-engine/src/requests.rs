//! Requests: what each does, the driver calls that follow, the journal events it writes,
//! its reply and its errors.
//!
//! [`row_for_request`] and [`row_for_command`] match every [`Request`] and every
//! [`ChatCommand`] without a wildcard, so a new request does not compile without a row.
//! Event kinds are the journal's ([`EventKind`]); "later" events are written when the
//! driver answers, by the rows of [`events`](crate::events).
//!
//! # Summary
//!
//! | Request | Served by | Driver calls | Journaled at acceptance | Reply |
//! | --- | --- | --- | --- | --- |
//! | `StartChat` | engine | `start` (new), then `send` | `chat.created`, `chat.message_sent`, `session.started`, `chat.session_attached` | `Created { Chat, pos }` |
//! | `SendMessage` | engine | `start`/`start` (resume) when no live session, then `send` | `chat.message_sent` (+ `session.resumed` or `session.started`, `chat.session_attached`) | `Accepted` |
//! | `Interrupt` | engine | `interrupt` | `session.item_completed` (marker) when a turn runs | `Accepted` |
//! | `ConfigureSession` | engine | `configure` per changed field, between turns | `chat.config_set` | `Accepted` |
//! | `Compact` | engine | `start` (resume) when needed, then `compact` | nothing | `Accepted` |
//! | `Answer` | engine | `respond` | `needs_you.answered` (+ `chat.config_set` for a plan approved into another mode) | `Accepted` |
//! | `RenameChat` | engine | none | `chat.renamed` | `Accepted` |
//! | `ArchiveChat` | engine | `shutdown(Graceful)` after the commit | `chat.archived`, `needs_you.voided`…, `session.usage_recorded`, `session.turn_ended`, `session.ended` | `Accepted` |
//! | `ReadTranscript` | daemon | none | nothing | `Transcript` |
//! | `ReadBlob` | daemon | none | nothing | `Blob` |
//! | `ClientPresence` | daemon | none | nothing | `Done` |
//! | `Shutdown` | daemon, then [`EngineHandle::shutdown`](crate::EngineHandle::shutdown) | `interrupt`, `shutdown` per session | see [`lifecycle`](crate::lifecycle) | `Done` |
//!
//! # Errors every command shares
//!
//! Checked in this order, before anything is journaled:
//!
//! | Case | Code |
//! | --- | --- |
//! | The engine's input queue is full ([`EngineHandle::submit`](crate::EngineHandle::submit)) | `Busy`, retry after 100 ms |
//! | The engine is shutting down | `ShuttingDown` |
//! | The command id was applied before (store record, 24 h) | none: the recorded reply is returned |
//! | The command id is in flight (same id, still deciding) | none: the duplicate waits for the first one's reply |
//! | The chat does not exist | `NotFound` |
//! | The chat is archived (every command but rename and archive) | `Conflict` |
//!
//! **A refused command journals nothing.** The one place a refusal is preceded by a commit is
//! an answer to an item whose session is gone: the engine first voids the item in a commit
//! of its own (actor engine, no applied-command record), because the journal must say the
//! item is closed whatever the answer; then the answer is refused with `Conflict`.
//!
//! # Idempotence
//!
//! Every command carries a [`CommandId`](simmr_proto::CommandId). Three layers make a retry
//! safe:
//!
//! 1. **`simmrd`'s command log**, in memory, per daemon lifetime: a retry while the first
//!    attempt runs gets `Conflict` with `retry: After(100 ms)`; a retry after it finished
//!    gets the same reply without reaching the engine; the same id with a different
//!    request gets `Conflict`. Errors are not remembered, so a retry after an error runs
//!    again.
//! 2. **The store's applied commands**, across restarts: before deciding, the engine asks
//!    [`Store::applied_reply`](simmr_store::Store::applied_reply). A recorded reply is
//!    returned as it is, without deciding again.
//! 3. **Recording**: the commit that applies a command carries an
//!    [`AppliedCommand`](simmr_store::AppliedCommand) in the same transaction as its
//!    events, so a command is either applied and recorded or neither. Its reply is an
//!    [`AppliedReply`](simmr_store::AppliedReply): `AcceptedAtFirstEvent` or
//!    `CreatedAtFirstEvent`, which the store completes with the position of the commit's
//!    first event and returns in [`Appended::reply`](simmr_store::Appended::reply); that is
//!    the reply the client gets.
//! 4. **In flight**: the engine keeps the reply senders of every command it has taken and
//!    not answered yet, by command id. A command whose id is in flight (a `StartChat`
//!    waiting for the agent's handshake, retried by a client that lost its connection)
//!    is not decided again: its reply sender joins the first one's, and both get the same
//!    reply. This covers what the daemon's log does not once requests run in their own
//!    tasks or a connection's task is aborted.
//!
//! A command that journals nothing (an interrupt with nothing running, a configuration
//! that changes nothing, archiving an archived chat) records nothing: its retry decides
//! again and, the state being the same, gives the same answer. Its reply's `pos` is the
//! journal's last position, which a client's subscription has already reached.
//!
//! Not covered: a command id reused for a *different* command after a restart gets the
//! first command's recorded reply, because the store compares replies, not requests. A
//! request fingerprint column (an additive migration) closes that later.

use simmr_proto::{ErrorCode, Request};
use simmr_store::EventKind;

use crate::command::ChatCommand;

/// Who answers a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ServedBy {
    /// The engine, through [`EngineHandle::submit`](crate::EngineHandle::submit).
    Engine,
    /// The daemon itself: reads and daemon control, which need no engine state.
    Daemon,
}

/// A call the engine makes on a driver or a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DriverCall {
    /// [`Driver::start`](simmr_driver::Driver::start) with a new native id.
    StartNew,
    /// [`Driver::start`](simmr_driver::Driver::start) with
    /// [`NativeStart::Resume`](simmr_driver::NativeStart::Resume).
    Resume,
    /// [`SessionControl::send`](simmr_driver::SessionControl::send).
    Send,
    /// [`SessionControl::respond`](simmr_driver::SessionControl::respond).
    Respond,
    /// [`SessionControl::interrupt`](simmr_driver::SessionControl::interrupt).
    Interrupt,
    /// [`SessionControl::configure`](simmr_driver::SessionControl::configure).
    Configure,
    /// [`SessionControl::compact`](simmr_driver::SessionControl::compact).
    Compact,
    /// [`SessionControl::query`](simmr_driver::SessionControl::query).
    Query,
    /// [`SessionControl::shutdown`](simmr_driver::SessionControl::shutdown).
    Shutdown,
}

/// One error case of a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErrorCase {
    /// When it happens.
    pub when: &'static str,
    /// The code the client gets.
    pub code: ErrorCode,
}

/// One row of the request table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestRow {
    /// The request's name, as [`Request::kind`] or [`ChatCommand::kind`] gives it.
    pub request: &'static str,
    /// Who serves it.
    pub served_by: ServedBy,
    /// What happens, in order.
    pub action: &'static str,
    /// Driver calls it leads to, in order; some only in some states, as `action` says.
    pub calls: &'static [DriverCall],
    /// Events journaled when it is accepted, in one commit, in this order; some only in
    /// some states, as `action` says.
    pub writes: &'static [EventKind],
    /// Events that follow from its driver calls, written by the [`events`](crate::events)
    /// rows as the driver answers.
    pub later: &'static [EventKind],
    /// The reply, and when it is sent.
    pub reply: &'static str,
    /// Its own error cases, besides those every command shares.
    pub errors: &'static [ErrorCase],
}

const BAD_MESSAGE: ErrorCase = ErrorCase {
    when: "the message is empty",
    code: ErrorCode::BadRequest,
};
const UNSUPPORTED_PART: ErrorCase = ErrorCase {
    when: "the message holds a part other than text",
    code: ErrorCode::Unsupported,
};
const AGENT_UNAVAILABLE: ErrorCase = ErrorCase {
    when: "the agent is not set up, not installed, too old or signed out, by the Agents view or by the start itself",
    code: ErrorCode::AgentUnavailable,
};
const START_FAILED: ErrorCase = ErrorCase {
    when: "starting or resuming the session failed otherwise; nothing is journaled",
    code: ErrorCode::Internal,
};
const MODE_REFUSED: ErrorCase = ErrorCase {
    when: "the permission mode is not in the agent's capabilities",
    code: ErrorCode::Unsupported,
};

/// `StartChat`.
pub const START_CHAT: RequestRow = RequestRow {
    request: "StartChat",
    served_by: ServedBy::Engine,
    action: "Validate the message and the config: host 0, the agent set up and usable, the \
             mode in its capabilities. Create the chat and session ids and the chat's \
             directory (lifecycle::prepare_chat_dir, as before every start and resume). \
             Start a session with a fresh native id. When the agent has answered \
             its handshake, commit the chat and the session together (the chat's title is \
             the first line of the message, normalised and cut to 60 characters), reply, then \
             send the message; the overlay shows it until the turn takes it. A start that \
             fails journals nothing and replies with a fixed text; the agent's output is \
             never put in a reply, a log or the journal.",
    calls: &[DriverCall::StartNew, DriverCall::Send],
    writes: &[
        EventKind::ChatCreated,
        EventKind::MessageSent,
        EventKind::SessionStarted,
        EventKind::SessionAttached,
    ],
    later: &[
        EventKind::TurnStarted,
        EventKind::ItemCompleted,
        EventKind::UsageRecorded,
        EventKind::TurnEnded,
    ],
    reply: "Created { id: Chat, pos: chat.created }, after the commit",
    errors: &[
        BAD_MESSAGE,
        UNSUPPORTED_PART,
        ErrorCase {
            when: "the host is not 0",
            code: ErrorCode::Unsupported,
        },
        AGENT_UNAVAILABLE,
        MODE_REFUSED,
        START_FAILED,
    ],
};

/// `SendMessage`.
pub const SEND_MESSAGE: RequestRow = RequestRow {
    request: "SendMessage",
    served_by: ServedBy::Engine,
    action: "Validate the message. With a live session: commit chat.message_sent, reply, show \
             the message in the overlay, and send it; while a turn runs it folds into the \
             turn (Fold), waits in the driver (Queue) or waits in the engine until the turn \
             ends (Reject). With a suspended or lost session: resume it with its journaled \
             native id first and commit session.resumed with the message. With a resume the \
             agent refuses for another reason than availability: end the old session \
             (session.ended), start a new one (session.started, chat.session_attached) and \
             add an error item with the fixed text convert::RESUME_FAILED. \
             Messages sent while a start or resume is pending wait for it, in order.",
    calls: &[DriverCall::Resume, DriverCall::StartNew, DriverCall::Send],
    writes: &[
        EventKind::MessageSent,
        EventKind::SessionResumed,
        EventKind::SessionEnded,
        EventKind::SessionStarted,
        EventKind::SessionAttached,
    ],
    later: &[
        EventKind::TurnStarted,
        EventKind::ItemCompleted,
        EventKind::UsageRecorded,
        EventKind::TurnEnded,
    ],
    reply: "Accepted { pos: chat.message_sent, Applied }, after the commit (after the resume \
            when one was needed)",
    errors: &[
        BAD_MESSAGE,
        UNSUPPORTED_PART,
        AGENT_UNAVAILABLE,
        START_FAILED,
    ],
};

/// `Interrupt`.
pub const INTERRUPT: RequestRow = RequestRow {
    request: "Interrupt",
    served_by: ServedBy::Engine,
    action: "A turn runs when one is open, or when inputs were sent and no turn has taken \
             them yet (the agent may not have started it). Then: commit an Interrupted marker \
             item (actor: the user; in the open turn, or in the turn the inputs will start), \
             reply, then interrupt; an agent stopped before its turn started may still start \
             it and end it interrupted, which the events table records as usual. Inputs the \
             engine holds for the turn's end (agents that reject input during a turn) are \
             journaled as user items of the interrupted turn and not sent. When nothing \
             runs, journal nothing and reply at once. If the turn has not ended 10 s later \
             the driver stops the process; the engine then sees SessionEnded and journals \
             the session lost. An interrupt racing the turn's end is harmless: the marker is \
             journaled, the driver's interrupt finds no turn and does nothing, and the turn \
             keeps the reason the agent gave.",
    calls: &[DriverCall::Interrupt],
    writes: &[EventKind::ItemCompleted],
    later: &[
        EventKind::NeedsYouVoided,
        EventKind::ItemUpdated,
        EventKind::UsageRecorded,
        EventKind::TurnEnded,
    ],
    reply: "Accepted { pos: the marker, or the last position when nothing ran }",
    errors: &[ErrorCase {
        when: "the agent cannot be interrupted (capabilities)",
        code: ErrorCode::Unsupported,
    }],
};

/// `ConfigureSession`.
pub const CONFIGURE_SESSION: RequestRow = RequestRow {
    request: "ConfigureSession",
    served_by: ServedBy::Engine,
    action: "Validate the mode against the capabilities. Merge the given fields into the \
             chat's next-turn config; if nothing changes, journal nothing. Otherwise commit \
             chat.config_set with the whole config and reply. With a live idle session, call \
             configure once per changed field (model, effort, mode, in that order) and, when \
             all succeed, commit session.config_changed and a ConfigChanged marker item. \
             While a turn runs, the change waits for TurnEnded. Without a live session the \
             next start or resume uses it. A refusal by the agent journals an error item and \
             chat.config_set back to the session's config (actor: engine).",
    calls: &[DriverCall::Configure],
    writes: &[EventKind::ChatConfigSet],
    later: &[
        EventKind::SessionConfigChanged,
        EventKind::ItemCompleted,
        EventKind::ChatConfigSet,
    ],
    reply: "Accepted { pos: chat.config_set, or the last position when nothing changed }",
    errors: &[MODE_REFUSED],
};

/// `Compact`.
pub const COMPACT: RequestRow = RequestRow {
    request: "Compact",
    served_by: ServedBy::Engine,
    action: "Needs an idle chat. Resume the session first when it is suspended or lost, as \
             for a message. Reply, then call compact; the agent runs it as a turn of its own.",
    calls: &[DriverCall::Resume, DriverCall::Compact],
    writes: &[EventKind::SessionResumed],
    later: &[
        EventKind::TurnStarted,
        EventKind::SessionCompacted,
        EventKind::ItemCompleted,
        EventKind::UsageRecorded,
        EventKind::TurnEnded,
    ],
    reply: "Accepted { pos: session.resumed, or the last position }",
    errors: &[
        ErrorCase {
            when: "the agent cannot compact (capabilities)",
            code: ErrorCode::Unsupported,
        },
        ErrorCase {
            when: "a turn runs or a start is pending; retry after 500 ms",
            code: ErrorCode::Conflict,
        },
        AGENT_UNAVAILABLE,
        START_FAILED,
    ],
};

/// `Answer`.
pub const ANSWER: RequestRow = RequestRow {
    request: "Answer",
    served_by: ServedBy::Engine,
    action: "Split the answer at once (Answer::into_record): the secret, if any, is dropped \
             there and never reaches a log, an event or a driver. Find the item on host 0 and \
             check it is open, that its session is live, and that the answer fits \
             (permission::check_answer). Commit needs_you.answered { by: the device, answer } \
             with the user as actor; for a plan approved into a mode other than the chat's, \
             add chat.config_set with that mode. Reply, then respond to the agent with \
             permission::agent_reply. An AllowAlways answer is also a rule from now on. If \
             the agent no longer knows the request (it withdrew it meanwhile), the answer \
             stays journaled and the withdrawal that follows is ignored.",
    calls: &[DriverCall::Respond],
    writes: &[EventKind::NeedsYouAnswered, EventKind::ChatConfigSet],
    later: &[EventKind::ItemUpdated, EventKind::SessionConfigChanged],
    reply: "Accepted { pos: needs_you.answered, Applied }, after the commit",
    errors: &[
        ErrorCase {
            when: "no such item, or an item of another host",
            code: ErrorCode::NotFound,
        },
        ErrorCase {
            when: "the item was answered or voided already (first answer wins; a withdrawn request is never answered)",
            code: ErrorCode::Conflict,
        },
        ErrorCase {
            when: "the item's session is no longer live; the item is voided first, in a separate commit by the engine",
            code: ErrorCode::Conflict,
        },
        ErrorCase {
            when: "the answer does not fit the item, or the rule does not cover the request",
            code: ErrorCode::BadRequest,
        },
        ErrorCase {
            when: "a password answer, which no item asks for yet",
            code: ErrorCode::Unsupported,
        },
        MODE_REFUSED,
    ],
};

/// `RenameChat`.
pub const RENAME_CHAT: RequestRow = RequestRow {
    request: "RenameChat",
    served_by: ServedBy::Engine,
    action: "Normalise the title (lifecycle::normalize_title: control and bidi characters \
             removed, whitespace collapsed, at most 200 characters); commit chat.renamed when \
             it differs. Allowed on archived chats.",
    calls: &[],
    writes: &[EventKind::ChatRenamed],
    later: &[],
    reply: "Accepted { pos: chat.renamed, or the last position when unchanged }",
    errors: &[ErrorCase {
        when: "the title is empty once normalised",
        code: ErrorCode::BadRequest,
    }],
};

/// `ArchiveChat`.
pub const ARCHIVE_CHAT: RequestRow = RequestRow {
    request: "ArchiveChat",
    served_by: ServedBy::Engine,
    action: "Commit chat.archived; with a session that is not ended, in the same commit: \
             journal its open items (as at a turn's end), void its open needs-you items \
             (SessionLost), end an open turn (usage with cost Lost, turn_ended Interrupted), \
             and commit session.ended. Drop the chat's rules and held inputs. Reply, then \
             shut a live session down gracefully; everything it sends after the commit, its \
             SessionEnded included, is ignored. The chat's directory is kept. Archiving an \
             archived chat journals nothing and replies Accepted.",
    calls: &[DriverCall::Shutdown],
    writes: &[
        EventKind::ChatArchived,
        EventKind::ItemCompleted,
        EventKind::NeedsYouVoided,
        EventKind::UsageRecorded,
        EventKind::TurnEnded,
        EventKind::SessionEnded,
    ],
    later: &[],
    reply: "Accepted { pos: chat.archived, or the last position when already archived }",
    errors: &[ErrorCase {
        when: "the chat's session is starting or resuming; retry after 500 ms",
        code: ErrorCode::Conflict,
    }],
};

/// `ReadTranscript`.
pub const READ_TRANSCRIPT: RequestRow = RequestRow {
    request: "ReadTranscript",
    served_by: ServedBy::Daemon,
    action: "Read a page with Reader::transcript_page. Pages hold completed items only; \
             streaming items reach the client through its transcript subscription.",
    calls: &[],
    writes: &[],
    later: &[],
    reply: "Transcript(page)",
    errors: &[ErrorCase {
        when: "the session does not exist",
        code: ErrorCode::NotFound,
    }],
};

/// `ReadBlob`.
pub const READ_BLOB: RequestRow = RequestRow {
    request: "ReadBlob",
    served_by: ServedBy::Daemon,
    action: "Read the chunk with BlobStore::read.",
    calls: &[],
    writes: &[],
    later: &[],
    reply: "Blob(chunk)",
    errors: &[ErrorCase {
        when: "no such blob",
        code: ErrorCode::NotFound,
    }],
};

/// `ClientPresence`.
pub const CLIENT_PRESENCE: RequestRow = RequestRow {
    request: "ClientPresence",
    served_by: ServedBy::Daemon,
    action: "Remember what the client shows, for notifications; nothing else yet.",
    calls: &[],
    writes: &[],
    later: &[],
    reply: "Done",
    errors: &[],
};

/// `Shutdown`.
pub const SHUTDOWN: RequestRow = RequestRow {
    request: "Shutdown",
    served_by: ServedBy::Daemon,
    action: "The server replies Done and starts the daemon's shutdown, which calls \
             EngineHandle::shutdown after the server stops accepting connections; the engine \
             then follows the shutdown sequence of the lifecycle module.",
    calls: &[DriverCall::Interrupt, DriverCall::Shutdown],
    writes: &[],
    later: &[
        EventKind::TurnEnded,
        EventKind::NeedsYouVoided,
        EventKind::SessionSuspended,
    ],
    reply: "Done, before the drain",
    errors: &[],
};

/// Every row, in the order of the summary table.
pub const ROWS: &[&RequestRow] = &[
    &START_CHAT,
    &SEND_MESSAGE,
    &INTERRUPT,
    &CONFIGURE_SESSION,
    &COMPACT,
    &ANSWER,
    &RENAME_CHAT,
    &ARCHIVE_CHAT,
    &READ_TRANSCRIPT,
    &READ_BLOB,
    &CLIENT_PRESENCE,
    &SHUTDOWN,
];

/// The row of a request.
#[must_use]
pub const fn row_for_request(request: &Request) -> &'static RequestRow {
    match request {
        Request::StartChat(_) => &START_CHAT,
        Request::SendMessage(_) => &SEND_MESSAGE,
        Request::Interrupt(_) => &INTERRUPT,
        Request::ConfigureSession(_) => &CONFIGURE_SESSION,
        Request::Compact(_) => &COMPACT,
        Request::Answer(_) => &ANSWER,
        Request::RenameChat(_) => &RENAME_CHAT,
        Request::ArchiveChat(_) => &ARCHIVE_CHAT,
        Request::ReadTranscript(_) => &READ_TRANSCRIPT,
        Request::ReadBlob(_) => &READ_BLOB,
        Request::ClientPresence(_) => &CLIENT_PRESENCE,
        Request::Shutdown(_) => &SHUTDOWN,
    }
}

/// The row of an engine command.
#[must_use]
pub const fn row_for_command(command: &ChatCommand) -> &'static RequestRow {
    match command {
        ChatCommand::Start(_) => &START_CHAT,
        ChatCommand::Send(_) => &SEND_MESSAGE,
        ChatCommand::Interrupt(_) => &INTERRUPT,
        ChatCommand::Configure(_) => &CONFIGURE_SESSION,
        ChatCommand::Compact(_) => &COMPACT,
        ChatCommand::Answer(_) => &ANSWER,
        ChatCommand::Rename(_) => &RENAME_CHAT,
        ChatCommand::Archive(_) => &ARCHIVE_CHAT,
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::{
        AgentKind, Answer, AnswerItem, BlobRead, ChatId, ClientPresence, CommandId, Compact,
        ConfigureSession, HostId, Interrupt, Message, ModelId, NeedsYouId, NeedsYouRef,
        PermissionDecision, PermissionMode, SendMessage, SessionConfig, SessionId, SessionRef,
        Sha256Digest, Shutdown, StartChat, Target, TranscriptWindow,
    };
    use uuid::Uuid;

    use super::*;
    use simmr_proto::{ArchiveChat, RenameChat};

    fn every_request() -> Vec<Request> {
        let command = CommandId::from_uuid(Uuid::nil());
        let chat = ChatId::from_uuid(Uuid::nil());
        vec![
            Request::StartChat(StartChat {
                command,
                host: HostId::LOCAL,
                config: SessionConfig {
                    agent: AgentKind::ClaudeCode,
                    model: ModelId("m".to_owned()),
                    effort: None,
                    mode: PermissionMode::AskFirst,
                },
                message: Message::text("hi"),
            }),
            Request::SendMessage(SendMessage {
                command,
                chat,
                message: Message::text("hi"),
            }),
            Request::Interrupt(Interrupt {
                command,
                target: Target::Chat(chat),
            }),
            Request::ConfigureSession(ConfigureSession {
                command,
                target: Target::Chat(chat),
                model: None,
                effort: None,
                mode: None,
            }),
            Request::Compact(Compact {
                command,
                target: Target::Chat(chat),
            }),
            Request::Answer(AnswerItem {
                command,
                item: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::from_uuid(Uuid::nil())),
                answer: Answer::Permission(PermissionDecision::AllowOnce),
            }),
            Request::RenameChat(RenameChat {
                command,
                chat,
                title: "t".to_owned(),
            }),
            Request::ArchiveChat(ArchiveChat { command, chat }),
            Request::ReadTranscript(TranscriptWindow {
                session: SessionRef::new(HostId::LOCAL, SessionId::from_uuid(Uuid::nil())),
                before: None,
                limit: 10,
            }),
            Request::ReadBlob(BlobRead {
                hash: Sha256Digest::from_bytes([0; 32]),
                offset: 0,
                len: 1,
            }),
            Request::ClientPresence(ClientPresence {
                focused: true,
                view: None,
            }),
            Request::Shutdown(Shutdown { restart: false }),
        ]
    }

    #[test]
    fn every_request_has_a_row_under_its_own_name() {
        let requests = every_request();
        for request in &requests {
            let row = row_for_request(request);
            assert_eq!(row.request, request.kind());
            let engine = ChatCommand::from_request(request.clone());
            assert_eq!(
                engine.is_ok(),
                row.served_by == ServedBy::Engine,
                "{}: the row and from_request agree on who serves it",
                row.request
            );
            if let Ok(command) = engine {
                assert_eq!(row_for_command(&command), row);
            }
        }
    }

    #[test]
    fn engine_only_commands_have_rows_too() {
        let command = CommandId::from_uuid(Uuid::nil());
        let chat = ChatId::from_uuid(Uuid::nil());
        let rename = ChatCommand::Rename(RenameChat {
            command,
            chat,
            title: "t".to_owned(),
        });
        let archive = ChatCommand::Archive(ArchiveChat { command, chat });
        for command in [rename, archive] {
            assert_eq!(row_for_command(&command).request, command.kind());
        }
    }

    #[test]
    fn the_row_list_is_complete_and_has_no_duplicates() {
        let mut names: Vec<_> = ROWS.iter().map(|row| row.request).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), ROWS.len());
        for request in every_request() {
            assert!(names.contains(&request.kind()));
        }
    }

    #[test]
    fn daemon_requests_write_nothing_themselves() {
        for row in ROWS.iter().filter(|row| row.served_by == ServedBy::Daemon) {
            assert!(row.writes.is_empty(), "{}", row.request);
        }
    }
}
