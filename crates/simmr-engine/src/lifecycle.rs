//! Sessions from start to end: starting, resuming, shutting down, recovering after a crash,
//! and what happens to open needs-you items on the way.
//!
//! # A chat's session
//!
//! A chat has at most one session at a time ([`Liveness`]). The engine starts one with the
//! chat's first message, resumes it with a later message when its process is gone, and
//! ends it for good only when the chat is archived.
//!
//! ```text
//!  Unstarted ──StartChat──▶ Starting ──handshake──▶ Live ──agent exits──▶ Lost
//!                              │                     │  ──shutdown─────▶ Suspended
//!                              └──start fails──▶ (chat not created)      │
//!  Suspended, Lost ──next message or compact──▶ Starting (resume) ──▶ Live
//!  any ──archive──▶ Ended
//! ```
//!
//! **Resume only on the next message.** A suspended or lost session is never resumed by
//! itself: not at start, not after a crash, not when a client opens the chat. The next
//! [`SendMessage`](simmr_proto::SendMessage) or [`Compact`](simmr_proto::Compact) resumes
//! it ([`before_input`]). That is the rule of the design's crash recovery for chats: they
//! stay idle with a marker, and nothing is re-sent.
//!
//! # Starting
//!
//! [`build_spec`] turns a chat into a [`SessionSpec`]:
//!
//! | Field | Value |
//! | --- | --- |
//! | `env` | the agent's [`AgentSetup::env`](crate::AgentSetup::env): resolved binary, captured login environment |
//! | `cwd` | [`EngineConfig::chat_dir`]: one directory per chat, so a resume finds the agent's own session files |
//! | `extra_dirs` | none (projects add their repositories later) |
//! | `native` | `New { id }` with a fresh UUID for a new session; `Resume { id }` with the journaled native id |
//! | `model`, `effort`, `mode` | the chat's next-turn config (`chat.config_set`, else `chat.created`) |
//! | `thinking` | [`EngineConfig::thinking`] |
//! | `system_append` | [`SpecHooks::system_append`]: the persona seam, empty until the persona exists |
//! | `mcp` | [`SpecHooks::mcp_servers`]: the `simmr` MCP seam, empty until the server exists |
//! | `extra_env` | [`SpecHooks::extra_env`]: empty |
//! | `labels` | the session and chat ids, for the driver's log lines |
//!
//! **The chat's directory** is prepared by [`prepare_chat_dir`] before every start and
//! every resume, not only the first: created with its missing parents, mode `0700`, and
//! refused when it is a symbolic link, so a link planted in the chats root cannot send an
//! agent to work elsewhere. A refusal is [`EngineError::ChatDirectory`](crate::EngineError::ChatDirectory)
//! and nothing is started. Archiving a chat never deletes its directory: the agent's
//! own session files and whatever the agent wrote there stay with the user.
//!
//! **What is journaled so a resume works:** `session.started { native_id }` (Simmr picks the
//! id, so it is known before the first turn), `session.resumed { native_id }` when it
//! changes, the chat's config, and the chat id that names its directory. Nothing else: the
//! agent keeps its own history, and Simmr replays none of it.
//!
//! # Shutdown
//!
//! [`EngineHandle::shutdown`](crate::EngineHandle::shutdown), after the server stopped
//! accepting connections:
//!
//! 1. Refuse new commands with [`EngineError::ShuttingDown`](crate::EngineError::ShuttingDown)
//!    and fail sends and starts waiting in the engine the same way.
//! 2. Interrupt every running turn. Keep handling events, so the turns' ends, withdrawals
//!    and usage are journaled as usual.
//! 3. After [`EngineConfig::shutdown_grace`] (15 s), for each turn still open journal its
//!    items, `session.usage_recorded` with cost `Lost` and `session.turn_ended {
//!    Interrupted }`; void open needs-you items (`SessionLost`).
//! 4. Journal `session.suspended` for every live session, then shut each down with
//!    [`Shutdown::Graceful`](simmr_driver::Shutdown::Graceful): the driver closes input,
//!    then signals the process group. Events after this point are dropped.
//! 5. Answer `shutdown`, and return the store from [`Engine::run`](crate::Engine::run); the
//!    daemon drops it, which checkpoints the write-ahead log.
//!
//! # Archiving
//!
//! - **While the session starts or resumes**: refused with
//!   [`EngineError::NotIdle`](crate::EngineError::NotIdle) (`Conflict`, retry after
//!   500 ms). The engine does not cancel a handshake in flight.
//! - **While a turn runs**: in the archive's commit the turn is journaled interrupted
//!   (its items, usage with cost `Lost`, `session.turn_ended { Interrupted }`), the
//!   session's open needs-you items are voided (`SessionLost`) and the session is
//!   journaled ended. Then the engine shuts it down gracefully.
//! - **Idle, suspended or lost**: the session is journaled ended in the same commit.
//!
//! # Stops the engine started
//!
//! After the engine itself stops a session (shutdown, archive) it ignores every later
//! event of that session, its `SessionEnded` included: the journal already says how the
//! session ended. Only a session that ends on its own is journaled from its
//! `SessionEnded` ([`events`](crate::events)).
//!
//! # Recovery after a crash
//!
//! At the start of [`Engine::run`](crate::Engine::run), before the handle is ready, in one
//! commit per session (actor engine):
//!
//! 1. Fold the journal into memory (chats, sessions, open items, rules, aggregate versions).
//! 2. For each session whose last state is `Ready`, `InTurn` or `Waiting`
//!    ([`recovered`] says `Lose`): end an open turn (`session.usage_recorded` with cost
//!    `Lost`, `session.turn_ended { Interrupted }`), void its open needs-you items
//!    (`SessionLost`), add a `DaemonRestarted` marker item, and journal `session.lost`.
//! 3. Suspended, lost and ended sessions stay as they are.
//!
//! Orphaned agent processes are killed before this by the daemon, from the `processes`
//! table ([`wiring`](crate::wiring)). Partial streaming text is lost; everything completed
//! is in the journal.
//!
//! # Open needs-you items when a session goes away
//!
//! | How the session ends | Items | Reason |
//! | --- | --- | --- |
//! | The agent withdraws a request (interrupt, or its own choice) | that item | `Withdrawn` |
//! | The turn ends with an item still open | that item | `Withdrawn` |
//! | The process exits, a shutdown or archive stops it | all of the session's open items | `SessionLost` |
//! | Recovery finds the session active | all of the session's open items | `SessionLost` |
//!
//! A resumed agent that still needs an answer asks again, which raises a new item.

use simmr_driver::{NativeSessionId, NativeStart, SessionLabels, SessionSpec};
use simmr_proto::{ChatId, Message, MessagePart, SessionConfig, SessionId, SessionState};

use crate::engine::{AgentSetup, EngineConfig, SpecHooks};

/// Where a chat's session is, as the engine tracks it in memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Liveness {
    /// The chat has no session yet.
    Unstarted,
    /// A start or resume is in progress; inputs wait for it.
    Starting,
    /// The agent process runs and the engine holds its control.
    Live,
    /// Stopped by a shutdown; the next input resumes it.
    Suspended,
    /// The process died, or the daemon restarted while it was active; the next input
    /// resumes it.
    Lost,
    /// Over for good: the chat was archived.
    Ended,
}

/// What the engine does with a chat's session before it can take an input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BeforeInput {
    /// Send to the live session.
    Use,
    /// Queue the input until the start in progress finishes.
    Wait,
    /// Start a new session.
    StartNew,
    /// Resume the session with this native id.
    Resume(NativeSessionId),
    /// Refuse: the chat's session ended for good.
    Refuse,
}

/// What to do before an input, by the session's liveness and its journaled native id.
///
/// A suspended or lost session without a native id cannot be resumed and gets a new one.
#[must_use]
pub fn before_input(liveness: Liveness, native: Option<&NativeSessionId>) -> BeforeInput {
    match liveness {
        Liveness::Live => BeforeInput::Use,
        Liveness::Starting => BeforeInput::Wait,
        Liveness::Unstarted => BeforeInput::StartNew,
        Liveness::Suspended | Liveness::Lost => {
            native.map_or(BeforeInput::StartNew, |id| BeforeInput::Resume(id.clone()))
        }
        Liveness::Ended => BeforeInput::Refuse,
    }
}

/// What recovery does with a session found in the journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Recovered {
    /// It was active when the daemon stopped: journal it lost, as step 2 of recovery says.
    Lose,
    /// Leave it, with this liveness.
    Keep(Liveness),
}

/// What recovery does with a session whose last journaled state is `state`.
#[must_use]
pub const fn recovered(state: SessionState) -> Recovered {
    match state {
        // `Starting` is never journaled; treat it like the active states if it ever is.
        SessionState::Starting
        | SessionState::Ready
        | SessionState::InTurn
        | SessionState::Waiting => Recovered::Lose,
        SessionState::Suspended => Recovered::Keep(Liveness::Suspended),
        SessionState::Lost => Recovered::Keep(Liveness::Lost),
        SessionState::Ended => Recovered::Keep(Liveness::Ended),
    }
}

/// What [`build_spec`] needs.
#[derive(Clone, Copy)]
pub struct SpecInput<'a> {
    /// The agent to run.
    pub agent: &'a AgentSetup,
    /// The engine's settings.
    pub config: &'a EngineConfig,
    /// The persona and MCP seams.
    pub hooks: &'a dyn SpecHooks,
    /// The chat.
    pub chat: ChatId,
    /// The session being started or resumed.
    pub session: SessionId,
    /// The chat's config for the next turn.
    pub chat_config: &'a SessionConfig,
    /// New or resume.
    pub native: &'a NativeStart,
}

impl std::fmt::Debug for SpecInput<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpecInput")
            .field("chat", &self.chat)
            .field("session", &self.session)
            .field("native", self.native)
            .finish_non_exhaustive()
    }
}

/// The spec a chat's session starts with. See the table in the
/// [module documentation](self).
#[must_use]
pub fn build_spec(input: SpecInput<'_>) -> SessionSpec {
    SessionSpec {
        env: input.agent.env.clone(),
        cwd: input.config.chat_dir(input.chat),
        extra_dirs: Vec::new(),
        native: input.native.clone(),
        model: Some(input.chat_config.model.clone()),
        effort: input.chat_config.effort,
        mode: input.chat_config.mode,
        thinking: input.config.thinking,
        system_append: input.hooks.system_append(input.chat),
        mcp: input.hooks.mcp_servers(input.chat, input.session),
        extra_env: input.hooks.extra_env(input.chat, input.session),
        labels: SessionLabels {
            session: Some(input.session),
            chat: Some(input.chat),
        },
    }
}

/// The most characters a title derived from a message has.
pub const TITLE_MAX_CHARS: usize = 60;

/// The most characters a title set by [`RenameChat`](simmr_proto::RenameChat) has.
pub const RENAME_MAX_CHARS: usize = 200;

/// A title as the engine journals it, or `None` when nothing is left.
///
/// The one rule for every title, derived or renamed: control characters (C0 and C1) and
/// bidirectional overrides and isolates (U+202A–U+202E, U+2066–U+2069) are removed,
/// whitespace runs (line breaks included) become one space, the ends are trimmed, and a
/// title longer than `max` characters is cut to `max` with an ellipsis as its last one.
/// A title therefore always fits on one line and cannot reorder the text around it.
#[must_use]
pub fn normalize_title(text: &str, max: usize) -> Option<String> {
    let mut title = String::with_capacity(text.len().min(max * 4));
    let mut space = false;
    for c in text.chars() {
        if c.is_whitespace() {
            space = !title.is_empty();
            continue;
        }
        if c.is_control() || is_bidi_control(c) {
            continue;
        }
        if space {
            title.push(' ');
            space = false;
        }
        title.push(c);
    }
    if title.is_empty() || max == 0 {
        return None;
    }
    if title.chars().count() > max {
        title = title.chars().take(max - 1).collect();
        title.truncate(title.trim_end().len());
        title.push('…');
    }
    Some(title)
}

/// Whether `c` overrides or isolates the direction of the text around it.
const fn is_bidi_control(c: char) -> bool {
    matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
}

/// Makes sure a chat's directory exists and is a real directory, before a session starts
/// or resumes in it.
///
/// Creates it and its missing parents with mode `0700`. An existing directory is used as
/// it is.
///
/// # Errors
///
/// An I/O error when it cannot be created, or when the path is a symbolic link or not a
/// directory; nothing is started then.
pub fn prepare_chat_dir(path: &std::path::Path) -> std::io::Result<()> {
    if let Some(found) = existing_entry(path)? {
        return check_dir(&found);
    }
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)?;
    match existing_entry(path)? {
        Some(found) => check_dir(&found),
        None => Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
    }
}

fn existing_entry(path: &std::path::Path) -> std::io::Result<Option<std::fs::Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(found) => Ok(Some(found)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn check_dir(found: &std::fs::Metadata) -> std::io::Result<()> {
    if found.file_type().is_symlink() {
        return Err(std::io::Error::other(
            "the chat's directory is a symbolic link",
        ));
    }
    if !found.is_dir() {
        return Err(std::io::Error::from(std::io::ErrorKind::NotADirectory));
    }
    Ok(())
}

/// The title of a chat whose first message has no text.
pub const UNTITLED: &str = "New chat";

/// A new chat's title: the first line of its first message's text with anything left once
/// normalised ([`normalize_title`] with [`TITLE_MAX_CHARS`]), or [`UNTITLED`].
#[must_use]
pub fn title_from(message: &Message) -> String {
    let line = message
        .parts
        .iter()
        .filter_map(|part| match part {
            MessagePart::Text { text } => Some(text.as_str()),
            MessagePart::Image { .. }
            | MessagePart::File { .. }
            | MessagePart::Skill { .. }
            | MessagePart::Annotation(_) => None,
        })
        .flat_map(str::lines)
        .find_map(|line| normalize_title(line, TITLE_MAX_CHARS));
    line.unwrap_or_else(|| UNTITLED.to_owned())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use simmr_driver::{
        AgentVersion, FakeDriver, FakeScript, HostEnv, ThinkingDisplay, VersionPolicy,
    };
    use simmr_proto::{AgentKind, Effort, ModelId, PermissionMode};
    use uuid::Uuid;

    use super::*;
    use crate::engine::NoHooks;

    #[test]
    fn only_a_message_resumes_and_only_with_a_native_id() {
        let id = NativeSessionId::new("abc");
        assert_eq!(before_input(Liveness::Live, Some(&id)), BeforeInput::Use);
        assert_eq!(before_input(Liveness::Starting, None), BeforeInput::Wait);
        assert_eq!(
            before_input(Liveness::Unstarted, None),
            BeforeInput::StartNew
        );
        assert_eq!(
            before_input(Liveness::Lost, Some(&id)),
            BeforeInput::Resume(id.clone())
        );
        assert_eq!(
            before_input(Liveness::Suspended, Some(&id)),
            BeforeInput::Resume(id)
        );
        assert_eq!(before_input(Liveness::Lost, None), BeforeInput::StartNew);
        assert_eq!(before_input(Liveness::Ended, None), BeforeInput::Refuse);
    }

    #[test]
    fn active_sessions_are_lost_after_a_crash() {
        for state in [
            SessionState::Ready,
            SessionState::InTurn,
            SessionState::Waiting,
        ] {
            assert_eq!(recovered(state), Recovered::Lose);
        }
        assert_eq!(
            recovered(SessionState::Suspended),
            Recovered::Keep(Liveness::Suspended)
        );
        assert_eq!(
            recovered(SessionState::Ended),
            Recovered::Keep(Liveness::Ended)
        );
    }

    #[test]
    fn specs_come_from_the_chat_and_its_directory() {
        let agent = AgentSetup {
            driver: Arc::new(FakeDriver::new(FakeScript::default())),
            env: HostEnv {
                binary: PathBuf::from("/usr/bin/claude"),
                vars: simmr_driver::EnvVars::new(),
            },
            policy: VersionPolicy {
                floor: AgentVersion::new(0, 0, 0),
                highest_tested: AgentVersion::new(0, 0, 0),
            },
        };
        let config = EngineConfig::new("laptop", "/data/chats");
        let chat = ChatId::from_uuid(Uuid::from_u128(7));
        let session = SessionId::from_uuid(Uuid::from_u128(8));
        let chat_config = SessionConfig {
            agent: AgentKind::ClaudeCode,
            model: ModelId("model-a".to_owned()),
            effort: Some(Effort::High),
            mode: PermissionMode::AcceptEdits,
        };
        let native = NativeStart::Resume {
            id: NativeSessionId::new("n-1"),
        };
        let spec = build_spec(SpecInput {
            agent: &agent,
            config: &config,
            hooks: &NoHooks,
            chat,
            session,
            chat_config: &chat_config,
            native: &native,
        });
        assert_eq!(spec.cwd, config.chat_dir(chat));
        assert_eq!(spec.native, native);
        assert_eq!(spec.model, Some(ModelId("model-a".to_owned())));
        assert_eq!(spec.effort, Some(Effort::High));
        assert_eq!(spec.mode, PermissionMode::AcceptEdits);
        assert_eq!(spec.thinking, ThinkingDisplay::Summary);
        assert!(spec.system_append.is_empty() && spec.mcp.is_empty());
        assert_eq!(spec.labels.chat, Some(chat));
    }

    #[test]
    fn titles_come_from_the_first_line() {
        assert_eq!(
            title_from(&Message::text("\n  Fix the VAT rounding \nplease")),
            "Fix the VAT rounding"
        );
        assert_eq!(title_from(&Message::text("   ")), UNTITLED);
        let long = "a".repeat(100);
        let title = title_from(&Message::text(long));
        assert_eq!(title.chars().count(), TITLE_MAX_CHARS);
        assert!(title.ends_with('…'));
        assert_eq!(
            title_from(&Message::text("\u{202E}\u{7}\nreal\u{2066} title")),
            "real title"
        );
    }

    #[test]
    fn titles_lose_control_and_bidi_characters_and_keep_one_line() {
        assert_eq!(
            normalize_title("  a\tb\r\n\u{85}c\u{1b}[31m  ", RENAME_MAX_CHARS).as_deref(),
            Some("a b c[31m")
        );
        assert_eq!(
            normalize_title("evil\u{202E}gpj.exe\u{2069}", RENAME_MAX_CHARS).as_deref(),
            Some("evilgpj.exe")
        );
        assert_eq!(normalize_title("\u{202D}\u{0} \n", RENAME_MAX_CHARS), None);
        let long = "x".repeat(300);
        let renamed = normalize_title(&long, RENAME_MAX_CHARS).unwrap();
        assert_eq!(renamed.chars().count(), RENAME_MAX_CHARS);
        assert!(renamed.ends_with('…'));
    }

    #[test]
    fn a_chat_directory_is_created_private_and_reused() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("chats").join("one");
        prepare_chat_dir(&dir).unwrap();
        assert!(dir.is_dir());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&dir).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
        }
        std::fs::write(dir.join("kept"), "x").unwrap();
        prepare_chat_dir(&dir).unwrap();
        assert!(
            dir.join("kept").exists(),
            "an existing directory is kept as it is"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_chat_directory_that_is_a_link_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let elsewhere = root.path().join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        let dir = root.path().join("chat");
        std::os::unix::fs::symlink(&elsewhere, &dir).unwrap();
        assert!(prepare_chat_dir(&dir).is_err());

        let file = root.path().join("file");
        std::fs::write(&file, "x").unwrap();
        assert!(prepare_chat_dir(&file).is_err());
    }
}
