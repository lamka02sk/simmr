//! The chat box's view model: the draft, the command in flight, the compact
//! action and the settings the menus edit.
//!
//! It holds no GPUI state, so each rule is tested directly;
//! [`ChatBox`](super::ChatBox) renders it, forwards the text area's events and
//! turns what it returns into daemon commands.

use simmr_proto::{
    ChatId, CommandId, Compact, HostId, Message, Request, SendMessage, SessionConfig, StartChat,
};

use super::commands::SettingChange;
use super::settings::SessionSettings;

/// What the box asks the daemon to do for one send.
#[derive(Clone, Debug, PartialEq)]
pub enum Send {
    /// The first message of a chat: start it with these settings.
    Start(StartChat),
    /// A message into the open chat.
    Message {
        /// The command's id.
        command: CommandId,
        /// The chat it goes to.
        chat: ChatId,
        /// The text it carries.
        text: String,
    },
}

impl Send {
    /// The request this send turns into.
    pub fn request(&self) -> Request {
        match self {
            Self::Start(start) => Request::StartChat(start.clone()),
            Self::Message {
                command,
                chat,
                text,
            } => Request::SendMessage(SendMessage {
                command: *command,
                chat: *chat,
                message: Message::text(text.clone()),
            }),
        }
    }
}

/// Where the last send is in its life.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum SendState {
    /// Nothing is waiting: nothing was sent, or the last one was accepted.
    #[default]
    Idle,
    /// The daemon has not answered yet.
    Pending {
        /// The command's id.
        command: CommandId,
        /// The text sent, kept to compare against the draft.
        text: String,
        /// Whether a turn was running when it was sent.
        queued: bool,
    },
    /// The daemon refused it; the text stayed in the box.
    Failed {
        /// The command's id, reused by a retry.
        command: CommandId,
        /// The text sent.
        text: String,
        /// Whether a turn was running when it was sent.
        queued: bool,
        /// Why it failed.
        error: String,
    },
}

/// Where the last compact is in its life.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum CompactState {
    /// Nothing compacted yet.
    #[default]
    Idle,
    /// The daemon has not answered yet.
    Pending(CommandId),
    /// It refused; the id is kept for a retry.
    Failed {
        /// The command's id.
        command: CommandId,
        /// Why it failed.
        error: String,
    },
    /// It was accepted.
    Accepted,
}

/// The state of one chat box, for one chat at a time.
pub struct ComposerModel {
    chat: Option<ChatId>,
    draft: String,
    settings: SessionSettings,
    send: SendState,
    compact: CompactState,
}

impl ComposerModel {
    /// A model for `chat` (None is the New chat box) holding `draft`.
    pub fn new(chat: Option<ChatId>, draft: impl Into<String>) -> Self {
        Self {
            chat,
            draft: draft.into(),
            settings: SessionSettings::default(),
            send: SendState::Idle,
            compact: CompactState::Idle,
        }
    }

    /// The chat the box writes to; None is the New chat box.
    pub fn chat(&self) -> Option<ChatId> {
        self.chat
    }

    /// Points the model at another chat with the draft that chat holds.
    ///
    /// A command still waiting on the previous chat is forgotten: its outcome
    /// belongs to that chat's box, and this one starts clean.
    pub fn follow(&mut self, chat: Option<ChatId>, draft: impl Into<String>) {
        if self.chat == chat {
            return;
        }
        self.chat = chat;
        self.draft = draft.into();
        self.send = SendState::Idle;
        self.compact = CompactState::Idle;
    }

    /// The text in the box.
    pub fn draft(&self) -> &str {
        &self.draft
    }

    /// Replaces the draft, as typed.
    pub fn set_draft(&mut self, draft: impl Into<String>) {
        self.draft = draft.into();
    }

    /// The settings the menus show.
    pub fn settings(&self) -> &SessionSettings {
        &self.settings
    }

    /// Replaces the settings, for example from the chat's view.
    pub fn set_settings(&mut self, settings: SessionSettings) {
        self.settings = settings;
    }

    /// Applies a menu choice to the shown settings.
    pub fn apply_setting(&mut self, change: &SettingChange) {
        self.settings.apply(change);
    }

    /// The config a new chat starts with.
    pub fn start_config(&self) -> SessionConfig {
        self.settings.config()
    }

    /// Whether a send is possible: there is text and none is waiting.
    pub fn can_send(&self) -> bool {
        !self.draft.trim().is_empty() && !matches!(self.send, SendState::Pending { .. })
    }

    /// The last send's state.
    pub fn send_state(&self) -> &SendState {
        &self.send
    }

    /// Whether the last send joined a running turn.
    pub fn queued(&self) -> bool {
        matches!(
            &self.send,
            SendState::Pending { queued: true, .. } | SendState::Failed { queued: true, .. }
        )
    }

    /// Why the last send failed, until another one replaces it.
    pub fn send_error(&self) -> Option<&str> {
        match &self.send {
            SendState::Failed { error, .. } => Some(error),
            _ => None,
        }
    }

    /// Takes the draft to send, if there is one, and marks it pending.
    ///
    /// `running` says whether a turn is running in the chat, so the box can
    /// say the message joins it. A retry of a failed send reuses its command id
    /// and so applies once.
    pub fn send(&mut self, running: bool) -> Option<Send> {
        if !self.can_send() {
            return None;
        }
        let text = self.draft.trim_end().to_owned();
        let command = match &self.send {
            SendState::Failed {
                command,
                text: failed,
                ..
            } if failed == &text => *command,
            _ => CommandId::generate(),
        };
        self.send = SendState::Pending {
            command,
            text: text.clone(),
            queued: running,
        };
        match self.chat {
            Some(chat) => Some(Send::Message {
                command,
                chat,
                text,
            }),
            None => Some(Send::Start(StartChat {
                command,
                host: HostId::LOCAL,
                config: self.start_config(),
                message: Message::text(text),
            })),
        }
    }

    /// Records that `command` was accepted.
    ///
    /// Clears the draft when it still holds the text sent, and returns
    /// whether it did: text typed after sending is kept.
    pub fn accepted(&mut self, command: CommandId) -> bool {
        let SendState::Pending {
            command: pending,
            text,
            ..
        } = &self.send
        else {
            return false;
        };
        if *pending != command {
            return false;
        }
        let cleared = self.draft.trim_end() == text;
        if cleared {
            self.draft.clear();
        }
        self.send = SendState::Idle;
        cleared
    }

    /// Records that `command` failed, keeping the draft and the id for a retry.
    pub fn failed(&mut self, command: CommandId, error: impl Into<String>) {
        if let SendState::Pending {
            command: pending,
            text,
            queued,
        } = &self.send
            && *pending == command
        {
            self.send = SendState::Failed {
                command,
                text: text.clone(),
                queued: *queued,
                error: error.into(),
            };
        }
    }

    /// The compact to send, if a chat is open and none is waiting.
    ///
    /// A retry of a failed compact reuses its command id.
    pub fn compact(&mut self) -> Option<Compact> {
        let chat = self.chat?;
        let command = match &self.compact {
            CompactState::Pending(_) => return None,
            CompactState::Failed { command, .. } => *command,
            CompactState::Idle | CompactState::Accepted => CommandId::generate(),
        };
        self.compact = CompactState::Pending(command);
        Some(Compact {
            command,
            target: simmr_proto::Target::Chat(chat),
        })
    }

    /// The last compact's state.
    pub fn compact_state(&self) -> &CompactState {
        &self.compact
    }

    /// Records that `command` was accepted.
    pub fn compact_accepted(&mut self, command: CommandId) {
        if self.compact == CompactState::Pending(command) {
            self.compact = CompactState::Accepted;
        }
    }

    /// Records that `command` failed, keeping the id for a retry.
    pub fn compact_failed(&mut self, command: CommandId, error: impl Into<String>) {
        if self.compact == CompactState::Pending(command) {
            self.compact = CompactState::Failed {
                command,
                error: error.into(),
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use simmr_proto::{Effort, ModelId, PermissionMode};
    use uuid::Uuid;

    use super::*;
    use crate::chat_box::settings::new_chat_defaults;

    fn chat() -> ChatId {
        ChatId::from_uuid(Uuid::from_u128(9))
    }

    fn command() -> CommandId {
        CommandId::from_uuid(Uuid::from_u128(4))
    }

    #[test]
    fn send_is_refused_when_empty_or_waiting() {
        let mut model = ComposerModel::new(Some(chat()), "");
        assert!(!model.can_send());
        assert_eq!(model.send(false), None, "empty text sends nothing");

        model.set_draft("  hello \n");
        assert!(model.can_send());
        assert!(model.send(false).is_some());
        assert!(!model.can_send(), "a waiting send blocks another");
        assert_eq!(model.send(false), None);
    }

    #[test]
    fn whitespace_only_is_not_a_message() {
        let mut model = ComposerModel::new(None, " \n\t ");
        assert!(!model.can_send());
        assert_eq!(model.send(false), None);
    }

    /// The command a send carries.
    fn sent_command(send: &Send) -> CommandId {
        match send {
            Send::Start(start) => start.command,
            Send::Message { command, .. } => *command,
        }
    }

    #[test]
    fn the_draft_is_kept_until_the_send_is_accepted() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        let Some(sent) = model.send(false) else {
            panic!("a send");
        };
        assert_eq!(model.draft(), "hello", "still there while waiting");

        model.failed(sent_command(&sent), "no connection");
        assert_eq!(model.draft(), "hello", "kept on failure");
        assert_eq!(model.send_error(), Some("no connection"));

        // The retry reuses the id, so the daemon applies it once.
        let Some(retry) = model.send(false) else {
            panic!("a retry");
        };
        assert_eq!(sent_command(&retry), sent_command(&sent));

        assert!(model.accepted(sent_command(&retry)));
        assert_eq!(model.draft(), "");
        assert_eq!(model.send_state(), &SendState::Idle);
        assert_eq!(model.send_error(), None);
    }

    #[test]
    fn text_typed_after_sending_is_not_cleared() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        let Some(sent) = model.send(false) else {
            panic!("a send");
        };
        model.set_draft("hello, more");
        assert!(!model.accepted(sent_command(&sent)));
        assert_eq!(model.draft(), "hello, more");
    }

    #[test]
    fn an_outcome_for_another_command_is_ignored() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        assert!(model.send(false).is_some());
        assert!(!model.accepted(command()));
        assert!(matches!(model.send_state(), SendState::Pending { .. }));
        model.failed(command(), "not mine");
        assert_eq!(model.send_error(), None);
    }

    #[test]
    fn a_send_while_a_turn_runs_is_queued() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        assert!(model.send(true).is_some());
        assert!(model.queued());
    }

    #[test]
    fn a_new_chat_sends_the_defaults() {
        let mut model = ComposerModel::new(None, "first words");
        let Some(send) = model.send(false) else {
            panic!("a start");
        };
        let Send::Start(start) = &send else {
            panic!("a start");
        };
        assert_eq!(start.host, HostId::LOCAL);
        assert_eq!(start.config, new_chat_defaults());
        assert_eq!(start.message, Message::text("first words"));
        assert_eq!(send.request(), Request::StartChat(start.clone()));
    }

    #[test]
    fn a_message_names_the_chat_and_the_text() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        let Some(send) = model.send(false) else {
            panic!("a message");
        };
        let command = sent_command(&send);
        assert_eq!(
            send.request(),
            Request::SendMessage(SendMessage {
                command,
                chat: chat(),
                message: Message::text("hello"),
            })
        );
    }

    #[test]
    fn a_menu_choice_reaches_the_config() {
        let mut model = ComposerModel::new(None, "");
        model.apply_setting(&SettingChange::Effort(Effort::Low));
        model.apply_setting(&SettingChange::Mode(PermissionMode::PlanOnly));
        model.apply_setting(&SettingChange::Model(ModelId("model-two".to_owned())));
        let config = model.start_config();
        assert_eq!(config.effort, Some(Effort::Low));
        assert_eq!(config.mode, PermissionMode::PlanOnly);
        assert_eq!(config.model, ModelId("model-two".to_owned()));
    }

    #[test]
    fn following_another_chat_swaps_the_draft_and_forgets_the_send() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        assert!(model.send(false).is_some());
        model.follow(None, "new chat draft");
        assert_eq!(model.chat(), None);
        assert_eq!(model.draft(), "new chat draft");
        assert_eq!(model.send_state(), &SendState::Idle);
        // The same chat keeps everything, as the route change re-reads it.
        model.set_draft("kept");
        model.follow(None, "ignored");
        assert_eq!(model.draft(), "kept");
    }

    #[test]
    fn compact_walks_its_states_and_retries_the_same_id() {
        let mut model = ComposerModel::new(None, "");
        assert_eq!(model.compact(), None, "no chat, nothing to compact");

        model.follow(Some(chat()), "");
        let Some(compact) = model.compact() else {
            panic!("a compact");
        };
        assert_eq!(
            model.compact_state(),
            &CompactState::Pending(compact.command)
        );
        assert_eq!(model.compact(), None, "one at a time");

        model.compact_failed(compact.command, "not implemented yet");
        assert_eq!(
            model.compact_state(),
            &CompactState::Failed {
                command: compact.command,
                error: "not implemented yet".to_owned(),
            }
        );

        let Some(retry) = model.compact() else {
            panic!("a retry");
        };
        assert_eq!(retry.command, compact.command, "the retry reuses the id");
        model.compact_accepted(retry.command);
        assert_eq!(model.compact_state(), &CompactState::Accepted);
    }

    #[test]
    fn many_sends_get_distinct_ids() {
        let mut ids = HashSet::new();
        for n in 0..50 {
            let mut model = ComposerModel::new(Some(chat()), format!("message {n}"));
            let Some(send) = model.send(false) else {
                panic!("a send");
            };
            ids.insert(sent_command(&send));
        }
        assert_eq!(ids.len(), 50);
    }
}
