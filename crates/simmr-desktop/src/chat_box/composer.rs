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
///
/// The chat it went to is part of the state: the box follows the daemon's
/// selection, and a reply can arrive after the user moved on.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum SendState {
    /// Nothing is waiting: nothing was sent, or the last one was accepted.
    #[default]
    Idle,
    /// The daemon has not answered yet.
    Pending {
        /// The command's id.
        command: CommandId,
        /// The chat it went to; None is the New chat box.
        chat: Option<ChatId>,
        /// The text sent, kept to compare against the draft.
        text: String,
    },
    /// The daemon refused it; the text stayed in the box.
    Failed {
        /// The command's id, reused by a retry.
        command: CommandId,
        /// The chat it went to; None is the New chat box.
        chat: Option<ChatId>,
        /// The text sent.
        text: String,
        /// Why it failed.
        error: String,
    },
}

/// What an accepted send leaves behind, so the caller can clear what it stored.
#[derive(Clone, Debug, PartialEq)]
pub struct AcceptedSend {
    /// The chat the message went to; None is the New chat box.
    pub chat: Option<ChatId>,
    /// The text sent.
    pub text: String,
    /// Whether the box was showing that chat and cleared its draft.
    pub cleared: bool,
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
    /// The chat whose running turn a sent message joined, until it ends.
    queued_chat: Option<ChatId>,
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
            queued_chat: None,
        }
    }

    /// The chat the box writes to; None is the New chat box.
    pub fn chat(&self) -> Option<ChatId> {
        self.chat
    }

    /// Points the model at another chat with the draft that chat holds.
    ///
    /// A send still waiting is kept: its reply names its chat, and an accepted
    /// one clears that chat's stored draft even after the user moved on. The
    /// settings of the chat being left are dropped with it, so the New chat
    /// box always shows the defaults.
    pub fn follow(&mut self, chat: Option<ChatId>, draft: impl Into<String>) {
        if self.chat == chat {
            return;
        }
        self.chat = chat;
        self.draft = draft.into();
        self.compact = CompactState::Idle;
        if chat.is_none() {
            self.settings = SessionSettings::default();
        }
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

    /// Whether a sent message waits behind the running turn of the open chat.
    ///
    /// It holds after the daemon accepts the message: what it waits for is the
    /// turn, not the reply.
    pub fn queued(&self) -> bool {
        self.chat.is_some() && self.queued_chat == self.chat
    }

    /// The running turn of the open chat ended, so nothing is queued behind it.
    pub fn turn_ended(&mut self) {
        if self.queued_chat == self.chat {
            self.queued_chat = None;
        }
    }

    /// Why the last send failed, until another one replaces it.
    ///
    /// Only for the chat it went to: a failure in another chat is not shown
    /// here.
    pub fn send_error(&self) -> Option<&str> {
        match &self.send {
            SendState::Failed {
                error,
                chat: failed,
                ..
            } if *failed == self.chat => Some(error),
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
        if running && let Some(chat) = self.chat {
            self.queued_chat = Some(chat);
        }
        self.send = SendState::Pending {
            command,
            chat: self.chat,
            text: text.clone(),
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
    /// Returns the chat and text it carried. The draft is cleared only when
    /// the box still shows that chat and holds exactly the text sent: text
    /// typed after sending, or another chat's draft, is kept.
    pub fn accepted(&mut self, command: CommandId) -> Option<AcceptedSend> {
        let SendState::Pending {
            command: pending,
            chat,
            text,
        } = &self.send
        else {
            return None;
        };
        if *pending != command {
            return None;
        }
        let chat = *chat;
        let text = text.clone();
        let cleared = self.chat == chat && self.draft.trim_end() == text;
        if cleared {
            self.draft.clear();
        }
        self.send = SendState::Idle;
        Some(AcceptedSend {
            chat,
            text,
            cleared,
        })
    }

    /// Records that `command` failed, keeping the draft and the id for a retry.
    pub fn failed(&mut self, command: CommandId, error: impl Into<String>) {
        if let SendState::Pending {
            command: pending,
            chat,
            text,
        } = &self.send
            && *pending == command
        {
            self.send = SendState::Failed {
                command,
                chat: *chat,
                text: text.clone(),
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

    fn other_chat() -> ChatId {
        ChatId::from_uuid(Uuid::from_u128(10))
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

        let accepted = model.accepted(sent_command(&retry)).expect("an accept");
        assert!(accepted.cleared);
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
        let accepted = model.accepted(sent_command(&sent)).expect("an accept");
        assert!(!accepted.cleared);
        assert_eq!(model.draft(), "hello, more");
    }

    #[test]
    fn an_outcome_for_another_command_is_ignored() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        assert!(model.send(false).is_some());
        assert!(model.accepted(command()).is_none());
        assert!(matches!(model.send_state(), SendState::Pending { .. }));
        model.failed(command(), "not mine");
        assert_eq!(model.send_error(), None);
    }

    #[test]
    fn a_send_while_a_turn_runs_is_queued() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        assert!(model.send(true).is_some());
        assert!(model.queued());
        // The hint outlives the daemon's reply: the turn is what it waits for.
        model.turn_ended();
        assert!(!model.queued());
    }

    #[test]
    fn a_queued_send_belongs_to_its_chat() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        assert!(model.send(true).is_some());
        model.follow(Some(other_chat()), String::new());
        assert!(!model.queued(), "another chat does not show it");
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
    fn following_another_chat_swaps_the_draft_and_keeps_the_waiting_send() {
        let mut model = ComposerModel::new(Some(chat()), "hello");
        let Some(sent) = model.send(false) else {
            panic!("a send");
        };
        model.follow(Some(other_chat()), "other draft");
        assert_eq!(model.chat(), Some(other_chat()));
        assert_eq!(model.draft(), "other draft");
        assert!(matches!(model.send_state(), SendState::Pending { .. }));
        // The reply still knows where the message went.
        let accepted = model.accepted(sent_command(&sent)).expect("an accept");
        assert_eq!(accepted.chat, Some(chat()));
        assert!(!accepted.cleared, "another chat is showing");
        // The same chat keeps everything, as the route change re-reads it.
        model.set_draft("kept");
        model.follow(Some(other_chat()), "ignored");
        assert_eq!(model.draft(), "kept");
    }

    #[test]
    fn a_new_chat_starts_from_the_defaults() {
        let mut model = ComposerModel::new(Some(chat()), "");
        model.apply_setting(&SettingChange::Effort(Effort::Low));
        model.apply_setting(&SettingChange::Mode(PermissionMode::PlanOnly));
        model.follow(None, String::new());
        assert_eq!(model.settings(), &SessionSettings::default());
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
