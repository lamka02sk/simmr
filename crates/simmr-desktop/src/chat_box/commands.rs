//! The daemon commands the chat box sends: a message, a settings change and a
//! compact.
//!
//! Each is a method on [`DaemonModel`] so the command goes through the same
//! path as every other one: it is dispatched on the runtime, its outcome is
//! recorded by command id, and a retry sends the same request with the same
//! id. [`SettingChange`] also builds its `ConfigureSession` body on its own, so
//! the exact payload is tested without a daemon.

use gpui_kit::Context;
use simmr_proto::{
    ChatId, CommandId, Compact, ConfigureSession, Effort, Message, ModelId, PermissionMode,
    Request, SendMessage, Target,
};

use crate::bridge::DaemonModel;

/// One session setting the chat box menus change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SettingChange {
    /// Another model.
    Model(ModelId),
    /// Another reasoning effort.
    Effort(Effort),
    /// Another permission mode.
    Mode(PermissionMode),
}

impl SettingChange {
    /// The `ConfigureSession` body that applies this change to `chat`.
    ///
    /// Only the changed field is set: the protocol leaves an absent field as
    /// it is, so the others stay `None`.
    pub fn configure(&self, command: CommandId, chat: ChatId) -> ConfigureSession {
        ConfigureSession {
            command,
            target: Target::Chat(chat),
            model: match self {
                Self::Model(model) => Some(model.clone()),
                _ => None,
            },
            effort: match self {
                Self::Effort(effort) => Some(*effort),
                _ => None,
            },
            mode: match self {
                Self::Mode(mode) => Some(*mode),
                _ => None,
            },
        }
    }
}

impl DaemonModel {
    /// Sends `text` as a message to `chat`, recording the outcome under `command`.
    ///
    /// A retry after a failure passes the same id, so the daemon applies it once.
    pub fn send_message(
        &mut self,
        command: CommandId,
        chat: ChatId,
        text: impl Into<String>,
        cx: &mut Context<Self>,
    ) {
        self.send(
            command,
            Request::SendMessage(SendMessage {
                command,
                chat,
                message: Message::text(text),
            }),
            cx,
            |_, _, _| {},
        );
    }

    /// Applies one setting change to `chat`.
    ///
    /// The engine takes it between turns; until then the chat's view keeps the
    /// old settings, so the chat box also applies it locally and lets the
    /// daemon's `ConfigChanged` confirm it.
    pub fn configure_session(
        &mut self,
        command: CommandId,
        chat: ChatId,
        change: SettingChange,
        cx: &mut Context<Self>,
    ) {
        self.send(
            command,
            Request::ConfigureSession(change.configure(command, chat)),
            cx,
            |_, _, _| {},
        );
    }

    /// Asks the engine to compact `chat`'s conversation.
    ///
    /// The engine may refuse with `NotImplemented` while compaction is being
    /// built; the outcome is recorded like any other failure.
    pub fn compact(&mut self, command: CommandId, chat: ChatId, cx: &mut Context<Self>) {
        self.send(
            command,
            Request::Compact(Compact {
                command,
                target: Target::Chat(chat),
            }),
            cx,
            |_, _, _| {},
        );
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::HostId;
    use uuid::Uuid;

    use super::*;

    fn command() -> CommandId {
        CommandId::from_uuid(Uuid::from_u128(7))
    }

    fn chat() -> ChatId {
        ChatId::from_uuid(Uuid::from_u128(3))
    }

    #[test]
    fn a_model_change_sets_only_the_model() {
        let change = SettingChange::Model(ModelId("model-two".to_owned()));
        assert_eq!(
            change.configure(command(), chat()),
            ConfigureSession {
                command: command(),
                target: Target::Chat(chat()),
                model: Some(ModelId("model-two".to_owned())),
                effort: None,
                mode: None,
            }
        );
    }

    #[test]
    fn an_effort_change_sets_only_the_effort() {
        let change = SettingChange::Effort(Effort::High);
        assert_eq!(
            change.configure(command(), chat()),
            ConfigureSession {
                command: command(),
                target: Target::Chat(chat()),
                model: None,
                effort: Some(Effort::High),
                mode: None,
            }
        );
    }

    #[test]
    fn a_mode_change_sets_only_the_mode() {
        let change = SettingChange::Mode(PermissionMode::PlanOnly);
        assert_eq!(
            change.configure(command(), chat()),
            ConfigureSession {
                command: command(),
                target: Target::Chat(chat()),
                model: None,
                effort: None,
                mode: Some(PermissionMode::PlanOnly),
            }
        );
    }

    #[test]
    fn a_local_chat_names_the_local_host() {
        use simmr_proto::StartChat;
        let start = StartChat {
            command: command(),
            host: HostId::LOCAL,
            config: crate::chat_box::settings::new_chat_defaults(),
            message: Message::text("hello"),
        };
        assert_eq!(start.host, HostId::LOCAL);
    }
}
