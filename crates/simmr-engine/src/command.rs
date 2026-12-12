//! Commands the engine takes from clients, and who sent them.

use simmr_proto::{
    AnswerItem, Answerer, ChatId, CommandId, Compact, ConfigureSession, DeviceId, Interrupt,
    Request, SendMessage, StartChat, Target,
};
use simmr_store::{Actor, DeviceRef};

/// A command for the engine: a client request that changes a chat or its session.
///
/// Built from a [`Request`] with [`ChatCommand::from_request`]. [`ChatCommand::Rename`]
/// and [`ChatCommand::Archive`] have no request in the protocol yet; see
/// [`requests`](crate::requests).
///
/// May hold a secret, inside [`ChatCommand::Answer`]: it does not implement `Serialize`,
/// and its `Debug` output is redacted by [`SecretString`](simmr_proto::SecretString).
/// Never log one with `{:?}`; log [`ChatCommand::kind`] and ids.
#[derive(Clone, Debug, PartialEq)]
pub enum ChatCommand {
    /// Start a chat with its first message.
    Start(StartChat),
    /// Send a message to a chat.
    Send(SendMessage),
    /// Stop the running turn.
    Interrupt(Interrupt),
    /// Change model, effort or permission mode, applied between turns.
    Configure(ConfigureSession),
    /// Compact the conversation now.
    Compact(Compact),
    /// Answer a needs-you item.
    Answer(AnswerItem),
    /// Give a chat a new title.
    Rename(RenameChat),
    /// Take a chat out of the sidebar and end its session for good.
    Archive(ArchiveChat),
}

/// Body of [`ChatCommand::Rename`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RenameChat {
    /// Idempotency key.
    pub command: CommandId,
    /// The chat.
    pub chat: ChatId,
    /// The new title; trimmed, and refused when empty.
    pub title: String,
}

/// Body of [`ChatCommand::Archive`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArchiveChat {
    /// Idempotency key.
    pub command: CommandId,
    /// The chat.
    pub chat: ChatId,
}

impl ChatCommand {
    /// Takes the requests the engine serves; gives every other request back unchanged, for
    /// the daemon to serve ([`requests`](crate::requests) says which is which).
    ///
    /// # Errors
    ///
    /// The request itself, when the engine does not serve it.
    pub fn from_request(request: Request) -> Result<Self, Request> {
        match request {
            Request::StartChat(body) => Ok(Self::Start(body)),
            Request::SendMessage(body) => Ok(Self::Send(body)),
            Request::Interrupt(body) => Ok(Self::Interrupt(body)),
            Request::ConfigureSession(body) => Ok(Self::Configure(body)),
            Request::Compact(body) => Ok(Self::Compact(body)),
            Request::Answer(body) => Ok(Self::Answer(body)),
            other @ (Request::ReadTranscript(_)
            | Request::ReadBlob(_)
            | Request::ClientPresence(_)
            | Request::Shutdown(_)) => Err(other),
        }
    }

    /// The command's idempotency key.
    #[must_use]
    pub const fn command(&self) -> CommandId {
        match self {
            Self::Start(c) => c.command,
            Self::Send(c) => c.command,
            Self::Interrupt(c) => c.command,
            Self::Configure(c) => c.command,
            Self::Compact(c) => c.command,
            Self::Answer(c) => c.command,
            Self::Rename(c) => c.command,
            Self::Archive(c) => c.command,
        }
    }

    /// The command's name, for logs. Never its content.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Start(_) => "StartChat",
            Self::Send(_) => "SendMessage",
            Self::Interrupt(_) => "Interrupt",
            Self::Configure(_) => "ConfigureSession",
            Self::Compact(_) => "Compact",
            Self::Answer(_) => "Answer",
            Self::Rename(_) => "RenameChat",
            Self::Archive(_) => "ArchiveChat",
        }
    }

    /// The chat the command acts on; `None` for a start, which creates one, and for an
    /// answer, whose chat comes from the item.
    #[must_use]
    pub const fn chat(&self) -> Option<ChatId> {
        match self {
            Self::Send(c) => Some(c.chat),
            Self::Interrupt(Interrupt {
                target: Target::Chat(chat),
                ..
            })
            | Self::Configure(ConfigureSession {
                target: Target::Chat(chat),
                ..
            })
            | Self::Compact(Compact {
                target: Target::Chat(chat),
                ..
            }) => Some(*chat),
            Self::Rename(c) => Some(c.chat),
            Self::Archive(c) => Some(c.chat),
            Self::Start(_) | Self::Answer(_) => None,
        }
    }
}

/// Who sent a command: the user, on one of their clients.
///
/// The daemon derives it from the connection's role. Agents never send commands: their
/// roles may not send any request the engine serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Origin {
    /// The desktop app.
    Desktop,
    /// `simmrd ctl`.
    Ctl,
    /// A paired phone.
    Phone(DeviceId),
}

impl Origin {
    /// The journal actor of events the command causes directly.
    #[must_use]
    pub const fn actor(self) -> Actor {
        Actor::User {
            device: match self {
                Self::Desktop => DeviceRef::Desktop,
                Self::Ctl => DeviceRef::Ctl,
                Self::Phone(device) => DeviceRef::Phone(device),
            },
        }
    }

    /// Who answered, as a needs-you item records it.
    #[must_use]
    pub const fn answerer(self) -> Answerer {
        match self {
            Self::Desktop => Answerer::Desktop,
            Self::Ctl => Answerer::Ctl,
            Self::Phone(device) => Answerer::Phone(device),
        }
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::{AgentKind, HostId, Message, ModelId, PermissionMode, SessionConfig};
    use uuid::Uuid;

    use super::*;

    fn id() -> CommandId {
        CommandId::from_uuid(Uuid::from_u128(5))
    }

    #[test]
    fn chat_requests_become_commands_and_the_rest_stay_requests() {
        let start = Request::StartChat(StartChat {
            command: id(),
            host: HostId::LOCAL,
            config: SessionConfig {
                agent: AgentKind::ClaudeCode,
                model: ModelId("m".to_owned()),
                effort: None,
                mode: PermissionMode::AskFirst,
            },
            message: Message::text("hi"),
        });
        let command = ChatCommand::from_request(start).unwrap();
        assert_eq!(command.kind(), "StartChat");
        assert_eq!(command.command(), id());
        assert_eq!(command.chat(), None);

        let shutdown = Request::Shutdown(simmr_proto::Shutdown { restart: false });
        assert!(ChatCommand::from_request(shutdown).is_err());
    }

    #[test]
    fn origins_record_the_device() {
        assert_eq!(Origin::Ctl.answerer(), Answerer::Ctl);
        assert_eq!(
            Origin::Desktop.actor(),
            Actor::User {
                device: DeviceRef::Desktop
            }
        );
    }
}
