//! Requests a client sends, the replies it gets, and who may send what.

use serde::{Deserialize, Serialize};

use crate::answer::AnswerItem;
use crate::handshake::{ClientRole, Grant};
use crate::ids::{ChatId, CommandId, HostId, ItemIdx, JournalPos, SessionRef, Sha256Digest};
use crate::message::Message;
use crate::session::{Effort, ModelId, PermissionMode, SessionConfig};
use crate::transcript::TranscriptItem;

/// A request. Each variant wraps one body type; the reply type is listed on each.
///
/// Wire-only: never embed it in a journal event, a snapshot or a delta, because
/// [`Request::Answer`] can carry a password. Journal what the request did instead.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Request {
    /// Starts a chat. Replies [`Reply::Created`].
    StartChat(StartChat),
    /// Sends a message to a chat. Replies [`Reply::Accepted`].
    SendMessage(SendMessage),
    /// Stops the running turn. Replies [`Reply::Accepted`].
    Interrupt(Interrupt),
    /// Changes model, effort or permission mode. Applied between turns. Replies
    /// [`Reply::Accepted`].
    ConfigureSession(ConfigureSession),
    /// Compacts the conversation. Replies [`Reply::Accepted`].
    Compact(Compact),
    /// Answers a needs-you item. Replies [`Reply::Accepted`], or a conflict when it was
    /// already answered or voided.
    Answer(AnswerItem),
    /// Gives a chat a new title. Replies [`Reply::Accepted`].
    RenameChat(RenameChat),
    /// Takes a chat out of the sidebar and ends its session for good. Replies
    /// [`Reply::Accepted`].
    ArchiveChat(ArchiveChat),
    /// Reads older transcript items. Replies [`Reply::Transcript`].
    ReadTranscript(TranscriptWindow),
    /// Reads part of a blob. Replies [`Reply::Blob`].
    ReadBlob(BlobRead),
    /// Tells the daemon what the user is looking at, so it does not notify about it.
    /// Replies [`Reply::Done`].
    ClientPresence(ClientPresence),
    /// Stops the daemon, or restarts it. Replies [`Reply::Done`] before it drains.
    Shutdown(Shutdown),
}

impl Request {
    /// The variant's name, for logs. Never the content: a request can carry a secret.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::StartChat(_) => "StartChat",
            Self::SendMessage(_) => "SendMessage",
            Self::Interrupt(_) => "Interrupt",
            Self::ConfigureSession(_) => "ConfigureSession",
            Self::Compact(_) => "Compact",
            Self::Answer(_) => "Answer",
            Self::RenameChat(_) => "RenameChat",
            Self::ArchiveChat(_) => "ArchiveChat",
            Self::ReadTranscript(_) => "ReadTranscript",
            Self::ReadBlob(_) => "ReadBlob",
            Self::ClientPresence(_) => "ClientPresence",
            Self::Shutdown(_) => "Shutdown",
        }
    }

    /// The idempotency key of a request that changes a chat or a session; `None` for reads,
    /// presence and shutdown, which are safe to repeat.
    #[must_use]
    pub const fn command(&self) -> Option<CommandId> {
        match self {
            Self::StartChat(r) => Some(r.command),
            Self::SendMessage(r) => Some(r.command),
            Self::Interrupt(r) => Some(r.command),
            Self::ConfigureSession(r) => Some(r.command),
            Self::Compact(r) => Some(r.command),
            Self::Answer(r) => Some(r.command),
            Self::RenameChat(r) => Some(r.command),
            Self::ArchiveChat(r) => Some(r.command),
            Self::ReadTranscript(_)
            | Self::ReadBlob(_)
            | Self::ClientPresence(_)
            | Self::Shutdown(_) => None,
        }
    }

    /// Who may send this request. The daemon checks it before anything else.
    #[must_use]
    pub const fn access(&self) -> Access {
        const CONTROL: &[ClientRole] = &[ClientRole::Desktop, ClientRole::Ctl];
        const READ: &[ClientRole] = &[ClientRole::Desktop, ClientRole::Ctl, ClientRole::Phone];
        match self {
            Self::StartChat(_)
            | Self::SendMessage(_)
            | Self::Interrupt(_)
            | Self::ConfigureSession(_)
            | Self::Compact(_)
            | Self::RenameChat(_)
            | Self::ArchiveChat(_)
            | Self::Shutdown(_) => Access::roles(CONTROL),
            Self::Answer(item) if item.answer.carries_secret() => Access {
                // `ctl` is for debugging and never handles passwords.
                roles: &[ClientRole::Desktop, ClientRole::Phone],
                phone_grants: &[Grant::AnswerPrompts, Grant::TypePasswords],
            },
            Self::Answer(_) => Access {
                roles: READ,
                phone_grants: &[Grant::AnswerPrompts],
            },
            Self::ReadTranscript(_) | Self::ReadBlob(_) => Access::roles(READ),
            Self::ClientPresence(_) => Access::roles(&[ClientRole::Desktop, ClientRole::Phone]),
        }
    }
}

/// Who may send a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Access {
    /// Roles allowed to send it.
    pub roles: &'static [ClientRole],
    /// Every grant a phone needs on top of its role; empty when the role is enough.
    pub phone_grants: &'static [Grant],
}

impl Access {
    const fn roles(roles: &'static [ClientRole]) -> Self {
        Self {
            roles,
            phone_grants: &[],
        }
    }

    /// Whether a client with `role`, holding `grants`, may send the request.
    #[must_use]
    pub fn allows(&self, role: ClientRole, grants: &[Grant]) -> bool {
        if !self.roles.contains(&role) {
            return false;
        }
        role != ClientRole::Phone || self.phone_grants.iter().all(|grant| grants.contains(grant))
    }
}

/// Body of [`Request::StartChat`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StartChat {
    /// Idempotency key.
    pub command: CommandId,
    /// The host to run the agent on.
    pub host: HostId,
    /// Agent, model, effort and mode.
    pub config: SessionConfig,
    /// The first message.
    pub message: Message,
}

/// Body of [`Request::SendMessage`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SendMessage {
    /// Idempotency key.
    pub command: CommandId,
    /// The chat.
    pub chat: ChatId,
    /// The message. Sent during a turn, it joins that turn where the agent allows it.
    pub message: Message,
}

/// What a session-level request acts on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Target {
    /// The session behind a chat.
    Chat(ChatId),
}

/// Body of [`Request::Interrupt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Interrupt {
    /// Idempotency key.
    pub command: CommandId,
    /// Whose turn to stop.
    pub target: Target,
}

/// Body of [`Request::ConfigureSession`]. Absent fields stay as they are.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigureSession {
    /// Idempotency key.
    pub command: CommandId,
    /// Which session.
    pub target: Target,
    /// New model.
    pub model: Option<ModelId>,
    /// New effort.
    pub effort: Option<Effort>,
    /// New permission mode.
    pub mode: Option<PermissionMode>,
}

/// Body of [`Request::Compact`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compact {
    /// Idempotency key.
    pub command: CommandId,
    /// Which session.
    pub target: Target,
}

/// Body of [`Request::RenameChat`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameChat {
    /// Idempotency key.
    pub command: CommandId,
    /// The chat.
    pub chat: ChatId,
    /// The new title. The daemon removes control characters, collapses whitespace and
    /// refuses a title that is empty after that.
    pub title: String,
}

/// Body of [`Request::ArchiveChat`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveChat {
    /// Idempotency key.
    pub command: CommandId,
    /// The chat.
    pub chat: ChatId,
}

/// Body of [`Request::ReadTranscript`]: a page of items before a point.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptWindow {
    /// The session.
    pub session: SessionRef,
    /// Return items before this one; the newest items when absent.
    pub before: Option<ItemIdx>,
    /// The most items to return.
    pub limit: u32,
}

/// A page of transcript items, the reply to [`Request::ReadTranscript`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TranscriptPage {
    /// Items in order.
    pub items: Vec<TranscriptItem>,
    /// Whether older items exist.
    pub more_before: bool,
}

/// Body of [`Request::ReadBlob`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRead {
    /// The blob.
    pub hash: Sha256Digest,
    /// First byte to read.
    pub offset: u64,
    /// Bytes to read, at most [`BlobRead::MAX_LEN`].
    pub len: u32,
}

impl BlobRead {
    /// Largest chunk one read returns.
    pub const MAX_LEN: u32 = 1024 * 1024;
}

/// Part of a blob, the reply to [`Request::ReadBlob`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobChunk {
    /// The blob.
    pub hash: Sha256Digest,
    /// Where the chunk starts.
    pub offset: u64,
    /// Size of the whole blob.
    pub total: u64,
    /// The bytes.
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
}

/// Body of [`Request::ClientPresence`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientPresence {
    /// Whether the client's window has focus.
    pub focused: bool,
    /// What it shows.
    pub view: Option<View>,
}

/// A screen a client shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum View {
    /// A chat.
    Chat(ChatId),
}

/// Body of [`Request::Shutdown`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shutdown {
    /// Start again after draining, for example after an upgrade.
    pub restart: bool,
}

/// A successful reply.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Reply {
    /// The command was journaled at `pos`.
    Accepted {
        /// Journal position of the command's first event. A subscription whose `as_of` has
        /// reached it shows the result.
        pos: JournalPos,
        /// Whether it has taken effect.
        delivery: Delivery,
    },
    /// An entity was created.
    Created {
        /// The new entity.
        id: AnyId,
        /// Journal position of its creation.
        pos: JournalPos,
    },
    /// Reply to [`Request::ReadTranscript`].
    Transcript(TranscriptPage),
    /// Reply to [`Request::ReadBlob`].
    Blob(BlobChunk),
    /// Done, nothing to report.
    Done,
}

/// Whether an accepted command has taken effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Delivery {
    /// It has.
    Applied,
    /// It waits for a host that is not connected.
    PendingHost(HostId),
}

/// The id of any entity a request can create.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AnyId {
    /// A chat.
    Chat(ChatId),
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::answer::{Answer, PermissionDecision, SecretScope};
    use crate::ids::{NeedsYouId, NeedsYouRef};
    use crate::secret::SecretString;

    fn answer(answer: Answer) -> Request {
        Request::Answer(AnswerItem {
            command: CommandId::from_uuid(Uuid::nil()),
            item: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::from_uuid(Uuid::nil())),
            answer,
        })
    }

    #[test]
    fn phones_answer_prompts_only_with_the_grant() {
        let access = answer(Answer::Permission(PermissionDecision::AllowOnce)).access();
        assert!(access.allows(ClientRole::Desktop, &[]));
        assert!(access.allows(ClientRole::Ctl, &[]));
        assert!(!access.allows(ClientRole::Phone, &[]));
        assert!(access.allows(ClientRole::Phone, &[Grant::AnswerPrompts]));
        assert!(!access.allows(ClientRole::Mcp, &[]));
        assert!(!access.allows(ClientRole::Peer, &[]));
    }

    #[test]
    fn passwords_need_their_own_grant_and_never_come_from_ctl_or_agents() {
        let access = answer(Answer::Password {
            secret: SecretString::new("x".to_owned()),
            scope: SecretScope::ThisCommand,
        })
        .access();
        assert!(access.allows(ClientRole::Desktop, &[]));
        assert!(!access.allows(ClientRole::Ctl, &[]));
        assert!(!access.allows(ClientRole::Phone, &[]));
        assert!(!access.allows(ClientRole::Phone, &[Grant::AnswerPrompts]));
        assert!(!access.allows(ClientRole::Phone, &[Grant::TypePasswords]));
        assert!(access.allows(
            ClientRole::Phone,
            &[Grant::AnswerPrompts, Grant::TypePasswords]
        ));
        assert!(!access.allows(ClientRole::Mcp, &[]));
        assert!(!access.allows(ClientRole::Askpass, &[]));
    }

    #[test]
    fn agents_cannot_drive_chats() {
        let request = Request::Interrupt(Interrupt {
            command: CommandId::from_uuid(Uuid::nil()),
            target: Target::Chat(ChatId::from_uuid(Uuid::nil())),
        });
        let access = request.access();
        for role in [
            ClientRole::Mcp,
            ClientRole::Askpass,
            ClientRole::Peer,
            ClientRole::Phone,
        ] {
            assert!(!access.allows(role, &[Grant::AnswerPrompts]), "{role:?}");
        }
        assert!(access.allows(ClientRole::Desktop, &[]));
    }

    #[test]
    fn only_control_clients_rename_or_archive() {
        let chat = ChatId::from_uuid(Uuid::nil());
        let command = CommandId::from_uuid(Uuid::from_u128(3));
        for request in [
            Request::RenameChat(RenameChat {
                command,
                chat,
                title: "t".to_owned(),
            }),
            Request::ArchiveChat(ArchiveChat { command, chat }),
        ] {
            assert_eq!(request.command(), Some(command));
            let access = request.access();
            assert!(access.allows(ClientRole::Desktop, &[]));
            assert!(access.allows(ClientRole::Ctl, &[]));
            for role in [ClientRole::Phone, ClientRole::Mcp, ClientRole::Peer] {
                assert!(!access.allows(role, &[Grant::AnswerPrompts]), "{role:?}");
            }
        }
    }

    #[test]
    fn mutating_requests_carry_a_command_id() {
        let request = Request::Compact(Compact {
            command: CommandId::from_uuid(Uuid::from_u128(9)),
            target: Target::Chat(ChatId::from_uuid(Uuid::nil())),
        });
        assert_eq!(
            request.command(),
            Some(CommandId::from_uuid(Uuid::from_u128(9)))
        );
        assert_eq!(
            Request::Shutdown(Shutdown { restart: false }).command(),
            None
        );
    }
}
