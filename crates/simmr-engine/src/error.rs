//! What the engine fails with, and how each failure reaches a client.

use simmr_driver::{DriverError, Unavailable};
use simmr_proto::{
    AgentKind, ChatId, CommandId, ErrorCode, MessageError, NeedsYouRef, PermissionMode, ProtoError,
    Retry,
};
use simmr_store::StoreError;

/// Why a command failed, or why the engine stopped.
///
/// Messages are safe to show: they name ids, kinds and modes, never message text, answers
/// or paths. [`EngineError::to_proto`] turns an error into what the client receives.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EngineError {
    /// No chat has this id.
    #[error("no chat {0}")]
    UnknownChat(ChatId),
    /// The chat was archived and takes no more commands but a rename.
    #[error("chat {0} is archived")]
    ChatArchived(ChatId),
    /// No needs-you item has this id.
    #[error("no needs-you item {}", .0.id)]
    UnknownItem(NeedsYouRef),
    /// The item was already answered or voided: the first answer won, or the agent
    /// withdrew the request. The later answer is never sent to the agent.
    #[error("the item was already {state}")]
    Stale {
        /// The item.
        item: NeedsYouRef,
        /// What closed it.
        state: StaleState,
    },
    /// The command needs the chat to be idle and a turn is running, or a start is.
    #[error("chat {0} is busy")]
    NotIdle(ChatId),
    /// The agent does not support this permission mode, so the engine refuses it rather
    /// than run in a mode the user did not choose.
    #[error("the agent does not support the {mode:?} permission mode")]
    ModeRefused {
        /// The mode asked for.
        mode: PermissionMode,
    },
    /// The agent, or this version of Simmr, cannot do this.
    #[error("{0} is not supported")]
    Unsupported(&'static str),
    /// The message cannot be delivered: empty, or with a part this version does not send.
    #[error(transparent)]
    Message(#[from] MessageError),
    /// The answer does not fit the item: another kind, the wrong number of answers, an
    /// option that does not exist, or a rule matcher that does not cover the request.
    #[error("the answer does not fit the item: {0}")]
    AnswerMismatch(&'static str),
    /// A chat title that is empty once trimmed.
    #[error("the title is empty")]
    EmptyTitle,
    /// The command id was used before for a different command.
    #[error("command {0} was used for a different request")]
    CommandReused(CommandId),
    /// No driver is set up for this agent.
    #[error("{0:?} is not set up on this machine")]
    UnknownAgent(AgentKind),
    /// The agent cannot be used: not installed, too old, or its version unreadable.
    #[error("{agent:?} cannot be used: {reason}")]
    AgentUnavailable {
        /// The agent.
        agent: AgentKind,
        /// Why.
        reason: Unavailable,
    },
    /// The agent is installed but not signed in. Sign-in happens in the agent's own flow.
    #[error("{0:?} is not signed in")]
    SignedOut(AgentKind),
    /// A driver call failed in a way the command cannot recover from.
    #[error("{context}")]
    Driver {
        /// What the engine was doing, such as "starting the session".
        context: &'static str,
        /// The driver's error.
        #[source]
        source: DriverError,
    },
    /// The store failed. Nothing of the input was kept.
    #[error("the journal could not be written or read")]
    Store(#[from] StoreError),
    /// The engine is shutting down and takes no new commands.
    #[error("the engine is shutting down")]
    ShuttingDown,
    /// The engine task is gone: it finished or panicked.
    #[error("the engine has stopped")]
    Stopped,
    /// The behaviour is specified but not built yet.
    #[error("{0} is not implemented yet")]
    NotImplemented(&'static str),
}

/// How a needs-you item was closed before a late answer arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StaleState {
    /// Someone answered it first.
    Answered,
    /// It was voided: withdrawn by the agent, or its session went away.
    Voided,
}

impl std::fmt::Display for StaleState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Answered => "answered",
            Self::Voided => "withdrawn",
        })
    }
}

impl EngineError {
    /// The protocol error code a client gets for this error.
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::UnknownChat(_) | Self::UnknownItem(_) => ErrorCode::NotFound,
            Self::ChatArchived(_)
            | Self::Stale { .. }
            | Self::NotIdle(_)
            | Self::CommandReused(_) => ErrorCode::Conflict,
            Self::ModeRefused { .. } | Self::Unsupported(_) | Self::NotImplemented(_) => {
                ErrorCode::Unsupported
            }
            Self::Message(MessageError::UnsupportedPart { .. }) => ErrorCode::Unsupported,
            Self::Message(_) | Self::AnswerMismatch(_) | Self::EmptyTitle => ErrorCode::BadRequest,
            Self::UnknownAgent(_) | Self::AgentUnavailable { .. } | Self::SignedOut(_) => {
                ErrorCode::AgentUnavailable
            }
            Self::Driver { source, .. } => match source {
                DriverError::Unavailable(_) => ErrorCode::AgentUnavailable,
                DriverError::Unsupported(_) | DriverError::NotImplemented { .. } => {
                    ErrorCode::Unsupported
                }
                _ => ErrorCode::Internal,
            },
            Self::ShuttingDown | Self::Stopped => ErrorCode::ShuttingDown,
            Self::Store(_) => ErrorCode::Internal,
        }
    }

    /// The error as a client receives it.
    ///
    /// Internal errors get a fresh incident id. The error and its source chain are logged
    /// once here with that id, and the client sees only a generic message and the id, so
    /// a store or driver detail never reaches a client.
    #[must_use]
    pub fn to_proto(&self) -> ProtoError {
        let code = self.code();
        if code == ErrorCode::Internal {
            let incident = uuid::Uuid::now_v7().to_string();
            tracing::warn!(incident = %incident, error = %ErrorChain(self), "a command failed");
            return ProtoError {
                incident: Some(incident),
                ..ProtoError::new(code, "the daemon hit an internal error")
            };
        }
        let error = match self {
            Self::Message(err) => ProtoError::from(*err),
            _ => ProtoError::new(code, self.to_string()),
        };
        match self {
            Self::NotIdle(_) => error.with_retry(Retry::After { ms: 500 }),
            _ => error,
        }
    }
}

impl From<EngineError> for ProtoError {
    fn from(err: EngineError) -> Self {
        err.to_proto()
    }
}

/// Formats an error with its sources, for the one log line an internal error gets.
struct ErrorChain<'a>(&'a (dyn std::error::Error + 'static));

impl std::fmt::Display for ErrorChain<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)?;
        let mut source = self.0.source();
        while let Some(err) = source {
            write!(f, ": {err}")?;
            source = err.source();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::{HostId, NeedsYouId};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn errors_map_to_the_codes_the_table_names() {
        let chat = ChatId::from_uuid(Uuid::nil());
        let item = NeedsYouRef::new(HostId::LOCAL, NeedsYouId::from_uuid(Uuid::nil()));
        let cases = [
            (EngineError::UnknownChat(chat), ErrorCode::NotFound),
            (EngineError::UnknownItem(item), ErrorCode::NotFound),
            (
                EngineError::Stale {
                    item,
                    state: StaleState::Voided,
                },
                ErrorCode::Conflict,
            ),
            (EngineError::NotIdle(chat), ErrorCode::Conflict),
            (
                EngineError::ModeRefused {
                    mode: PermissionMode::FullAccess,
                },
                ErrorCode::Unsupported,
            ),
            (
                EngineError::AgentUnavailable {
                    agent: AgentKind::ClaudeCode,
                    reason: Unavailable::NotInstalled,
                },
                ErrorCode::AgentUnavailable,
            ),
            (
                EngineError::SignedOut(AgentKind::ClaudeCode),
                ErrorCode::AgentUnavailable,
            ),
            (
                EngineError::Driver {
                    context: "starting the session",
                    source: DriverError::Unavailable(Unavailable::UnknownVersion),
                },
                ErrorCode::AgentUnavailable,
            ),
            (
                EngineError::Message(MessageError::Empty),
                ErrorCode::BadRequest,
            ),
            (EngineError::ShuttingDown, ErrorCode::ShuttingDown),
        ];
        for (error, code) in cases {
            assert_eq!(error.to_proto().code, code, "{error}");
        }
    }

    #[test]
    fn internal_errors_hide_their_detail_behind_an_incident() {
        let error = EngineError::Driver {
            context: "sending the message",
            source: DriverError::Protocol("unexpected line from /home/someone".to_owned()),
        };
        let proto = error.to_proto();
        assert_eq!(proto.code, ErrorCode::Internal);
        assert!(proto.incident.is_some());
        assert!(!proto.message.contains("/home"));
    }

    #[test]
    fn a_busy_chat_says_when_to_retry() {
        let proto = EngineError::NotIdle(ChatId::from_uuid(Uuid::nil())).to_proto();
        assert_eq!(proto.retry, Retry::After { ms: 500 });
    }
}
