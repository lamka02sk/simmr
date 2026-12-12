//! The chat's status: what the open chat is doing, in one word.

use simmr_proto::{EndReason, ItemBody, Marker, SessionState};

/// What the chat's status line says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatStatus {
    /// Nothing is running and nothing waits.
    Idle,
    /// A turn is running.
    Working,
    /// The turn waits on an answer from the user.
    NeedsYou,
    /// The last turn was stopped.
    Stopped,
    /// Something failed, or the session is gone.
    Error,
}

impl ChatStatus {
    /// The word the status line shows.
    pub fn label(self) -> &'static str {
        match self {
            Self::Idle => "ready",
            Self::Working => "working",
            Self::NeedsYou => "needs you",
            Self::Stopped => "stopped",
            Self::Error => "error",
        }
    }

    /// Whether a turn may be running, which is when Stop is offered.
    pub fn can_stop(self) -> bool {
        matches!(self, Self::Working | Self::NeedsYou)
    }
}

/// What the status is derived from.
#[derive(Clone, Copy, Debug, Default)]
pub struct StatusInput<'a> {
    /// Where the session is in its life, once one started.
    pub session: Option<SessionState>,
    /// Whether an open needs-you item waits for an answer.
    pub needs_you: bool,
    /// Whether an interrupt was sent and its reply has not arrived.
    pub interrupt_pending: bool,
    /// Why the chat's subscription ended, if it did.
    pub ended: Option<EndReason>,
    /// The last transcript item's body.
    pub last: Option<&'a ItemBody>,
}

/// Derives the status: an answer wins, then a running turn, then the last item.
pub fn status(input: StatusInput<'_>) -> ChatStatus {
    if input.needs_you {
        return ChatStatus::NeedsYou;
    }
    if input.interrupt_pending {
        return ChatStatus::Working;
    }
    match input.session {
        Some(SessionState::InTurn) => return ChatStatus::Working,
        Some(SessionState::Waiting) => return ChatStatus::NeedsYou,
        Some(SessionState::Lost | SessionState::Ended) => return ChatStatus::Error,
        _ => {}
    }
    if input.ended.is_some() {
        return ChatStatus::Error;
    }
    match input.last {
        Some(ItemBody::Error { .. }) => ChatStatus::Error,
        Some(ItemBody::Marker(Marker::Interrupted)) => ChatStatus::Stopped,
        _ => ChatStatus::Idle,
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::SessionState;

    use super::*;

    fn with(session: Option<SessionState>, last: Option<&ItemBody>) -> ChatStatus {
        status(StatusInput {
            session,
            last,
            ..StatusInput::default()
        })
    }

    #[test]
    fn a_turn_running_is_working_and_one_waiting_needs_you() {
        assert_eq!(with(Some(SessionState::InTurn), None), ChatStatus::Working);
        assert_eq!(
            with(Some(SessionState::Waiting), None),
            ChatStatus::NeedsYou
        );
        assert_eq!(with(Some(SessionState::Ready), None), ChatStatus::Idle);
        assert_eq!(with(Some(SessionState::Lost), None), ChatStatus::Error);
        assert!(ChatStatus::Working.can_stop());
        assert!(!ChatStatus::Idle.can_stop());
    }

    #[test]
    fn an_open_item_wins_over_the_session_state() {
        let open = status(StatusInput {
            session: Some(SessionState::InTurn),
            needs_you: true,
            ..StatusInput::default()
        });
        assert_eq!(open, ChatStatus::NeedsYou);
    }

    #[test]
    fn a_pending_interrupt_reads_as_working() {
        let pending = status(StatusInput {
            session: Some(SessionState::Ready),
            interrupt_pending: true,
            ..StatusInput::default()
        });
        assert_eq!(pending, ChatStatus::Working);
    }

    #[test]
    fn the_last_item_says_stopped_or_error_when_the_session_is_quiet() {
        let interrupted = ItemBody::Marker(Marker::Interrupted);
        assert_eq!(
            with(Some(SessionState::Ready), Some(&interrupted)),
            ChatStatus::Stopped
        );
        let error = ItemBody::Error {
            message: "the agent left".to_owned(),
        };
        assert_eq!(
            with(Some(SessionState::Ready), Some(&error)),
            ChatStatus::Error
        );
        let ended = status(StatusInput {
            ended: Some(simmr_proto::EndReason::NotFound),
            ..StatusInput::default()
        });
        assert_eq!(ended, ChatStatus::Error);
    }
}
