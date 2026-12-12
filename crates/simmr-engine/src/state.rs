//! A chat's state as the sidebar and the chat header show it, and which topics each change
//! reaches.
//!
//! # Chat state
//!
//! Derived, never stored: [`chat_activity`] from the number of open needs-you items of the
//! chat and the state of its session, both read from the projections, so a rebuild
//! reproduces it and the store's reader and the engine agree.
//!
//! | Open items | Session state | Activity |
//! | --- | --- | --- |
//! | at least one | any | `NeedsYou` |
//! | none | `InTurn`, `Waiting` | `Working` |
//! | none | `Starting`, `Ready`, `Suspended`, `Lost`, `Ended`, no session | `Idle` |
//!
//! `Starting` is never journaled (a session is recorded once its agent answered), so a chat
//! whose first session is starting has no session row yet and shows `Idle` for that moment;
//! its `StartChat` has not been answered either.
//!
//! The session moves between those states through these events (the `sessions`
//! projection):
//!
//! | Event | Session state |
//! | --- | --- |
//! | `session.started`, `session.resumed` | `Ready` |
//! | `session.turn_started` | `InTurn` |
//! | `needs_you.raised` with a place | `Waiting` |
//! | `needs_you.answered`, `needs_you.voided` | `InTurn` again once none of its items is open |
//! | `session.turn_ended` | `Ready` |
//! | `session.suspended`, `session.lost`, `session.ended` | `Suspended`, `Lost`, `Ended` |
//!
//! # Which topics change
//!
//! [`topics_for_event`] says which topics each journaled event can change, through the
//! projection [`Change`]s the store reports; [`topics_for_change`] says which topics the
//! hub re-reads for each change. Live deltas name their topic themselves
//! ([`LiveDelta::topic`](crate::LiveDelta::topic)). A sidebar row changes with its chat's
//! title, activity time and activity, so turn starts and ends, answers and new items move
//! it; streaming text never does.

use simmr_proto::{ChatActivity, SessionState};
use simmr_store::{Change, EventKind};

/// A topic kind, without its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TopicKind {
    /// [`Topic::Sidebar`](simmr_proto::Topic::Sidebar).
    Sidebar,
    /// [`Topic::Chat`](simmr_proto::Topic::Chat).
    Chat,
    /// [`Topic::Transcript`](simmr_proto::Topic::Transcript).
    Transcript,
    /// [`Topic::Agents`](simmr_proto::Topic::Agents).
    Agents,
}

/// A chat's activity, from its open needs-you items and its session's state.
#[must_use]
pub const fn chat_activity(open_needs_you: u32, session: Option<SessionState>) -> ChatActivity {
    if open_needs_you > 0 {
        return ChatActivity::NeedsYou;
    }
    match session {
        Some(SessionState::InTurn | SessionState::Waiting) => ChatActivity::Working,
        Some(
            SessionState::Starting
            | SessionState::Ready
            | SessionState::Suspended
            | SessionState::Lost
            | SessionState::Ended,
        )
        | None => ChatActivity::Idle,
    }
}

/// The topics a projection change makes the hub re-read.
#[must_use]
pub const fn topics_for_change(change: &Change) -> &'static [TopicKind] {
    match change {
        Change::Chat(_) | Change::ChatArchived(_) => &[TopicKind::Sidebar, TopicKind::Chat],
        Change::Session(_) => &[TopicKind::Sidebar, TopicKind::Chat],
        Change::ItemAppended { .. } | Change::ItemUpdated { .. } => &[TopicKind::Transcript],
        Change::NeedsYouOpened(_) | Change::NeedsYouClosed(_) => {
            &[TopicKind::Sidebar, TopicKind::Chat, TopicKind::Transcript]
        }
        Change::Setting(_) => &[],
    }
}

/// The topics a journaled event can change.
#[must_use]
pub const fn topics_for_event(kind: EventKind) -> &'static [TopicKind] {
    match kind {
        EventKind::ChatCreated
        | EventKind::ChatRenamed
        | EventKind::ChatArchived
        | EventKind::MessageSent
        | EventKind::SessionAttached
        | EventKind::ChatConfigSet => &[TopicKind::Sidebar, TopicKind::Chat],
        EventKind::SessionStarted
        | EventKind::SessionResumed
        | EventKind::SessionConfigChanged
        | EventKind::UsageRecorded
        | EventKind::SessionCompacted
        | EventKind::SessionSuspended
        | EventKind::SessionLost
        | EventKind::SessionEnded => &[TopicKind::Chat],
        EventKind::TurnStarted | EventKind::TurnEnded => &[TopicKind::Sidebar, TopicKind::Chat],
        EventKind::ItemCompleted | EventKind::ItemUpdated => &[TopicKind::Transcript],
        EventKind::NeedsYouRaised | EventKind::NeedsYouAnswered | EventKind::NeedsYouVoided => {
            &[TopicKind::Sidebar, TopicKind::Chat, TopicKind::Transcript]
        }
        EventKind::LimitsObserved | EventKind::SettingsChanged => &[],
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::{ChatId, HostId, ItemIdx, SessionId, SessionRef};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn open_items_win_then_running_turns() {
        assert_eq!(
            chat_activity(1, Some(SessionState::Ready)),
            ChatActivity::NeedsYou
        );
        assert_eq!(
            chat_activity(0, Some(SessionState::InTurn)),
            ChatActivity::Working
        );
        assert_eq!(
            chat_activity(0, Some(SessionState::Waiting)),
            ChatActivity::Working
        );
        assert_eq!(
            chat_activity(0, Some(SessionState::Lost)),
            ChatActivity::Idle
        );
        assert_eq!(chat_activity(0, None), ChatActivity::Idle);
    }

    #[test]
    fn every_event_kind_has_topics_and_items_reach_transcripts() {
        for kind in EventKind::ALL {
            let topics = topics_for_event(*kind);
            if matches!(kind, EventKind::ItemCompleted | EventKind::ItemUpdated) {
                assert_eq!(topics, &[TopicKind::Transcript]);
            }
            assert!(!topics.contains(&TopicKind::Agents), "{}", kind.name());
        }
    }

    #[test]
    fn changes_name_their_topics() {
        let session = SessionRef::new(HostId::LOCAL, SessionId::from_uuid(Uuid::nil()));
        assert_eq!(
            topics_for_change(&Change::ItemAppended {
                session,
                idx: ItemIdx::new(0)
            }),
            &[TopicKind::Transcript]
        );
        assert!(
            topics_for_change(&Change::Chat(ChatId::from_uuid(Uuid::nil())))
                .contains(&TopicKind::Sidebar)
        );
    }
}
