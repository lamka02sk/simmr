//! A subscription's event stream, and the `seq` check that guards it.

use simmr_proto::{EndReason, JournalPos, TopicDelta, TopicSnapshot};
use tokio::sync::{broadcast, mpsc};

use crate::manager::{Command, SubscriptionKey};

/// One event of a subscription's stream.
///
/// A [`Snapshot`](Self::Snapshot) is the whole view and replaces any state the
/// consumer held; deltas after it belong to that snapshot. A consumer that
/// reads slowly may miss events: the stream then skips ahead to a fresh
/// snapshot, so always treat a snapshot as a reset.
///
/// `#[non_exhaustive]`: match it with a wildcard.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub enum SubscriptionEvent {
    /// The whole view, always the first event after (re)subscribing.
    Snapshot {
        /// Position in the subscription: 0 for a snapshot.
        seq: u64,
        /// Journal position the view reflects.
        as_of: JournalPos,
        /// The view.
        body: TopicSnapshot,
    },
    /// A change to the view.
    Delta {
        /// The snapshot's `seq` plus the number of deltas before it.
        seq: u64,
        /// Journal position the view reflects after this change.
        as_of: JournalPos,
        /// The change.
        body: TopicDelta,
    },
    /// The daemon ended the subscription; nothing follows.
    Ended {
        /// Why.
        reason: EndReason,
    },
}

/// A live subscription to one topic.
///
/// Dropping it unsubscribes. Read events with [`Subscription::next`]. It holds
/// only a weak handle to the connection, so dropping the [`Client`](crate::Client)
/// stops the connection even while a subscription is still alive, and the
/// subscription then ends.
pub struct Subscription {
    pub(crate) key: SubscriptionKey,
    pub(crate) events: broadcast::Receiver<SubscriptionEvent>,
    pub(crate) commands: mpsc::WeakUnboundedSender<Command>,
    /// Set after the consumer fell behind: drop events until the next snapshot.
    resyncing: bool,
}

impl Subscription {
    pub(crate) fn new(
        key: SubscriptionKey,
        events: broadcast::Receiver<SubscriptionEvent>,
        commands: mpsc::WeakUnboundedSender<Command>,
    ) -> Self {
        Self {
            key,
            events,
            commands,
            resyncing: false,
        }
    }

    /// The next event, or `None` once the subscription has ended and its
    /// last events were read.
    ///
    /// If the consumer fell behind, the events from before the resync are
    /// dropped and the call keeps waiting for the fresh snapshot that
    /// follows, so it may take as long as the resubscribe's backoff.
    pub async fn next(&mut self) -> Option<SubscriptionEvent> {
        loop {
            match self.events.recv().await {
                Ok(event @ SubscriptionEvent::Snapshot { .. }) => {
                    self.resyncing = false;
                    return Some(event);
                }
                Ok(_) if self.resyncing => {
                    tracing::debug!("dropping an event from before the resync");
                }
                Ok(event) => return Some(event),
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    tracing::debug!(skipped, "consumer fell behind; resubscribing");
                    self.resyncing = true;
                    if let Some(commands) = self.commands.upgrade() {
                        let _ = commands.send(Command::Resubscribe { key: self.key });
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Some(commands) = self.commands.upgrade() {
            let _ = commands.send(Command::Unsubscribe { key: self.key });
        }
    }
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

/// Checks the `seq` of one subscription's frames.
///
/// The first frame must be the snapshot at `seq` 0, then every delta must be
/// exactly one more than the last. Anything else means state was lost and the
/// subscription has to start over.
#[derive(Debug, Default)]
pub(crate) struct SeqCheck {
    /// The `seq` the next delta must have; `None` until the snapshot arrives.
    next: Option<u64>,
}

impl SeqCheck {
    /// Forgets everything, for a fresh subscription.
    pub(crate) fn reset(&mut self) {
        *self = Self::default();
    }

    /// Whether a snapshot with `seq` is the one the subscription expects.
    pub(crate) fn check_snapshot(&mut self, seq: u64) -> bool {
        if self.next.is_none() && seq == 0 {
            self.next = Some(1);
            true
        } else {
            false
        }
    }

    /// Whether a delta with `seq` continues the subscription.
    pub(crate) fn check_delta(&mut self, seq: u64) -> bool {
        match self.next {
            Some(next) if seq == next => {
                self.next = Some(next.saturating_add(1));
                true
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use simmr_proto::{SidebarDelta, SidebarView};

    use super::*;

    fn snapshot() -> SubscriptionEvent {
        SubscriptionEvent::Snapshot {
            seq: 0,
            as_of: JournalPos::new(0),
            body: TopicSnapshot::Sidebar(SidebarView { chats: Vec::new() }),
        }
    }

    fn delta(seq: u64) -> SubscriptionEvent {
        SubscriptionEvent::Delta {
            seq,
            as_of: JournalPos::new(i64::try_from(seq).unwrap()),
            body: TopicDelta::Sidebar(SidebarDelta::ChatRemoved(simmr_proto::ChatId::generate())),
        }
    }

    #[tokio::test]
    async fn a_lagging_consumer_gets_no_delta_before_the_next_snapshot() {
        let (commands, mut received) = mpsc::unbounded_channel();
        let (events, receiver) = broadcast::channel(2);
        let mut sub = Subscription::new(SubscriptionKey(1), receiver, commands.downgrade());

        // Fill past the buffer without reading: the consumer lags.
        let _ = events.send(snapshot());
        for seq in 1..=10 {
            let _ = events.send(delta(seq));
        }

        let reader = tokio::spawn(async move { sub.next().await });
        let command = received.recv().await.unwrap();
        assert!(matches!(command, Command::Resubscribe { key } if key == SubscriptionKey(1)));
        // The first event the consumer gets is the next snapshot, not a held delta.
        let _ = events.send(snapshot());
        let event = reader.await.unwrap();
        assert!(
            matches!(event, Some(SubscriptionEvent::Snapshot { .. })),
            "{event:?}"
        );
    }

    #[tokio::test]
    async fn a_healthy_stream_passes_deltas_through() {
        let (commands, _received) = mpsc::unbounded_channel();
        let (events, receiver) = broadcast::channel(8);
        let mut sub = Subscription::new(SubscriptionKey(2), receiver, commands.downgrade());
        let _ = events.send(snapshot());
        let _ = events.send(delta(1));
        assert!(matches!(
            sub.next().await,
            Some(SubscriptionEvent::Snapshot { .. })
        ));
        assert!(matches!(
            sub.next().await,
            Some(SubscriptionEvent::Delta { seq: 1, .. })
        ));
    }

    #[test]
    fn a_snapshot_then_every_delta_in_order_is_accepted() {
        let mut check = SeqCheck::default();
        assert!(check.check_snapshot(0));
        for seq in 1..=5 {
            assert!(check.check_delta(seq), "delta {seq}");
        }
    }

    #[test]
    fn a_delta_before_the_snapshot_is_a_gap() {
        let mut check = SeqCheck::default();
        assert!(!check.check_delta(0));
        assert!(!check.check_delta(1));
        assert!(check.check_snapshot(0));
        assert!(check.check_delta(1));
    }

    #[test]
    fn a_gap_a_duplicate_and_a_second_snapshot_are_refused() {
        let mut check = SeqCheck::default();
        assert!(check.check_snapshot(0));
        assert!(check.check_delta(1));
        assert!(!check.check_delta(3), "a gap");
        assert!(!check.check_delta(1), "a duplicate");
        assert!(!check.check_snapshot(0), "a second snapshot");
        // The checker is left as it was; the caller resets it.
        assert!(check.check_delta(2));
    }

    #[test]
    fn a_snapshot_after_a_reset_starts_over() {
        let mut check = SeqCheck::default();
        assert!(check.check_snapshot(0));
        assert!(check.check_delta(1));
        check.reset();
        assert!(check.check_snapshot(0));
        assert!(check.check_delta(1));
    }
}
