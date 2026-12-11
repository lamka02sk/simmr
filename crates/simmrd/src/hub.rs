//! One subscription's task: send the snapshot, then deltas, and end when it cannot keep up.
//!
//! The change stream is opened before the snapshot is read. A change that lands in between
//! is queued, and then skipped by its position because the snapshot already holds it. That
//! is the whole ordering guarantee: snapshot at a position, then every later change, with
//! no gap and no duplicate.

use std::sync::Arc;

use simmr_proto::{EndReason, Resume, ServerMsg, SubId, Topic};
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::outbound::OutboundQueue;
use crate::source::{SourceError, TopicSource};

/// Starts the task that sends `sub`'s snapshot and then its deltas.
///
/// # Errors
///
/// [`EndReason`] when the subscription cannot start: the topic does not exist, its query is
/// not available, or the role may not read it.
pub fn spawn(
    source: Arc<dyn TopicSource>,
    queue: OutboundQueue,
    sub: SubId,
    topic: Topic,
    resume: Option<Resume>,
) -> Result<JoinHandle<()>, EndReason> {
    let mut events = source.subscribe();
    let snapshot = match source.snapshot(&topic, resume) {
        Ok(snapshot) => snapshot,
        Err(err) => {
            warn!(sub = sub.get(), topic = ?topic, error = %err, "cannot take the snapshot");
            return Err(end_reason(&err));
        }
    };
    Ok(tokio::spawn(async move {
        let snapshot_pos = snapshot.as_of;
        let mut started = false;
        if queue
            .send(
                ServerMsg::Snapshot {
                    sub,
                    seq: 0,
                    as_of: snapshot.as_of,
                    body: Box::new(snapshot.body),
                },
                Some(sub),
            )
            .await
            .is_err()
        {
            return;
        }
        let mut seq = 0u64;
        loop {
            match events.recv().await {
                Ok(event) => {
                    // Changes already in the snapshot are skipped. After the first delta
                    // every change is forwarded: a store delta may reflect a later
                    // position than its commit, and skipping by position then would lose
                    // rows that no earlier delta carried.
                    if !started && event.as_of() <= snapshot_pos {
                        continue;
                    }
                    match source.deltas(&topic, &event) {
                        Ok(deltas) => {
                            for delta in deltas {
                                let next = seq + 1;
                                if queue
                                    .try_send(
                                        ServerMsg::Delta {
                                            sub,
                                            seq: next,
                                            as_of: delta.as_of,
                                            body: delta.body,
                                        },
                                        Some(sub),
                                    )
                                    .is_err()
                                {
                                    debug!(sub = sub.get(), "subscription lagged; ending it");
                                    let _ = queue
                                        .send(
                                            ServerMsg::SubscriptionEnded {
                                                sub,
                                                reason: EndReason::Lagging,
                                            },
                                            Some(sub),
                                        )
                                        .await;
                                    return;
                                }
                                seq = next;
                                started = true;
                            }
                        }
                        Err(err) => {
                            warn!(sub = sub.get(), error = %err, "cannot read the deltas");
                            let _ = queue
                                .send(
                                    ServerMsg::SubscriptionEnded {
                                        sub,
                                        reason: end_reason(&err),
                                    },
                                    Some(sub),
                                )
                                .await;
                            return;
                        }
                    }
                }
                Err(RecvError::Lagged(skipped)) => {
                    debug!(
                        sub = sub.get(),
                        skipped, "subscription lagged behind the source"
                    );
                    let _ = queue
                        .send(
                            ServerMsg::SubscriptionEnded {
                                sub,
                                reason: EndReason::Lagging,
                            },
                            Some(sub),
                        )
                        .await;
                    return;
                }
                Err(RecvError::Closed) => return,
            }
        }
    }))
}

/// The reason a source error ends a subscription with. `EndReason` has no "error" case, so
/// an unavailable query reads as `NotFound` and anything else as `Closed`; the log line has
/// the real error.
fn end_reason(err: &SourceError) -> EndReason {
    match err {
        SourceError::Store(
            simmr_store::StoreError::TopicNotStored(_) | simmr_store::StoreError::NotImplemented(_),
        ) => EndReason::NotFound,
        SourceError::Store(_) | SourceError::Poisoned => EndReason::Closed,
    }
}
