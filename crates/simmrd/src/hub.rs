//! One subscription's task: send the snapshot, then deltas, and end when it cannot keep up.
//!
//! The change stream is opened before the snapshot is read. A change that lands in between
//! is queued, and then skipped because the snapshot already holds it: a committed change by
//! its journal position, a live change by its live number
//! ([`SourceEvent::is_in`](crate::source::SourceEvent::is_in)). Both counters only rise in
//! the order the stream delivers events, so the rule holds for every event, not just those
//! before the first delta. Every other change is forwarded in order.
//!
//! **What the ordering guarantee is.** The client gets exactly one snapshot at position P,
//! then every change after P, in order, with `seq` increasing by one. Some deltas may repeat
//! a row another delta already carried, because a store delta can reflect a later position
//! than its own commit; topic deltas are whole replacements, so applying one twice is
//! harmless. What cannot happen is a missing change.
//!
//! Source calls may block (SQLite reads), so they run on blocking threads.

use std::sync::Arc;

use simmr_proto::{EndReason, Resume, ServerMsg, SubId, Topic};
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::outbound::{OutboundQueue, SendError};
use crate::source::{SourceError, SourceEvent, TopicSource};

/// Starts the task that sends `sub`'s snapshot and then its deltas.
///
/// The snapshot is charged against the connection's byte budget before it is queued; a
/// client that cannot take it is ended as lagging instead of growing the queue.
///
/// # Errors
///
/// [`EndReason`] when the subscription cannot start.
pub async fn spawn(
    source: Arc<dyn TopicSource>,
    queue: OutboundQueue,
    sub: SubId,
    topic: Topic,
    resume: Option<Resume>,
) -> Result<JoinHandle<()>, EndReason> {
    let mut events = source.subscribe();
    let snapshot_source = Arc::clone(&source);
    let snapshot_topic = topic.clone();
    let snapshot = match tokio::task::spawn_blocking(move || {
        snapshot_source.snapshot(&snapshot_topic, resume)
    })
    .await
    {
        Ok(Ok(snapshot)) => snapshot,
        Ok(Err(err)) => return Err(report(sub, &err)),
        Err(_) => return Err(EndReason::Closed),
    };
    let seen = snapshot.mark();
    if let Err(err) = queue
        .send_snapshot(
            ServerMsg::Snapshot {
                sub,
                seq: 0,
                as_of: snapshot.as_of,
                body: Box::new(snapshot.body),
            },
            Some(sub),
        )
        .await
    {
        return Err(match err {
            SendError::Full => EndReason::Lagging,
            SendError::Closed | SendError::Encode(_) => EndReason::Closed,
        });
    }

    Ok(tokio::spawn(async move {
        let mut seq = 0u64;
        loop {
            match events.recv().await {
                Ok(event) => {
                    // Changes already in the snapshot are skipped.
                    if event.is_in(seen) {
                        continue;
                    }
                    let deltas = deltas_of(Arc::clone(&source), topic.clone(), event).await;
                    match deltas {
                        Ok(deltas) => {
                            for delta in deltas.iter() {
                                let next = seq + 1;
                                if queue
                                    .try_send(
                                        ServerMsg::Delta {
                                            sub,
                                            seq: next,
                                            as_of: delta.as_of,
                                            body: delta.body.clone(),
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
                            }
                        }
                        Err(err) => {
                            let reason = report(sub, &err);
                            let _ = queue
                                .send(ServerMsg::SubscriptionEnded { sub, reason }, Some(sub))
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

/// Reads one change's deltas on a blocking thread.
async fn deltas_of(
    source: Arc<dyn TopicSource>,
    topic: Topic,
    event: SourceEvent,
) -> Result<Arc<[crate::source::Delta]>, SourceError> {
    match tokio::task::spawn_blocking(move || source.deltas(&topic, &event)).await {
        Ok(result) => result,
        Err(_) => Err(SourceError::Poisoned),
    }
}

/// Reports a source error and says how the subscription ends.
///
/// [`EndReason`] has no "unavailable" case, so a store failure ends as `Closed`; the incident
/// id in the log is the only handle on it, and clients should back off before resubscribing.
fn report(sub: SubId, err: &SourceError) -> EndReason {
    match err {
        SourceError::Store(
            simmr_store::StoreError::TopicNotStored(_) | simmr_store::StoreError::NotImplemented(_),
        ) => {
            debug!(sub = sub.get(), error = %err, "the topic is not available");
            EndReason::NotFound
        }
        SourceError::Store(_) | SourceError::Poisoned => {
            let incident = uuid::Uuid::now_v7();
            warn!(sub = sub.get(), incident = %incident, error = %err, "subscription ended after a source error");
            EndReason::Closed
        }
    }
}
