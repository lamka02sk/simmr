//! One connection's outbound queue, bounded by bytes as well as by messages.
//!
//! A client that reads slowly must never make the daemon grow memory: when the queue or the
//! byte budget is full, a subscription's delta is dropped and the subscription ends with
//! [`EndReason::Lagging`](simmr_proto::EndReason::Lagging), so the client subscribes again
//! and gets a fresh snapshot.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use simmr_proto::{CodecError, ServerMsg, SubId, encode_frame};
use tokio::sync::mpsc;

/// The most messages one connection may have waiting.
pub const QUEUE_MESSAGES: usize = 256;

/// One encoded frame on its way to a connection's writer.
#[derive(Debug)]
pub struct Outbound {
    /// The encoded frame.
    pub frame: Vec<u8>,
    /// The subscription it belongs to, if any.
    pub sub: Option<SubId>,
}

/// Why a frame could not be queued.
#[derive(Debug, thiserror::Error)]
pub enum SendError {
    /// The queue or the byte budget is full; the subscription should end.
    #[error("the outbound queue is full")]
    Full,
    /// The connection is gone.
    #[error("the connection is closed")]
    Closed,
    /// The frame could not be encoded.
    #[error(transparent)]
    Encode(#[from] CodecError),
}

/// The writer's half of the byte accounting: it gives back the bytes of a frame once the
/// socket has taken them. It holds no sender, so dropping the last [`OutboundQueue`] closes
/// the channel even while the writer is alive.
#[derive(Clone, Debug)]
pub struct ReleaseHandle {
    queued: Arc<AtomicUsize>,
}

impl ReleaseHandle {
    /// Returns the bytes of a written frame to the budget.
    pub fn release(&self, bytes: usize) {
        self.queued.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// A cloneable handle to one connection's outbound queue.
#[derive(Clone, Debug)]
pub struct OutboundQueue {
    tx: mpsc::Sender<Outbound>,
    queued: Arc<AtomicUsize>,
    limit: usize,
}

impl OutboundQueue {
    /// Creates a queue, its writer's receiver, and a byte budget of `limit`.
    #[must_use]
    pub fn new(limit: usize) -> (Self, mpsc::Receiver<Outbound>) {
        let (tx, rx) = mpsc::channel(QUEUE_MESSAGES);
        (
            Self {
                tx,
                queued: Arc::new(AtomicUsize::new(0)),
                limit,
            },
            rx,
        )
    }

    /// The writer's release handle.
    #[must_use]
    pub fn release_handle(&self) -> ReleaseHandle {
        ReleaseHandle {
            queued: Arc::clone(&self.queued),
        }
    }

    /// Encodes `msg` and waits for room in the queue. Use it for replies and for notices,
    /// which must arrive.
    ///
    /// # Errors
    ///
    /// [`SendError::Closed`] when the connection is gone, [`SendError::Encode`] when the
    /// message cannot be encoded.
    pub async fn send(&self, msg: ServerMsg, sub: Option<SubId>) -> Result<(), SendError> {
        let out = encode(msg, sub)?;
        let bytes = out.frame.len();
        self.queued.fetch_add(bytes, Ordering::AcqRel);
        if let Err(err) = self.tx.send(out).await {
            self.queued.fetch_sub(bytes, Ordering::AcqRel);
            drop(err.0);
            return Err(SendError::Closed);
        }
        Ok(())
    }

    /// Encodes `msg` and queues it without waiting.
    ///
    /// # Errors
    ///
    /// [`SendError::Full`] when the queue or the byte budget is full, [`SendError::Closed`]
    /// when the connection is gone, [`SendError::Encode`] when it cannot be encoded.
    pub fn try_send(&self, msg: ServerMsg, sub: Option<SubId>) -> Result<(), SendError> {
        self.try_push(encode(msg, sub)?)
    }

    /// Encodes a snapshot and queues it, accepting it even over the byte budget when the
    /// queue is empty.
    ///
    /// One snapshot can be larger than the budget but still fit the protocol's frame limit.
    /// Refusing it would end its subscription as lagging, and the client would resubscribe
    /// into the same loop forever. Everything queued behind it is over budget, so only the
    /// first frame gets the exception.
    ///
    /// # Errors
    ///
    /// [`SendError::Full`] when the queue is not empty and the budget is used up,
    /// [`SendError::Closed`] when the connection is gone, [`SendError::Encode`] when it
    /// cannot be encoded.
    pub fn try_send_snapshot(&self, msg: ServerMsg, sub: Option<SubId>) -> Result<(), SendError> {
        self.try_push_with(encode(msg, sub)?, true)
    }

    /// Queues an already encoded frame without waiting.
    ///
    /// # Errors
    ///
    /// [`SendError::Full`] when the queue or the byte budget is full; the frame is dropped.
    /// [`SendError::Closed`] when the connection is gone.
    pub fn try_push(&self, out: Outbound) -> Result<(), SendError> {
        self.try_push_with(out, false)
    }

    /// Queues a frame, with the byte budget waived for an empty queue when
    /// `exempt_over_budget` is set.
    fn try_push_with(&self, out: Outbound, exempt_over_budget: bool) -> Result<(), SendError> {
        let bytes = out.frame.len();
        let queued = self.queued.fetch_add(bytes, Ordering::AcqRel);
        if queued + bytes > self.limit && !(exempt_over_budget && queued == 0) {
            self.queued.fetch_sub(bytes, Ordering::AcqRel);
            return Err(SendError::Full);
        }
        match self.tx.try_send(out) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.queued.fetch_sub(bytes, Ordering::AcqRel);
                Err(SendError::Full)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.queued.fetch_sub(bytes, Ordering::AcqRel);
                Err(SendError::Closed)
            }
        }
    }
}

/// Encodes one message into a frame.
fn encode(msg: ServerMsg, sub: Option<SubId>) -> Result<Outbound, CodecError> {
    let mut frame = Vec::new();
    encode_frame(&msg, &mut frame)?;
    Ok(Outbound { frame, sub })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(bytes: usize) -> Outbound {
        Outbound {
            frame: vec![0; bytes],
            sub: None,
        }
    }

    #[test]
    fn only_a_snapshot_may_exceed_the_budget_on_an_empty_queue() {
        let (queue, _out) = OutboundQueue::new(10);
        assert!(
            matches!(queue.try_push(frame(100)), Err(SendError::Full)),
            "a delta over the budget is refused"
        );
        assert!(
            queue.try_push_with(frame(100), true).is_ok(),
            "an empty queue takes an oversize snapshot"
        );
        assert!(
            matches!(queue.try_push_with(frame(100), true), Err(SendError::Full)),
            "only the first frame gets the exception"
        );
        queue.release_handle().release(100);
        assert!(
            queue.try_push(frame(5)).is_ok(),
            "the budget is back after a release"
        );
    }
}
