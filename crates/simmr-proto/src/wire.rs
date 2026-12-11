//! The two frame types: what a client sends and what a daemon sends.

use serde::{Deserialize, Serialize};

use crate::error::ProtoError;
use crate::handshake::{Hello, Rejected, Welcome};
use crate::ids::{JournalPos, RequestId, SubId};
use crate::request::{Reply, Request};
use crate::topic::{EndReason, Resume, Topic, TopicDelta, TopicSnapshot};

/// A frame from a client to a daemon.
///
/// Wire-only: never embed it in a journal event, a snapshot or a delta. A request can carry
/// a secret.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ClientMsg {
    /// The first frame of every connection.
    Hello(Hello),
    /// A request; the daemon answers with [`ServerMsg::Response`] carrying the same id.
    Request {
        /// Chosen by the client, unique on the connection.
        id: RequestId,
        /// The request.
        body: Request,
    },
    /// Subscribes to a topic; the daemon answers with [`ServerMsg::Snapshot`] then deltas,
    /// or with [`ServerMsg::SubscriptionEnded`].
    Subscribe {
        /// Chosen by the client, unique on the connection.
        sub: SubId,
        /// What to subscribe to.
        topic: Topic,
        /// Where to continue after a reconnect, for topics that support it.
        resume: Option<Resume>,
    },
    /// Ends a subscription.
    Unsubscribe {
        /// The subscription.
        sub: SubId,
    },
    /// Asks for a [`ServerMsg::Pong`] with the same nonce.
    Ping {
        /// Echoed back.
        nonce: u64,
    },
}

impl ClientMsg {
    /// The frame's kind, for logs. Never the content.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Hello(_) => "Hello",
            Self::Request { body, .. } => body.kind(),
            Self::Subscribe { .. } => "Subscribe",
            Self::Unsubscribe { .. } => "Unsubscribe",
            Self::Ping { .. } => "Ping",
        }
    }
}

/// A frame from a daemon to a client.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ServerMsg {
    /// Accepts a [`Hello`].
    Welcome(Welcome),
    /// Refuses a [`Hello`]; the daemon closes the connection after it.
    Rejected(Rejected),
    /// Answers the request with the same id.
    Response {
        /// The request's id.
        id: RequestId,
        /// The reply or the error.
        result: Result<Reply, ProtoError>,
    },
    /// The whole view of a topic, always `seq` 0.
    Snapshot {
        /// The subscription.
        sub: SubId,
        /// Position in the subscription: 0 for the snapshot, then one more per delta. A
        /// client that sees a gap subscribes again.
        seq: u64,
        /// Journal position the view reflects.
        as_of: JournalPos,
        /// The view.
        body: Box<TopicSnapshot>,
    },
    /// A change to a topic's view.
    Delta {
        /// The subscription.
        sub: SubId,
        /// The snapshot's `seq` plus the number of deltas so far.
        seq: u64,
        /// Journal position the view reflects after this change.
        as_of: JournalPos,
        /// The change.
        body: TopicDelta,
    },
    /// The daemon ended a subscription.
    SubscriptionEnded {
        /// The subscription.
        sub: SubId,
        /// Why.
        reason: EndReason,
    },
    /// Something the client should know that is not about one subscription.
    Notice(Notice),
    /// Answers a [`ClientMsg::Ping`].
    Pong {
        /// The ping's nonce.
        nonce: u64,
    },
}

impl ServerMsg {
    /// The frame's kind, for logs. Never the content.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Welcome(_) => "Welcome",
            Self::Rejected(_) => "Rejected",
            Self::Response { .. } => "Response",
            Self::Snapshot { .. } => "Snapshot",
            Self::Delta { .. } => "Delta",
            Self::SubscriptionEnded { .. } => "SubscriptionEnded",
            Self::Notice(_) => "Notice",
            Self::Pong { .. } => "Pong",
        }
    }
}

/// A notice from the daemon.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Notice {
    /// The daemon is shutting down and will close the connection.
    ShuttingDown {
        /// Whether it starts again right away.
        restart: bool,
    },
}
