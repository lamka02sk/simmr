//! Identifiers, references to host-owned entities, and small value types.

use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

macro_rules! uuid_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(Uuid);

        impl $name {
            /// Creates a new id, ordered by creation time (UUID v7).
            #[must_use]
            pub fn generate() -> Self {
                Self(Uuid::now_v7())
            }

            /// Wraps an existing UUID, for ids read back from storage or a peer.
            #[must_use]
            pub const fn from_uuid(uuid: Uuid) -> Self {
                Self(uuid)
            }

            /// Returns the UUID behind this id.
            #[must_use]
            pub const fn as_uuid(&self) -> &Uuid {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }
    };
}

macro_rules! int_id {
    ($(#[$doc:meta])* $name:ident($int:ty)) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name($int);

        impl $name {
            /// Wraps a raw value.
            #[must_use]
            pub const fn new(value: $int) -> Self {
                Self(value)
            }

            /// Returns the raw value.
            #[must_use]
            pub const fn get(self) -> $int {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }
    };
}

uuid_id!(
    /// Stable identity of one Simmr daemon install, chosen on its first start.
    DaemonId
);
uuid_id!(
    /// A project: a named set of repositories with a path per host.
    ProjectId
);
uuid_id!(
    /// A chat with Tofu or a side chat.
    ChatId
);
uuid_id!(
    /// A task on the board.
    TaskId
);
uuid_id!(
    /// One attempt at a task's workflow on one host.
    RunId
);
uuid_id!(
    /// One agent conversation as Simmr sees it, possibly across several agent processes.
    SessionId
);
uuid_id!(
    /// Something waiting on the user: a permission, a question, a plan approval.
    NeedsYouId
);
uuid_id!(
    /// A saved workflow.
    WorkflowId
);
uuid_id!(
    /// A saved schedule.
    ScheduleId
);
uuid_id!(
    /// A paired phone.
    DeviceId
);
uuid_id!(
    /// One journal event.
    EventId
);
uuid_id!(
    /// Idempotency key of a mutating request.
    ///
    /// A client that retries after a dropped link sends the same key again, and the daemon
    /// applies the command once.
    CommandId
);

int_id!(
    /// A host as numbered by home. Host `0` is the daemon you are talking to, which for
    /// every client is the laptop.
    HostId(u32)
);
int_id!(
    /// Index of a turn within a session, dense from 0.
    TurnIdx(u32)
);
int_id!(
    /// Index of a transcript item within a session, dense from 0.
    ItemIdx(u32)
);
int_id!(
    /// Position in one daemon's journal, dense within that journal.
    JournalPos(i64)
);
int_id!(
    /// Correlates a request with its response. Chosen by the client, unique per connection.
    RequestId(u64)
);
int_id!(
    /// Names one subscription. Chosen by the client, unique per connection.
    SubId(u32)
);
int_id!(
    /// Milliseconds since the Unix epoch, UTC, on the clock of the host that made it.
    Timestamp(i64)
);
int_id!(
    /// Millionths of a US dollar.
    UsdMicros(i64)
);

impl HostId {
    /// The daemon at the other end of the connection; for clients, the laptop.
    pub const LOCAL: Self = Self(0);
}

impl RequestId {
    /// Returns the id after this one, for a client that numbers its requests in order.
    /// Wraps at `u64::MAX`, which no connection reaches.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }
}

/// Reference to an entity owned by a host: the host's id as home numbers it, and the
/// entity's id on that host.
///
/// Host-owned payloads never contain a [`HostId`]; references to them in home-facing
/// messages always do, through this type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct HostRef<T> {
    /// The host that owns the entity.
    pub host: HostId,
    /// The entity's id on that host.
    pub id: T,
}

impl<T> HostRef<T> {
    /// Builds a reference to `id` on `host`.
    #[must_use]
    pub const fn new(host: HostId, id: T) -> Self {
        Self { host, id }
    }
}

/// Reference to a session on some host.
pub type SessionRef = HostRef<SessionId>;

/// Reference to a needs-you item on the host whose agent raised it.
pub type NeedsYouRef = HostRef<NeedsYouId>;

/// A SHA-256 digest, used for blob addresses and binary builds.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Sha256Digest(#[serde(with = "serde_bytes")] [u8; 32]);

impl Sha256Digest {
    /// Wraps raw digest bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the raw digest bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl fmt::Debug for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Sha256Digest({self})")
    }
}

/// Reference to a stored blob, such as a pasted image: its content hash and size.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BlobRef {
    /// SHA-256 of the blob's bytes.
    pub hash: Sha256Digest,
    /// Size of the blob in bytes.
    pub size: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_ids_are_sixteen_bytes_in_messagepack_and_strings_in_json() {
        let id = ChatId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0001));

        let packed = rmp_serde::to_vec_named(&id).unwrap();
        assert_eq!(packed.len(), 18, "bin8 marker, length byte, 16 bytes");
        assert_eq!(rmp_serde::from_slice::<ChatId>(&packed).unwrap(), id);

        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, "\"01930000-0000-7000-8000-000000000001\"");
        assert_eq!(serde_json::from_str::<ChatId>(&json).unwrap(), id);
    }

    #[test]
    fn generated_ids_are_version_7() {
        assert_eq!(SessionId::generate().as_uuid().get_version_num(), 7);
    }

    #[test]
    fn digest_is_raw_bytes_on_the_wire_and_hex_when_shown() {
        let digest = Sha256Digest::from_bytes([0xab; 32]);
        let packed = rmp_serde::to_vec_named(&digest).unwrap();
        assert_eq!(&packed[..2], &[0xc4, 32]);
        assert_eq!(
            rmp_serde::from_slice::<Sha256Digest>(&packed).unwrap(),
            digest
        );
        assert_eq!(digest.to_string(), "ab".repeat(32));
    }

    #[test]
    fn host_ref_names_the_host() {
        let session = SessionRef::new(HostId::LOCAL, SessionId::from_uuid(Uuid::nil()));
        let json = serde_json::to_value(session).unwrap();
        assert_eq!(json["host"], 0);
    }
}
