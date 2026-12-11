//! Identifiers a driver deals in: Simmr's input ids and the agent's own ids.

use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Identity of one [`TurnInput`](crate::TurnInput), chosen by Simmr.
///
/// The driver passes it to the agent where the agent echoes it back (Claude Code: the
/// user line's `uuid`), so inputs folded into a running turn can be matched to the turn
/// that answered them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct InputId(Uuid);

impl InputId {
    /// Creates a new id, ordered by creation time (UUID v7).
    #[must_use]
    pub fn generate() -> Self {
        Self(Uuid::now_v7())
    }

    /// Wraps an existing UUID.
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

impl fmt::Display for InputId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

macro_rules! native_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Wraps the agent's own id.
            #[must_use]
            pub fn new(id: impl Into<String>) -> Self {
                Self(id.into())
            }

            /// Returns the id as the agent wrote it.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

native_id!(
    /// A request the agent raised and waits on: a permission, a question or a plan.
    ///
    /// The agent chooses it (Claude Code: the `request_id` of a `can_use_tool` control
    /// request). It is opaque to Simmr and unique within one session.
    AgentRequestId
);

native_id!(
    /// The agent's own id for a conversation, which resume and fork take.
    ///
    /// Claude Code: the session id, a UUID Simmr picks for new sessions with
    /// `--session-id`. Kept as a string because other agents use other shapes.
    NativeSessionId
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_ids_are_plain_strings_in_json() {
        let id = AgentRequestId::new("0b1e");
        assert_eq!(serde_json::to_string(&id).unwrap(), "\"0b1e\"");
        assert_eq!(id.to_string(), "0b1e");
    }

    #[test]
    fn input_ids_are_uuid_strings_in_json() {
        let id = InputId::from_uuid(Uuid::from_u128(1));
        assert_eq!(
            serde_json::to_string(&id).unwrap(),
            "\"00000000-0000-0000-0000-000000000001\""
        );
        assert_eq!(InputId::generate().as_uuid().get_version_num(), 7);
    }
}
