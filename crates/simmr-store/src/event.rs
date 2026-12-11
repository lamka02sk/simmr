//! The event kinds the journal holds, their schema numbers, and the [`Event`] enum.
//!
//! # Names and schema numbers
//!
//! Every kind has a name, stored in the journal's `kind` column (`session.item_completed`),
//! and a schema number, stored in its `schema` column. Both are part of the file format:
//! a name is never reused for another meaning, and the table in this module's tests pins
//! them so a change shows in review.
//!
//! # Changing a payload: schema 2 and upcasting
//!
//! Journaled payloads are never rewritten. When a kind's payload has to change:
//!
//! - **Adding an optional field** is not a new schema. Give it a type that reads as absent
//!   from older rows (`Option`, or `#[serde(default)]`).
//! - **Any other change** (a removed or renamed field, a new meaning, a required field)
//!   bumps the kind's schema number by one in the `events!` table below. The old payload struct moves,
//!   unchanged, into a `v1` module of `upcast.rs`, with a function that turns
//!   it into the next version. Decoding reads the row's schema number and runs every step
//!   from there to the current one, so projectors and the engine only ever see the current
//!   payload. Add the old schema's encoded bytes to the tests so the upcaster stays covered.
//! - A row with a schema newer than this build's is refused; home and its hosts always run
//!   the same version, so that only happens on a downgrade.

use serde::Serialize;
use serde::de::DeserializeOwned;
use simmr_proto::BlobRef;

use crate::aggregate::AggKind;
use crate::error::StoreError;
use crate::no_secret::NoSecret;
use crate::payload::{
    ChatArchived, ChatConfigSet, ChatCreated, ChatRenamed, ItemCompleted, ItemUpdated,
    LimitsObserved, MessageSent, NeedsYouAnswered, NeedsYouRaised, NeedsYouVoided, SessionAttached,
    SessionCompacted, SessionConfigChanged, SessionEnded, SessionLost, SessionResumed,
    SessionStarted, SessionSuspended, SettingsChanged, TurnEnded, TurnStarted, UsageRecorded,
    item_blobs, message_blobs,
};

/// A payload type of one event kind.
///
/// Payloads serialize with serde, which is what the journal uses, and implement
/// [`NoSecret`]: every field of every payload is checked, at compile time, to be of a type
/// that cannot hold a secret. A payload embedding a wire type that carries one
/// ([`AnswerItem`](simmr_proto::AnswerItem), [`Request`](simmr_proto::Request),
/// [`ClientMsg`](simmr_proto::ClientMsg), [`ClientAuth`](simmr_proto::ClientAuth)), the wire
/// [`Answer`](simmr_proto::Answer) or a [`SecretString`](simmr_proto::SecretString) does not
/// compile.
pub trait EventPayload: Serialize + DeserializeOwned + NoSecret + Into<Event> {
    /// The kind whose payload this is.
    const KIND: EventKind;
}

macro_rules! events {
    ($(
        $(#[$doc:meta])*
        $variant:ident($payload:ident) = $name:literal, schema $schema:literal, $agg:ident;
    )+) => {
        /// The kind of an event, without its payload.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum EventKind {
            $( $(#[$doc])* $variant, )+
        }

        impl EventKind {
            /// Every kind, in the order of the table.
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            /// The name stored in the journal's `kind` column.
            #[must_use]
            pub const fn name(self) -> &'static str {
                match self { $(Self::$variant => $name),+ }
            }

            /// The schema number this build writes for the kind.
            #[must_use]
            pub const fn schema(self) -> u16 {
                match self { $(Self::$variant => $schema),+ }
            }

            /// The kind of aggregate events of this kind belong to.
            #[must_use]
            pub const fn aggregate(self) -> AggKind {
                match self { $(Self::$variant => AggKind::$agg),+ }
            }

            /// The kind with this name, if any.
            #[must_use]
            pub fn from_name(name: &str) -> Option<Self> {
                match name {
                    $($name => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }

        /// An event: its kind and its typed payload.
        #[derive(Clone, Debug, PartialEq)]
        pub enum Event {
            $( $(#[$doc])* $variant($payload), )+
        }

        impl Event {
            /// The event's kind.
            #[must_use]
            pub const fn kind(&self) -> EventKind {
                match self { $(Self::$variant(_) => EventKind::$variant),+ }
            }

            /// Encodes the payload as MessagePack with named fields, for the `payload` column.
            ///
            /// # Errors
            ///
            /// [`StoreError::Encode`] if serde refuses the payload.
            pub fn encode_payload(&self) -> Result<Vec<u8>, StoreError> {
                let what = self.kind().name();
                match self {
                    $(Self::$variant(p) => rmp_serde::to_vec_named(p),)+
                }
                .map_err(|source| StoreError::Encode { what, source })
            }

            /// Decodes a payload written with the current schema of `kind`.
            fn decode_current(kind: EventKind, bytes: &[u8]) -> Result<Self, StoreError> {
                let what = kind.name();
                match kind {
                    $(EventKind::$variant => {
                        rmp_serde::from_slice::<$payload>(bytes).map(Self::$variant)
                    })+
                }
                .map_err(|source| StoreError::Decode { what, source })
            }
        }

        $(
            impl EventPayload for $payload {
                const KIND: EventKind = EventKind::$variant;
            }

            impl From<$payload> for Event {
                fn from(payload: $payload) -> Self {
                    Self::$variant(payload)
                }
            }
        )+
    };
}

events! {
    /// A chat was started.
    ChatCreated(ChatCreated) = "chat.created", schema 1, Chat;
    /// A chat got a new title.
    ChatRenamed(ChatRenamed) = "chat.renamed", schema 1, Chat;
    /// A chat left the sidebar.
    ChatArchived(ChatArchived) = "chat.archived", schema 1, Chat;
    /// The user sent a message, as ordered parts.
    MessageSent(MessageSent) = "chat.message_sent", schema 1, Chat;
    /// A session now backs the chat.
    SessionAttached(SessionAttached) = "chat.session_attached", schema 1, Chat;
    /// The user picked the settings for the chat's next turn.
    ChatConfigSet(ChatConfigSet) = "chat.config_set", schema 1, Chat;

    /// An agent session began.
    SessionStarted(SessionStarted) = "session.started", schema 1, Session;
    /// A suspended or lost session continues in a new agent process.
    SessionResumed(SessionResumed) = "session.resumed", schema 1, Session;
    /// The session runs with new settings.
    SessionConfigChanged(SessionConfigChanged) = "session.config_changed", schema 1, Session;
    /// The agent began a turn.
    TurnStarted(TurnStarted) = "session.turn_started", schema 1, Session;
    /// A transcript item is complete.
    ItemCompleted(ItemCompleted) = "session.item_completed", schema 1, Session;
    /// A journaled transcript item changed.
    ItemUpdated(ItemUpdated) = "session.item_updated", schema 1, Session;
    /// Tokens and cost of a turn.
    UsageRecorded(UsageRecorded) = "session.usage_recorded", schema 1, Session;
    /// The agent reported its usage limits.
    LimitsObserved(LimitsObserved) = "session.limits_observed", schema 1, Session;
    /// The conversation was compacted.
    SessionCompacted(SessionCompacted) = "session.compacted", schema 1, Session;
    /// The agent stopped working on a turn.
    TurnEnded(TurnEnded) = "session.turn_ended", schema 1, Session;
    /// The agent process was stopped by a shutdown.
    SessionSuspended(SessionSuspended) = "session.suspended", schema 1, Session;
    /// The agent process died while the session was active.
    SessionLost(SessionLost) = "session.lost", schema 1, Session;
    /// The session is over for good.
    SessionEnded(SessionEnded) = "session.ended", schema 1, Session;

    /// Something waits on the user.
    NeedsYouRaised(NeedsYouRaised) = "needs_you.raised", schema 1, NeedsYou;
    /// A needs-you item was answered.
    NeedsYouAnswered(NeedsYouAnswered) = "needs_you.answered", schema 1, NeedsYou;
    /// A needs-you item no longer needs an answer.
    NeedsYouVoided(NeedsYouVoided) = "needs_you.voided", schema 1, NeedsYou;

    /// A setting got a new value.
    SettingsChanged(SettingsChanged) = "settings.changed", schema 1, Settings;
}

impl Event {
    /// Decodes a journal row's payload into the current form of its kind, upcasting it
    /// when it was written with an older schema.
    ///
    /// # Errors
    ///
    /// [`StoreError::UnknownSchema`] when no decoder exists for `schema`, and
    /// [`StoreError::Decode`] when the bytes do not match it.
    pub fn decode(kind: EventKind, schema: u16, bytes: &[u8]) -> Result<Self, StoreError> {
        if schema == kind.schema() {
            Self::decode_current(kind, bytes)
        } else {
            crate::upcast::decode_older(kind, schema, bytes)
        }
    }

    /// The blobs the event refers to, which garbage collection must keep.
    #[must_use]
    pub fn blob_refs(&self) -> Vec<BlobRef> {
        let mut out = Vec::new();
        match self {
            Self::MessageSent(sent) => message_blobs(&sent.message, &mut out),
            Self::ItemCompleted(item) => item_blobs(&item.content, &mut out),
            Self::ItemUpdated(item) => item_blobs(&item.content, &mut out),
            _ => {}
        }
        out
    }
}

impl std::fmt::Display for EventKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::marker::PhantomData;

    use simmr_proto::{
        Answer, AnswerItem, ClientAuth, ClientMsg, NeedsYouOwner, RecordedAnswer, Request,
        SecretScope, SecretString,
    };

    use super::*;
    use crate::actor::Actor;
    use crate::payload::{ItemContent, LimitsReading, Setting, TurnCost};
    use crate::sample;

    /// Pins every kind's name, schema number and aggregate. Changing a line here changes
    /// the file format: only add lines, or bump a schema number with an upcaster.
    #[test]
    fn kind_names_and_schema_numbers_are_pinned() {
        let table: Vec<_> = EventKind::ALL
            .iter()
            .map(|k| (k.name(), k.schema(), k.aggregate()))
            .collect();
        assert_eq!(
            table,
            [
                ("chat.created", 1, AggKind::Chat),
                ("chat.renamed", 1, AggKind::Chat),
                ("chat.archived", 1, AggKind::Chat),
                ("chat.message_sent", 1, AggKind::Chat),
                ("chat.session_attached", 1, AggKind::Chat),
                ("chat.config_set", 1, AggKind::Chat),
                ("session.started", 1, AggKind::Session),
                ("session.resumed", 1, AggKind::Session),
                ("session.config_changed", 1, AggKind::Session),
                ("session.turn_started", 1, AggKind::Session),
                ("session.item_completed", 1, AggKind::Session),
                ("session.item_updated", 1, AggKind::Session),
                ("session.usage_recorded", 1, AggKind::Session),
                ("session.limits_observed", 1, AggKind::Session),
                ("session.compacted", 1, AggKind::Session),
                ("session.turn_ended", 1, AggKind::Session),
                ("session.suspended", 1, AggKind::Session),
                ("session.lost", 1, AggKind::Session),
                ("session.ended", 1, AggKind::Session),
                ("needs_you.raised", 1, AggKind::NeedsYou),
                ("needs_you.answered", 1, AggKind::NeedsYou),
                ("needs_you.voided", 1, AggKind::NeedsYou),
                ("settings.changed", 1, AggKind::Settings),
            ]
        );
    }

    #[test]
    fn kind_names_are_unique_and_read_back() {
        let names: HashSet<_> = EventKind::ALL.iter().map(|k| k.name()).collect();
        assert_eq!(names.len(), EventKind::ALL.len());
        for kind in EventKind::ALL {
            assert_eq!(EventKind::from_name(kind.name()), Some(*kind));
            assert!(kind.schema() >= 1);
            let family = kind.name().split('.').next().unwrap();
            assert!(
                ["chat", "session", "needs_you", "settings"].contains(&family),
                "{kind} is in a known family"
            );
        }
        assert_eq!(EventKind::from_name("chat.deleted"), None);
    }

    #[test]
    fn every_payload_round_trips_through_messagepack() {
        let events = sample::all_kinds();
        let kinds: HashSet<_> = events.iter().map(Event::kind).collect();
        assert_eq!(
            kinds.len(),
            EventKind::ALL.len(),
            "the sample covers every kind"
        );

        for event in events {
            let kind = event.kind();
            let bytes = event.encode_payload().unwrap();
            let decoded = Event::decode(kind, kind.schema(), &bytes).unwrap();
            assert_eq!(decoded, event, "{kind}");
        }
    }

    #[test]
    fn payloads_are_maps_with_named_fields() {
        let event = Event::from(crate::payload::ChatRenamed {
            title: "VAT fix".to_owned(),
        });
        let bytes = event.encode_payload().unwrap();
        assert_eq!(bytes[0], 0x81, "a fixmap of one entry");
        assert_eq!(&bytes[1..7], b"\xa5title");
    }

    #[test]
    fn a_payload_of_another_kind_does_not_decode() {
        let bytes = Event::from(crate::payload::ChatRenamed {
            title: "x".to_owned(),
        })
        .encode_payload()
        .unwrap();
        assert!(matches!(
            Event::decode(EventKind::TurnStarted, 1, &bytes),
            Err(StoreError::Decode { .. })
        ));
    }

    #[test]
    fn an_optional_field_added_later_reads_as_absent_from_older_rows() {
        // An empty map is what a row written before `native_id` existed would hold.
        let decoded = Event::decode(EventKind::SessionResumed, 1, &[0x80]).unwrap();
        assert_eq!(
            decoded,
            crate::payload::SessionResumed { native_id: None }.into()
        );
    }

    #[test]
    fn unknown_schema_numbers_are_refused() {
        let bytes = sample::all_kinds()[0].encode_payload().unwrap();
        let kind = EventKind::ChatCreated;
        for schema in [0, kind.schema() + 1] {
            assert!(matches!(
                Event::decode(kind, schema, &bytes),
                Err(StoreError::UnknownSchema { .. })
            ));
        }
    }

    #[test]
    fn a_password_answer_is_journaled_without_its_value() {
        const CANARY: &str = "canary-pw-journal-91Xe";
        let answer = Answer::Password {
            secret: SecretString::new(CANARY.to_owned()),
            scope: SecretScope::RestOfChatOrTask,
        };
        let (recorded, secret) = answer.into_record();
        assert!(secret.is_some());

        let event = Event::from(NeedsYouAnswered {
            by: simmr_proto::Answerer::Desktop,
            answer: recorded,
        });
        let bytes = event.encode_payload().unwrap();
        assert!(!bytes.windows(CANARY.len()).any(|w| w == CANARY.as_bytes()));
        let Event::NeedsYouAnswered(decoded) =
            Event::decode(EventKind::NeedsYouAnswered, 1, &bytes).unwrap()
        else {
            panic!("wrong variant");
        };
        assert_eq!(
            decoded.answer,
            RecordedAnswer::Password {
                scope: SecretScope::RestOfChatOrTask
            }
        );
    }

    #[test]
    fn blob_refs_cover_message_parts_and_tool_output() {
        for event in sample::all_kinds() {
            let refs = event.blob_refs();
            match &event {
                Event::MessageSent(_) => assert_eq!(refs.len(), 1, "the image part"),
                Event::ItemUpdated(u) if matches!(u.content, ItemContent::ToolCall(_)) => {
                    assert_eq!(refs.len(), 1, "the full tool output");
                }
                _ => {}
            }
        }
    }

    /// Answers at compile time whether a type may be journaled: it serializes with serde and
    /// is checked to hold no secret.
    struct Probe<T>(PhantomData<T>);

    trait NotJournalable {
        const JOURNALABLE: bool = false;
    }

    impl<T> NotJournalable for Probe<T> {}

    /// Shadows the trait's constant, but only for types the journal may write and read.
    impl<T: Serialize + DeserializeOwned + NoSecret> Probe<T> {
        const JOURNALABLE: bool = true;
    }

    macro_rules! assert_journalable {
        ($($ty:ty),+ $(,)?) => {
            $( const { assert!(Probe::<$ty>::JOURNALABLE, stringify!($ty)) }; )+
        };
    }

    macro_rules! assert_not_journalable {
        ($($ty:ty),+ $(,)?) => {
            $( const { assert!(!Probe::<$ty>::JOURNALABLE, stringify!($ty)) }; )+
        };
    }

    #[test]
    fn payloads_may_be_journaled_and_wire_types_with_secrets_may_not() {
        assert_journalable!(
            ChatCreated,
            ChatRenamed,
            ChatArchived,
            MessageSent,
            SessionAttached,
            ChatConfigSet,
            SessionStarted,
            SessionResumed,
            SessionConfigChanged,
            TurnStarted,
            ItemCompleted,
            ItemUpdated,
            UsageRecorded,
            LimitsObserved,
            SessionCompacted,
            TurnEnded,
            SessionSuspended,
            SessionLost,
            SessionEnded,
            NeedsYouRaised,
            NeedsYouAnswered,
            NeedsYouVoided,
            SettingsChanged,
            Actor,
            ItemContent,
            LimitsReading,
            Setting,
            TurnCost,
            NeedsYouOwner,
            RecordedAnswer,
        );
        // Types that carry a password or a token. Some of them serialize for the wire, which
        // is why serde alone is not the check.
        assert_not_journalable!(
            Answer,
            SecretString,
            AnswerItem,
            Request,
            ClientMsg,
            ClientAuth
        );
    }
}
