//! A string that holds a secret, such as a sudo password typed by the user.

use std::fmt;

use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

/// A secret typed by the user, held only in memory.
///
/// - Its bytes are zeroed when it is dropped.
/// - `Debug` prints `[redacted]`, so a type that derives `Debug` around it stays safe to log.
/// - It does not implement `Serialize` or `Deserialize`, and neither does
///   [`Answer`](crate::Answer), the type that holds it. Journal, snapshot and delta types
///   therefore cannot hold one and still derive `Serialize`.
/// - The wire types that carry it, [`AnswerItem`](crate::AnswerItem) and
///   [`ClientAuth::McpToken`](crate::ClientAuth::McpToken), go through a serializer private
///   to this crate. It writes only to binary formats such as the MessagePack of a frame and
///   fails on human-readable ones such as JSON, so a debug dump cannot print the secret.
/// - Equality is compared in constant time.
///
/// Reading a secret copies it out of the frame buffer. A reader that decodes frames from a
/// role that can send one should hold its buffer in a `Zeroizing<Vec<u8>>`, or zero it
/// after decoding, so the copy left in the buffer does not outlive the frame.
#[derive(Clone)]
pub struct SecretString(Zeroizing<String>);

impl SecretString {
    /// Takes ownership of a secret.
    #[must_use]
    pub fn new(secret: String) -> Self {
        Self(Zeroizing::new(secret))
    }

    /// Returns the secret, for the one consumer it is meant for.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for SecretString {
    fn from(secret: String) -> Self {
        Self::new(secret)
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl PartialEq for SecretString {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_bytes().ct_eq(other.0.as_bytes()).into()
    }
}

impl Eq for SecretString {}

/// Serializer for wire types that carry a secret. Private to the crate on purpose.
pub(crate) mod wire {
    use serde::{Deserialize, Deserializer, Serializer, ser};

    use super::SecretString;

    /// Writes the secret to a binary format; fails on a human-readable one.
    pub(crate) fn serialize<S: Serializer>(secret: &SecretString, s: S) -> Result<S::Ok, S::Error> {
        if s.is_human_readable() {
            return Err(ser::Error::custom(
                "a secret is only written to binary frames, never to a human-readable format",
            ));
        }
        s.serialize_str(secret.expose())
    }

    /// Reads a secret.
    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SecretString, D::Error> {
        String::deserialize(d).map(SecretString::new)
    }
}

#[cfg(test)]
mod tests {
    use std::marker::PhantomData;

    use super::*;
    use crate::{Answer, RecordedAnswer};

    #[test]
    fn debug_is_redacted() {
        let secret = SecretString::new("canary-4f1d".to_owned());
        assert_eq!(format!("{secret:?}"), "[redacted]");
        assert_eq!(format!("{:?}", Some(&secret)), "Some([redacted])");
    }

    #[test]
    fn equality_compares_contents() {
        let a = SecretString::new("same".to_owned());
        assert_eq!(a, SecretString::new("same".to_owned()));
        assert_ne!(a, SecretString::new("sane".to_owned()));
        assert_ne!(a, SecretString::new("same!".to_owned()));
    }

    /// Answers at compile time whether a type implements `Serialize`.
    struct Probe<T>(PhantomData<T>);

    trait NotSerialize {
        const SERIALIZE: bool = false;
    }

    impl<T> NotSerialize for Probe<T> {}

    /// Shadows the trait's constant, but only when `T: Serialize`.
    impl<T: serde::Serialize> Probe<T> {
        const SERIALIZE: bool = true;
    }

    #[test]
    fn types_holding_a_secret_cannot_be_serialized_outside_the_crate() {
        const { assert!(Probe::<String>::SERIALIZE, "the probe detects Serialize") };
        const {
            assert!(
                Probe::<RecordedAnswer>::SERIALIZE,
                "the recorded form is serializable"
            )
        };
        const { assert!(!Probe::<SecretString>::SERIALIZE) };
        const { assert!(!Probe::<Answer>::SERIALIZE) };
    }
}
