//! A string that holds a secret, such as a sudo password typed by the user.

use std::fmt;

use zeroize::Zeroizing;

/// A secret typed by the user, held only in memory.
///
/// - Its bytes are zeroed when it is dropped.
/// - `Debug` prints `[redacted]`, so a type that derives `Debug` around it stays safe to log.
/// - It does not implement `Serialize` or `Deserialize`. The one wire type that carries it,
///   [`Answer::Password`](crate::Answer::Password), goes through a serializer private to this
///   crate. Journal, snapshot and delta types therefore cannot hold one and still derive
///   `Serialize`.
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
        self.0.as_bytes() == other.0.as_bytes()
    }
}

impl Eq for SecretString {}

/// Serializer for the wire answer that carries a secret. Private to the crate on purpose.
pub(crate) mod wire {
    use serde::{Deserialize, Deserializer, Serializer};

    use super::SecretString;

    pub(crate) fn serialize<S: Serializer>(secret: &SecretString, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(secret.expose())
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SecretString, D::Error> {
        String::deserialize(d).map(SecretString::new)
    }
}

#[cfg(test)]
mod tests {
    use std::marker::PhantomData;

    use super::*;

    #[test]
    fn debug_is_redacted() {
        let secret = SecretString::new("canary-4f1d".to_owned());
        assert_eq!(format!("{secret:?}"), "[redacted]");
        assert_eq!(format!("{:?}", Some(&secret)), "Some([redacted])");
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
    fn secret_string_cannot_be_serialized_outside_the_crate() {
        const { assert!(Probe::<String>::SERIALIZE, "the probe detects Serialize") };
        const { assert!(!Probe::<SecretString>::SERIALIZE) };
    }
}
