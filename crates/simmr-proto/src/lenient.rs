//! Readers for enums inside frames that every version of a major must decode, such as
//! [`Hello`](crate::Hello) and [`Rejected`](crate::Rejected). A variant this build does not
//! know is skipped and becomes a fallback, instead of failing the whole frame.

use std::fmt;
use std::marker::PhantomData;

use serde::Deserialize;
use serde::de::value::MapAccessDeserializer;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, IntoDeserializer, MapAccess, Visitor};

/// An externally tagged enum whose variant names are listed, so unknown ones can be told
/// apart before the value is read.
pub(crate) trait Variants {
    /// The wire names of every variant.
    const NAMES: &'static [&'static str];
}

/// Reads an optional enum; an unknown variant becomes `None`.
pub(crate) fn variant_or_none<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Variants,
{
    d.deserialize_option(OptionVisitor(PhantomData))
}

/// Reads an enum; an unknown variant becomes `T::default()`.
pub(crate) fn variant_or_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Variants + Default,
{
    d.deserialize_any(VariantVisitor(PhantomData))
        .map(Option::unwrap_or_default)
}

struct OptionVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de> + Variants> Visitor<'de> for OptionVisitor<T> {
    type Value = Option<T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an optional enum")
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(VariantVisitor(PhantomData))
    }
}

struct VariantVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de> + Variants> Visitor<'de> for VariantVisitor<T> {
    type Value = Option<T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an enum variant")
    }

    /// A variant without data is written as its name.
    fn visit_str<E: serde::de::Error>(self, name: &str) -> Result<Self::Value, E> {
        if T::NAMES.contains(&name) {
            T::deserialize(name.into_deserializer()).map(Some)
        } else {
            Ok(None)
        }
    }

    /// A variant with data is written as a map of one entry, name to value.
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let Some(name) = map.next_key::<String>()? else {
            return Ok(None);
        };
        if T::NAMES.contains(&name.as_str()) {
            return T::deserialize(MapAccessDeserializer::new(Replay {
                name: Some(name),
                map,
            }))
            .map(Some);
        }
        map.next_value::<IgnoredAny>()?;
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

/// A map whose first key was already read: yields it again, then the rest of the map.
struct Replay<A> {
    name: Option<String>,
    map: A,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for Replay<A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        match self.name.take() {
            Some(name) => seed.deserialize(name.into_deserializer()).map(Some),
            None => self.map.next_key_seed(seed),
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        self.map.next_value_seed(seed)
    }
}
