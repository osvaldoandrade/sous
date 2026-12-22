//! The request and answer bodies of the API, one type per schema of
//! `api/openapi/openapi.yaml`.
//!
//! The field names are the wire names. A field the schema does not require is
//! an `Option`, left out of a request when it is `None`. A required field that
//! the schema lets be `null` is an `Option` too, and is always written. The
//! pages of the lists, `<X>List` in the document, are [`List<X>`](List).
//!
//! Answers keep working when a newer server adds fields: unknown fields are
//! ignored, and an enumeration keeps an unknown value in its `Other` variant.
//! The types of answers are `#[non_exhaustive]`, so that fields can be added
//! to them; the types of requests are not, and implement `Default` for
//! building with `..Default::default()`.

mod enums;

mod activations;
mod auth;
mod common;
mod errors;
mod functions;
mod info;
mod invocations;
mod tenants;
mod triggers;
mod versions;

#[cfg(test)]
mod schema_check;

pub use activations::*;
pub use auth::*;
pub use common::*;
pub use errors::*;
pub use functions::*;
pub use info::*;
pub use invocations::*;
pub use tenants::*;
pub use triggers::*;
pub use versions::*;

/// Serde helpers for the wire forms of package `api` of the server.
pub(crate) mod wire {
    use serde::{Deserialize, Deserializer, Serializer};

    /// Reads `null` as the empty value: the server writes a nil Go slice or
    /// map as `null`.
    pub(crate) fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
    where
        D: Deserializer<'de>,
        T: Default + Deserialize<'de>,
    {
        Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
    }

    /// Bytes as standard base64 with padding, as Go writes a `[]byte`.
    pub(crate) mod base64_bytes {
        use super::*;
        use base64::Engine as _;
        use base64::engine::general_purpose::STANDARD;

        pub(crate) fn serialize<S: Serializer>(
            bytes: &[u8],
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            serializer.serialize_str(&STANDARD.encode(bytes))
        }

        pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Vec<u8>, D::Error> {
            let text = Option::<String>::deserialize(deserializer)?.unwrap_or_default();
            STANDARD
                .decode(text.as_bytes())
                .map_err(serde::de::Error::custom)
        }
    }
}
