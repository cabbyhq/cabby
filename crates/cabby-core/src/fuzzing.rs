//! Entry points for the fuzz harness (`crates/cabby-fuzz-harness`): thin
//! wrappers around parsers that are private to this crate. Built with the
//! `fuzzing` feature (and in this crate's tests) only; not part of the public
//! API.

use std::time::SystemTime;

use serde_json::{Map, Value};

pub use crate::gojson::deep::{MAX_KEPT_DEPTH, MAX_NESTING_DEPTH};

/// The longest JWT accepted, in bytes.
pub const MAX_JWT_BYTES: usize = crate::identity::MAX_TOKEN_BYTES;

/// The longest JWT header segment accepted, as encoded, in bytes.
pub const MAX_JWT_HEADER_BYTES: usize = crate::identity::MAX_HEADER_SEGMENT_BYTES;

/// Go `url.Parse`, then `URL.String()` of the result. The error is Go's
/// `*url.Error` text.
pub fn gourl_parse_and_format(raw: &str) -> Result<String, String> {
    crate::gourl::GoUrl::parse(raw).map(|u| u.to_string()).map_err(|e| e.to_string())
}

/// Lets the current thread decode as a deep-nesting thread does
/// ([`crate::gojson::deep::with_deep_nesting`]). Only for a thread whose stack
/// fits Go's nesting limit (64 MiB).
pub fn enter_deep_thread() {
    crate::gojson::deep::enter_deep_thread();
}

/// Whether arrays and objects in `value` nest deeper than `limit`.
pub fn nests_deeper(value: &Value, limit: usize) -> bool {
    crate::gojson::deep::nests_deeper(value, limit)
}

/// Why a JWT was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JwtRefusal {
    /// The signature is valid, but `exp` has passed.
    Expired,
    /// Any other failure, with its text.
    Invalid(String),
}

/// Verifies an HMAC-signed JWT at `now`, as the JWT identifier does, and
/// returns its claims.
pub fn verify_hmac_jwt(token: &str, secret: &[u8], now: SystemTime) -> Result<Map<String, Value>, JwtRefusal> {
    crate::identity::verify_hmac_jwt(token, secret, now).map_err(|e| match e {
        crate::identity::JwtError::Expired => JwtRefusal::Expired,
        crate::identity::JwtError::Invalid(text) => JwtRefusal::Invalid(text),
    })
}

/// A NumericDate claim in Unix nanoseconds (`Some(None)`: absent or `0`;
/// `None`: not a number).
pub fn numeric_date(claims: &Map<String, Value>, key: &str) -> Option<Option<i128>> {
    crate::identity::numeric_date(claims, key).ok()
}
