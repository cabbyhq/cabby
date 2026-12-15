//! `fuzz_message_verifier`: mode `0` reads NUL-separated fields `<key>`,
//! `<message>`; mode `1` signs `<payload>` (JSON bytes) with `<key>` as Rails
//! does, `base64(payload)--hex(hmac)`, and a non-zero `<mutate>` byte flips a
//! digit of the digest.
//!
//! An empty key verifies nothing, a changed digest fails, a correctly signed
//! payload decodes exactly when it is JSON within serde_json's nesting limit,
//! and what `generate` signs verifies.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use cabby_core::utils::MessageVerifier;
use serde_json::Value;

use crate::input::{Fields, has_double_dash, hex, hmac_sha256, mode};

pub(crate) fn run(data: &[u8]) {
    let Some((mode, rest)) = mode(data, 2) else { return };
    let mut fields = Fields::new(rest);
    let key = fields.text();
    match mode {
        0 => {
            let message = fields.text();
            check(&key, &message);
        }
        _ => {
            let payload = fields.bytes();
            let mutate = fields.byte();
            let data = STANDARD.encode(payload);
            let mut digest = hex(&hmac_sha256(key.as_bytes(), data.as_bytes()));
            if mutate != 0 {
                let at = usize::from(mutate) % digest.len();
                let flipped = if digest.as_bytes()[at] == b'0' { "1" } else { "0" };
                digest.replace_range(at..=at, flipped);
            }
            let message = format!("{data}--{digest}");
            let verified = check(&key, &message);
            if key.is_empty() || mutate != 0 {
                assert!(verified.is_none(), "a message verified with an empty key or a changed digest");
            } else {
                let json = serde_json::from_slice::<Value>(payload);
                assert_eq!(json.is_ok(), verified.is_some(), "decoding a signed payload: {:?}", json.err());
            }
        }
    }
}

/// Verifies `message` with `key`; checks what must hold for any message.
fn check(key: &str, message: &str) -> Option<Value> {
    let verifier = MessageVerifier::new(key);
    let valid = verifier.validate(message).is_ok();
    let verified = verifier.verified(message);
    if verified.is_ok() {
        assert!(valid, "verified() without validate()");
    }
    if valid {
        assert!(!key.is_empty(), "a message validated with an empty key");
        let (data, digest) = message.split_once("--").expect("two parts");
        assert!(!has_double_dash(digest.as_bytes()), "more than two parts");
        assert_eq!(hex(&hmac_sha256(key.as_bytes(), data.as_bytes())), digest, "validated with another digest");
    }
    assert!(MessageVerifier::new("").validate(message).is_err(), "validated with an empty key");

    let value = verified.ok()?;
    if let Ok(signed) = verifier.generate(&value) {
        assert!(verifier.validate(&signed).is_ok(), "generate() signed what validate() refuses");
        assert!(verifier.verified(&signed).is_ok(), "generate() signed what verified() refuses");
    }
    Some(value)
}
