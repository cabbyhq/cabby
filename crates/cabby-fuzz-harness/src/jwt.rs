//! `fuzz_jwt`: mode `0` reads NUL-separated fields `<token>`, `<secret>`;
//! mode `1` builds a token from `<alg>`, `<header JSON>` (empty: `{"alg":
//! <alg>,"typ":"JWT"}`), `<claims JSON>` and a signature byte: `0` signs it
//! with the test key (HMAC with `<alg>`'s hash, SHA-256 for other names), `1`
//! flips a bit of that signature, `2` leaves it empty, `3` signs with another
//! key.
//!
//! A token verifies only with a non-empty key, an HMAC algorithm and its
//! signature; nothing else (`none`, `RS256`, `ES256`, `EdDSA`) is accepted,
//! and the claims are read only after the signature is checked. Tokens and
//! header segments over the size limits fail before anything is decoded.

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use cabby_core::common::{SessionEnv, Status};
use cabby_core::fuzzing::{JwtRefusal, MAX_JWT_BYTES, MAX_JWT_HEADER_BYTES, numeric_date, verify_hmac_jwt};
use cabby_core::identity::{Identifier as _, JwtConfig, JwtIdentifier};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Map, Value};
use sha2::{Sha256, Sha384, Sha512};

use crate::input::{Fields, mode, percent_encode};

/// The key mode `1` signs with, and verifies with.
const KEY: &[u8] = b"cabby-fuzz-test-key";

/// The time tokens are verified at (2027-01-15).
fn now() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_800_000_000)
}

pub(crate) fn run(data: &[u8]) {
    let Some((mode, rest)) = mode(data, 2) else { return };
    let mut fields = Fields::new(rest);
    match mode {
        0 => {
            let token = fields.text();
            let secret = fields.bytes();
            let _ = check(&token, secret);
            identify(&token, &String::from_utf8_lossy(secret));
        }
        _ => signed(&mut fields),
    }
}

fn signed(fields: &mut Fields<'_>) {
    let alg = fields.text();
    let header = match fields.bytes() {
        [] => format!(r#"{{"alg":{},"typ":"JWT"}}"#, Value::from(alg.as_ref())).into_bytes(),
        header => header.to_vec(),
    };
    let claims = fields.bytes();
    let signature_mode = fields.byte() % 4;

    let signing_input = format!("{}.{}", URL_SAFE_NO_PAD.encode(&header), URL_SAFE_NO_PAD.encode(claims));
    let signature = match signature_mode {
        0 => sign(&alg, KEY, signing_input.as_bytes()),
        1 => {
            let mut signature = sign(&alg, KEY, signing_input.as_bytes());
            signature[0] ^= 1;
            signature
        }
        2 => Vec::new(),
        _ => sign(&alg, b"another key", signing_input.as_bytes()),
    };
    let token = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(signature));
    let result = check(&token, KEY);

    if signature_mode != 0 {
        match &result {
            Err(JwtRefusal::Invalid(e)) => {
                assert!(!e.contains("could not JSON decode claim"), "claims decoded before the signature: {e}")
            }
            other => panic!("a token with a bad signature gave {other:?}"),
        }
    } else if token.len() <= MAX_JWT_BYTES
        && is_hmac(header_alg(&header).as_deref())
        && header_alg(&header).as_deref() == Some(&*alg)
        && let Err(JwtRefusal::Invalid(e)) = &result
    {
        assert!(!e.contains("signature is invalid"), "a correctly signed token: {e}");
    }
    if let Ok(claims) = serde_json::from_slice::<Map<String, Value>>(claims) {
        let _ = numeric_date(&claims, "exp");
        let _ = numeric_date(&claims, "nbf");
    }
    identify(&token, std::str::from_utf8(KEY).expect("ASCII"));
}

/// Verifies `token` with `secret` and with an empty key, checking what must
/// hold whatever the token.
fn check(token: &str, secret: &[u8]) -> Result<Map<String, Value>, JwtRefusal> {
    let result = verify_hmac_jwt(token, secret, now());
    assert!(
        matches!(verify_hmac_jwt(token, b"", now()), Err(JwtRefusal::Invalid(_))),
        "a token verified with an empty key"
    );
    let segments: Vec<&str> = token.split('.').collect();
    if token.len() > MAX_JWT_BYTES {
        assert_eq!(Err(JwtRefusal::Invalid("token is malformed: token is too long".into())), result);
        return result;
    }
    if segments.len() == 3 && segments[0].len() > MAX_JWT_HEADER_BYTES {
        assert_eq!(Err(JwtRefusal::Invalid("token is malformed: header is too long".into())), result);
    }
    if matches!(result, Ok(_) | Err(JwtRefusal::Expired)) {
        // The signature was checked: an HMAC algorithm, and the right digest.
        assert!(!secret.is_empty());
        let alg = decode_segment(segments[0]).and_then(|h| header_alg(&h));
        assert!(is_hmac(alg.as_deref()), "a token verified with algorithm {alg:?}");
        let alg = alg.expect("an algorithm");
        let signing_input = &token[..segments[0].len() + 1 + segments[1].len()];
        assert_eq!(
            decode_segment(segments[2]),
            Some(sign(&alg, secret, signing_input.as_bytes())),
            "a token verified with another signature"
        );
    }
    result
}

/// The JWT identifier with `secret`, the token in the query and in the
/// header: an empty secret identifies nobody, and an identified connection
/// carries a verified token.
fn identify(token: &str, secret: &str) {
    let identifier = JwtIdentifier::new(&JwtConfig::new(secret));
    let in_query = SessionEnv {
        url: format!("ws://example.com/cable?jid={}", percent_encode(token.as_bytes())).into(),
        ..Default::default()
    };
    let in_header = SessionEnv {
        url: "ws://example.com/cable".into(),
        headers: Some(HashMap::from([("x-jid".to_owned(), token.to_owned())]).into()),
        ..Default::default()
    };
    for env in [in_query, in_header] {
        let outcome = identifier.identify("sid", &env);
        if outcome.result.as_ref().is_some_and(|r| r.status == Status::Success) {
            assert!(!secret.is_empty(), "identified with an empty secret");
            let verified = verify_hmac_jwt(token, secret.as_bytes(), SystemTime::now());
            assert!(!matches!(verified, Err(JwtRefusal::Invalid(_))), "identified with an invalid token");
        }
    }
}

fn is_hmac(alg: Option<&str>) -> bool {
    matches!(alg, Some("HS256" | "HS384" | "HS512"))
}

/// The `alg` of a JSON header.
fn header_alg(header: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(header).ok()?;
    value.get("alg")?.as_str().map(str::to_owned)
}

/// A token segment as golang-jwt decodes it (CR and LF skipped, no padding,
/// trailing bits ignored).
fn decode_segment(segment: &str) -> Option<Vec<u8>> {
    const ENGINE: GeneralPurpose = GeneralPurpose::new(
        &base64::alphabet::URL_SAFE,
        GeneralPurposeConfig::new()
            .with_decode_allow_trailing_bits(true)
            .with_decode_padding_mode(DecodePaddingMode::RequireNone),
    );
    let cleaned: String = segment.chars().filter(|c| !matches!(c, '\r' | '\n')).collect();
    ENGINE.decode(cleaned).ok()
}

/// The HMAC of `input` for `alg` (SHA-256 for names other than HS384 and HS512).
fn sign(alg: &str, key: &[u8], input: &[u8]) -> Vec<u8> {
    fn mac<M: Mac + KeyInit>(key: &[u8], input: &[u8]) -> Vec<u8> {
        let mut mac = <M as KeyInit>::new_from_slice(key).expect("HMAC takes keys of any length");
        mac.update(input);
        mac.finalize().into_bytes().to_vec()
    }
    match alg {
        "HS384" => mac::<Hmac<Sha384>>(key, input),
        "HS512" => mac::<Hmac<Sha512>>(key, input),
        _ => mac::<Hmac<Sha256>>(key, input),
    }
}
