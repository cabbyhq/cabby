//! Rails-compatible message verifier (upstream `utils.MessageVerifier`, which follows
//! `ActiveSupport::MessageVerifier` with SHA-256 digests).
//!
//! A message is `base64(json(payload)) + "--" + hex(hmac_sha256(key, base64 part))`.
//! The JSON is encoded the way Go's `encoding/json` does it (sorted object keys, HTML
//! characters escaped as `\u003c`, `\u003e` and `\u0026`, Go float formatting), so
//! tokens match the ones Go and Rails produce byte for byte. Error texts are upstream's.

use base64::Engine as _;
use base64::engine::{GeneralPurpose, GeneralPurposeConfig};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::Value;
use sha2::Sha256;

/// A verification failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct VerifierError(pub String);

/// Go's `base64.StdEncoding`: padded, and lenient about the unused bits of the last symbol.
const GO_STD_ENCODING: GeneralPurpose =
    GeneralPurpose::new(&base64::alphabet::STANDARD, GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true));

/// Rails-compatible `MessageVerifier` (Base64 JSON payload + `--` + HMAC-SHA256 hex digest).
#[derive(Clone)]
pub struct MessageVerifier {
    key: Vec<u8>,
}

crate::redacted_debug!(MessageVerifier, show [], hide [key]);

impl MessageVerifier {
    pub fn new(key: &str) -> Self {
        MessageVerifier { key: key.as_bytes().to_vec() }
    }

    /// Signs a JSON-encodable payload. Fails for a number that no Go `float64`
    /// holds.
    pub fn generate(&self, payload: &Value) -> Result<String, VerifierError> {
        let mut payload = payload.clone();
        go_numbers(&mut payload).map_err(VerifierError)?;
        let encoded = GO_STD_ENCODING.encode(crate::gojson::to_vec(&payload));
        let signature = self.sign(encoded.as_bytes());
        Ok(encoded + "--" + &signature)
    }

    /// Verifies and decodes a signed message.
    pub fn verified(&self, msg: &str) -> Result<Value, VerifierError> {
        self.validate(msg).map_err(|e| VerifierError(format!("failed to verify message, cause: {e}")))?;

        let data = msg.split("--").next().unwrap_or_default();
        let json = decode_base64(data)?;
        serde_json::from_slice(&json).map_err(|e| VerifierError(e.to_string()))
    }

    /// Checks the signature only.
    pub fn validate(&self, msg: &str) -> Result<(), VerifierError> {
        if self.key.is_empty() {
            return Err(VerifierError("verification key is empty".into()));
        }
        if msg.is_empty() {
            return Err(VerifierError("message is empty".into()));
        }
        let parts = msg.split("--").count();
        if parts != 2 {
            return Err(VerifierError(format!("message must contain 2 parts, got {parts}")));
        }
        let (data, digest) = msg.split_once("--").expect("two parts");
        if self.verify_signature(data.as_bytes(), digest.as_bytes()) {
            Ok(())
        } else {
            Err(VerifierError("invalid signature".into()))
        }
    }

    /// The lowercase hex HMAC-SHA256 digest of `payload` (upstream `Sign`).
    pub fn sign(&self, payload: &[u8]) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).expect("HMAC accepts any key length");
        mac.update(payload);
        super::hex(&mac.finalize().into_bytes())
    }

    /// Constant-time comparison of `digest` with the expected hex digest (upstream
    /// `VerifySignature`).
    pub fn verify_signature(&self, payload: &[u8], digest: &[u8]) -> bool {
        let actual = self.sign(payload);
        crate::utils::constant_time_eq(actual.as_bytes(), digest)
    }
}

/// Go's `base64.StdEncoding.DecodeString`, which skips CR and LF.
fn decode_base64(data: &str) -> Result<Vec<u8>, VerifierError> {
    let cleaned: std::borrow::Cow<'_, str> = if data.contains(['\r', '\n']) {
        data.chars().filter(|c| *c != '\r' && *c != '\n').collect::<String>().into()
    } else {
        data.into()
    };
    GO_STD_ENCODING.decode(cleaned.as_bytes()).map_err(|e| {
        use base64::DecodeError::*;
        let at = match e {
            InvalidByte(offset, _) | InvalidLastSymbol(offset, _) => offset,
            InvalidLength(len) => len,
            InvalidPadding => cleaned.len(),
        };
        VerifierError(format!("illegal base64 data at input byte {at}"))
    })
}

/// Gives the numbers of `v` the text Go's `json.Marshal` writes for the
/// equivalent Go value: integers as they are, other numbers as a `float64`
/// ([`crate::gojson::to_go_interface`]). The rest of the encoding is
/// [`crate::gojson`]'s: sorted object keys, HTML characters escaped.
fn go_numbers(v: &mut Value) -> Result<(), String> {
    match v {
        Value::Number(n) if n.is_i64() || n.is_u64() => Ok(()),
        Value::Number(_) => crate::gojson::to_go_interface(v),
        Value::Array(items) => items.iter_mut().try_for_each(go_numbers),
        Value::Object(map) => map.values_mut().try_for_each(go_numbers),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn go_json(v: &Value) -> String {
        let mut v = v.clone();
        go_numbers(&mut v).expect("numbers Go holds");
        crate::gojson::to_string(&v)
    }

    #[test]
    fn encodes_like_go() {
        assert_eq!(
            r#"{"a":[1,-2,1.5],"b":"\u003cx\u003e \u0026 \"q\"\n"}"#,
            go_json(&json!({"b": "<x> & \"q\"\n", "a": [1, -2, 1.5]}))
        );
        assert_eq!("1e+21", go_json(&json!(1e21)));
        assert_eq!("1e-7", go_json(&json!(1e-7)));
        assert_eq!("0.000001", go_json(&json!(0.000001)));
        assert_eq!("100000000000000000000", go_json(&json!(1e20)));
        assert_eq!(r#""\u0001\u2028""#, go_json(&json!("\u{1}\u{2028}")));
        assert_eq!("[9007199254740993,1.1]", go_json(&serde_json::from_str("[9007199254740993, 1.10]").unwrap()));
    }

    /// A number no Go `float64` holds (`1e+999`) is refused when the payload's
    /// JSON is read, so no payload holds one; every number of a payload is
    /// signed as the `float64` Go would sign.
    #[test]
    fn a_number_go_cannot_hold_is_not_a_payload() {
        assert!(serde_json::from_str::<Value>(r#"{"n":[1e+999]}"#).is_err());

        let payload: Value = serde_json::from_str(r#"{"n":[1.7976931348623157e308,1e2,1.50]}"#).expect("JSON");

        assert_eq!(r#"{"n":[1.7976931348623157e+308,100,1.5]}"#, go_json(&payload));
    }

    #[test]
    fn reports_upstream_errors() {
        let v = MessageVerifier::new("k");
        assert_eq!("message is empty", v.validate("").unwrap_err().0);
        assert_eq!("message must contain 2 parts, got 3", v.validate("a--b--c").unwrap_err().0);
        assert_eq!("failed to verify message, cause: invalid signature", v.verified("a--b").unwrap_err().0);
        assert_eq!("verification key is empty", MessageVerifier::new("").validate("a--b").unwrap_err().0);
        let signed = v.generate(&json!({"x": [1, "y"]})).unwrap();
        assert_eq!(json!({"x": [1, "y"]}), v.verified(&signed).unwrap());
    }
}
