//! Reading structured inputs from fuzzer bytes.

use std::borrow::Cow;

/// The fields of an input, separated by NUL bytes; a missing field is empty.
pub(crate) struct Fields<'a>(std::slice::Split<'a, u8, fn(&u8) -> bool>);

impl<'a> Fields<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        let nul: fn(&u8) -> bool = |b| *b == 0;
        Self(data.split(nul))
    }

    /// The next field's bytes.
    pub(crate) fn bytes(&mut self) -> &'a [u8] {
        self.0.next().unwrap_or_default()
    }

    /// The next field as text (invalid UTF-8 replaced).
    pub(crate) fn text(&mut self) -> Cow<'a, str> {
        String::from_utf8_lossy(self.bytes())
    }

    /// The first byte of the next field (0 when empty).
    pub(crate) fn byte(&mut self) -> u8 {
        self.bytes().first().copied().unwrap_or(0)
    }
}

/// The mode an input selects with its first byte (`modes` of them; an ASCII
/// digit selects its value), and the rest of the input.
pub(crate) fn mode(data: &[u8], modes: u8) -> Option<(u8, &[u8])> {
    let (&first, rest) = data.split_first()?;
    let value = if first.is_ascii_digit() { first - b'0' } else { first };
    Some((value % modes, rest))
}

/// How deep arrays and objects nest in `raw` outside strings, counted as
/// Cabby's deep-nesting check counts them (any bytes, valid JSON or not).
pub(crate) fn json_depth(raw: &[u8]) -> usize {
    let (mut depth, mut max, mut in_string, mut escaped) = (0usize, 0usize, false, false);
    for &b in raw {
        if in_string {
            match b {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                max = max.max(depth);
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    max
}

/// Lowercase hex.
pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// HMAC-SHA256 of `input` with `key`.
pub(crate) fn hmac_sha256(key: &[u8], input: &[u8]) -> Vec<u8> {
    use hmac::{KeyInit, Mac};
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(key).expect("HMAC takes keys of any length");
    mac.update(input);
    mac.finalize().into_bytes().to_vec()
}

/// Percent-encodes every byte but the URL's unreserved characters.
pub(crate) fn percent_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    for &b in bytes {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Whether a query pair of `url` is a session restore credential: the key
/// `sid` (escaped or not) with `--` in its value (escaped or not).
pub(crate) fn carries_restore_credential(url: &str) -> bool {
    use cabby_core::gourl::query_unescape;
    let Some((_, query)) = url.split_once('?') else { return false };
    query.split('&').any(|part| {
        let Some((key, value)) = part.split_once('=') else { return false };
        query_unescape(key).is_ok_and(|k| k == b"sid")
            && (value.contains("--") || query_unescape(value).is_ok_and(|v| has_double_dash(&v)))
    })
}

/// Whether a byte string contains `--`.
pub(crate) fn has_double_dash(bytes: &[u8]) -> bool {
    bytes.windows(2).any(|pair| pair == b"--")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_are_separated_by_nul() {
        let mut fields = Fields::new(b"a\0\0b");
        assert_eq!(b"a", fields.bytes());
        assert_eq!(b"", fields.bytes());
        assert_eq!("b", fields.text());
        assert_eq!(b"", fields.bytes());
        assert_eq!(0, fields.byte());
    }

    #[test]
    fn modes_read_ascii_digits() {
        assert_eq!(Some((1, &b"x"[..])), mode(b"1x", 2));
        assert_eq!(Some((0, &b""[..])), mode(b"2", 2));
        assert_eq!(None, mode(b"", 2));
    }

    #[test]
    fn depth_skips_strings() {
        assert_eq!(2, json_depth(br#"{"a":["[[[\"[["]}"#));
        assert_eq!(0, json_depth(b"]]]"));
        assert_eq!(3, json_depth(b"[[[")); // unbalanced still counts
    }
}
