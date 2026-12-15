//! `fuzz_gourl`: the input as text (invalid UTF-8 replaced). The URL parsers
//! read all of it; the origin matcher reads NUL-separated fields: the
//! `allowed_origins` setting, the `Origin` value (the whole input when there
//! is no NUL) and the `Sec-Fetch-Site` value.

use cabby_core::fuzzing::gourl_parse_and_format;
use cabby_core::gourl::{parse_query, path_unescape, query_unescape};
use cabby_server::fuzzing::without_restore_credential;
use cabby_server::server::AllowedOrigins;

use crate::input::carries_restore_credential;

pub(crate) fn run(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    url(&text);
    unescapes(&text);
    restore_credential(&text);
    origins(&text);
}

/// Go `url.Parse` and `URL.String()`: the output stays within the escaping of
/// every byte, and parses again without a panic.
fn url(raw: &str) {
    let Ok(formatted) = gourl_parse_and_format(raw) else { return };
    // Each byte (a decoded `%XX` may become U+FFFD) is written as at most
    // three bytes, plus a few separators.
    assert!(formatted.len() <= 3 * raw.len() + 16, "URL grew from {} to {} bytes", raw.len(), formatted.len());
    let _ = gourl_parse_and_format(&formatted);
}

/// Unescaping never makes the text longer.
fn unescapes(raw: &str) {
    type Unescape = fn(&str) -> Result<Vec<u8>, cabby_core::gourl::ParseError>;
    for (name, unescape) in [("query", query_unescape as Unescape), ("path", path_unescape as Unescape)] {
        if let Ok(bytes) = unescape(raw) {
            assert!(bytes.len() <= raw.len(), "{name} unescape grew {} bytes to {}", raw.len(), bytes.len());
        }
    }
    let (pairs, _) = parse_query(raw);
    let decoded: usize = pairs.iter().map(|(k, v)| k.len() + v.len()).sum();
    assert!(decoded <= raw.len(), "query pairs of {} bytes decode to {decoded}", raw.len());
}

/// The URL the application gets keeps no restore credential, and everything
/// else as it was.
fn restore_credential(raw: &str) {
    for url in [raw.to_owned(), format!("ws://example.com/cable?{raw}")] {
        let out = without_restore_credential(&url);
        assert!(!carries_restore_credential(&out), "restore credential kept: {url:?} -> {out:?}");
        assert_eq!(out, without_restore_credential(&out), "not idempotent for {url:?}");
        match url.split_once('?') {
            None => assert_eq!(url, out),
            Some((base, _)) => {
                assert_eq!(Some(base), out.split_once('?').map_or(Some(out.as_str()), |(b, _)| Some(b)));
                if !carries_restore_credential(&url) {
                    assert_eq!(url, out, "a URL without a credential changed");
                }
            }
        }
    }
}

/// Whether an `Origin` value (lower-cased, as matched) has a scheme and an
/// authority: `<scheme>://...` before any `#`.
fn has_scheme_and_authority(origin: &str) -> bool {
    let origin = origin.split('#').next().unwrap_or_default();
    let Some((scheme, rest)) = origin.split_once(':') else { return false };
    let mut chars = scheme.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        && rest.starts_with("//")
}

/// The `allowed_origins` matcher: an opaque `null` origin, an origin without
/// a scheme and authority, and one with a control character (CR and LF
/// included) before its fragment never match a non-empty setting; entries
/// with userinfo never match and are reported.
fn origins(text: &str) {
    let mut fields = text.split('\0');
    let setting = fields.next().unwrap_or_default();
    let origin = fields.next().unwrap_or(setting);
    let site = fields.next().unwrap_or_default();

    let (allowed_origins, invalid) = AllowedOrigins::parse(setting);
    let _ = allowed_origins.allows_every_site();
    let allows = allowed_origins.allows(origin);

    let refuses = if origin.is_empty() {
        !allowed_origins.allows_any() && site.eq_ignore_ascii_case("cross-site")
    } else {
        !allows
    };
    assert_eq!(refuses, allowed_origins.refuses(origin, site), "setting {setting:?}, origin {origin:?}");

    if allowed_origins.allows_any() {
        assert!(allows);
        return;
    }
    for denied in [
        "null",
        "",
        "example.com",
        "//example.com",
        "http:example.com",
        "http://example.com\r\n",
        "http://example.com/\r\n",
    ] {
        assert!(!allowed_origins.allows(denied), "setting {setting:?} allows {denied:?}");
    }
    let lower = origin.to_lowercase();
    if !has_scheme_and_authority(&lower) {
        assert!(!allows, "setting {setting:?} allows {origin:?}, which has no scheme and authority");
    }
    let before_fragment = lower.split('#').next().unwrap_or_default();
    if before_fragment.bytes().any(|b| b < b' ' || b == 0x7f) {
        assert!(!allows, "setting {setting:?} allows {origin:?}, which has a control character");
    }
    for entry in setting.split(',').map(str::trim) {
        if entry.split_once("://").is_some_and(|(_, rest)| rest.contains('@')) {
            assert!(invalid.iter().any(|e| e.entry == entry), "entry {entry:?} with userinfo is not reported");
        }
    }
}
