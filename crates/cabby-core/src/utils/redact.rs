//! Leaving credentials out of error texts and debug output.

/// Debug output for settings and keys. Destructure every field so that a
/// new field requires an explicit decision about whether to display it.
#[macro_export]
macro_rules! redacted_debug {
    ($ty:ident, show [$($show:ident),* $(,)?], hide [$($hide:ident),+ $(,)?]) => {
        impl ::std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                let Self { $($show,)* $($hide,)+ } = self;
                f.debug_struct(stringify!($ty))
                    $(.field(stringify!($show), $show))*
                    $(.field(stringify!($hide), &if $hide.is_empty() { "" } else { "***" }))+
                    .finish()
            }
        }
    };
}

/// A URL that could not be parsed, for an error text: without its user and
/// password, and without anything else that may be part of them.
///
/// Such a URL may not be well formed (a `/`, `?` or `#` in the password ends the
/// authority early), so everything from the start of the authority up to the
/// last `@` is left out. Without an `@`, what follows the host's colon is left
/// out unless it is a port: it may be a password too (a comma in one splits the
/// URL where URL lists are accepted).
pub fn redact_refused_url(raw: &str) -> String {
    let (prefix, rest) = raw.split_at(authority_start(raw));
    if let Some(at) = rest.rfind('@') {
        return format!("{prefix}{}", &rest[at + 1..]);
    }
    let authority = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    let host_end = match authority.strip_prefix('[') {
        Some(v6) => v6.find(']').map_or(authority.len(), |end| end + 2),
        None => authority.find(':').unwrap_or(authority.len()),
    };
    match authority[host_end..].strip_prefix(':') {
        Some(port) if !port.bytes().all(|b| b.is_ascii_digit()) => format!("{prefix}{}", &authority[..host_end]),
        _ => raw.to_owned(),
    }
}

/// Whether the user info of `raw` may have been cut short (D-080): its
/// authority has no `@`, but an `@` follows it. A `/`, `?` or `#` in a password
/// ends the authority early; when what precedes it reads as a port, the URL
/// parses, with part of the password as the port and the rest in the path,
/// query or fragment.
pub fn userinfo_may_be_cut(raw: &str) -> bool {
    let (authority, after) = split_authority(raw);
    !authority.contains('@') && after.contains('@')
}

/// Whether an `@` follows the authority of `raw` (in its path, query or
/// fragment), where it may end a password with a `/`, `?` or `#` in it.
pub fn at_after_authority(raw: &str) -> bool {
    split_authority(raw).1.contains('@')
}

/// Whether an `@` follows the authority of `raw` other than in the value of a
/// query key that `value_may_hold_at` accepts (`?client_name=a@b`): in its
/// path, its fragment, a query key, or the value of another key, where it may
/// end a password with a `/`, `?` or `#` in it.
pub fn at_after_authority_outside_query_values(raw: &str, value_may_hold_at: impl Fn(&str) -> bool) -> bool {
    let after = split_authority(raw).1;
    let (before_fragment, fragment) = after.split_once('#').unwrap_or((after, ""));
    let (path, query) = before_fragment.split_once('?').unwrap_or((before_fragment, ""));
    path.contains('@')
        || fragment.contains('@')
        || query.split('&').any(|part| match part.split_once('=') {
            Some((key, value)) => key.contains('@') || (value.contains('@') && !value_may_hold_at(key)),
            None => part.contains('@'),
        })
}

/// The authority of `raw`, and what follows it.
fn split_authority(raw: &str) -> (&str, &str) {
    let rest = &raw[authority_start(raw)..];
    rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()))
}

/// How texts show a URL of a list that may hold part of a password (D-093).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Shown {
    /// Its scheme only (empty when that may be part of a password too): all
    /// that follows it, its host too, may be part of a password.
    Scheme(String),
    /// Without the user info: from its last `@`, or as [`redact_refused_listed_url`] shows it.
    Rest(String),
}

impl Shown {
    /// The text: the scheme then `***`, or the rest.
    pub fn text(&self) -> std::borrow::Cow<'_, str> {
        match self {
            Self::Scheme(scheme) => format!("{scheme}***").into(),
            Self::Rest(rest) => rest.into(),
        }
    }
}

/// The URLs of a comma-separated list whose URLs may use the `schemes`, each
/// with, when it may hold part of a password, how texts show it (D-093). A
/// comma in a password splits it into several URLs: the pieces before the one
/// with its `@` read as hosts or URLs, and that one starts with the rest of the
/// password. So a URL may hold part of a password when its user info may be
/// cut ([`userinfo_may_be_cut`]; shown as [`redact_refused_listed_url`] shows it);
/// when a later URL of the list has an `@` and either this one has none or
/// that one has none of the `schemes` (an `@` in the password too:
/// `redis://u:p@s,s@host`), shown as its scheme only, the first of such URLs
/// in a row (the others may start with part of the password); and when it has
/// an `@` and follows such a URL, shown as what follows its last `@`.
pub fn url_list<'a>(list: &'a str, schemes: &[&str]) -> Vec<(&'a str, Option<Shown>)> {
    let listed: Vec<&str> = list.split(',').collect();
    // Shown without the spaces around them (NATS lists allow them).
    let pieces: Vec<&str> = listed.iter().map(|p| p.trim()).collect();
    let mut out = Vec::with_capacity(pieces.len());
    let mut after_split = false;
    for (i, (&listed, &piece)) in listed.iter().zip(&pieces).enumerate() {
        let has_at = piece.contains('@');
        let split =
            pieces[i + 1..].iter().any(|p| p.contains('@') && (!has_at || listed_scheme_len(p, schemes).is_none()));
        let shown = if split {
            // Another scheme may be part of the password.
            let scheme = match listed_scheme_len(piece, schemes) {
                Some(len) if !after_split => &piece[..len],
                _ => "",
            };
            Some(Shown::Scheme(scheme.to_owned()))
        } else if has_at && after_split {
            piece.rfind('@').map(|at| Shown::Rest(piece[at + 1..].to_owned()))
        } else if userinfo_may_be_cut(piece) {
            Some(Shown::Rest(redact_refused_listed_url(piece, schemes)))
        } else {
            None
        };
        after_split = split;
        out.push((listed, shown));
    }
    out
}

/// [`redact_refused_url`] for a URL whose scheme is one of `schemes`: with an
/// `@`, another scheme may be part of a password (in a URL written without a
/// scheme) and is left out too.
pub fn redact_refused_listed_url(raw: &str, schemes: &[&str]) -> String {
    let redacted = redact_refused_url(raw);
    match scheme_len(raw) {
        Some(len) if raw.contains('@') && listed_scheme_len(raw, schemes).is_none() => redacted[len..].to_owned(),
        _ => redacted,
    }
}

/// The length of the `scheme://` that `raw` starts with, if it is one of `schemes`.
pub fn listed_scheme_len(raw: &str, schemes: &[&str]) -> Option<usize> {
    scheme_len(raw).filter(|len| schemes.iter().any(|s| s.eq_ignore_ascii_case(&raw[..len - 3])))
}

/// Where the authority starts: after `scheme://`, else after any slashes.
fn authority_start(raw: &str) -> usize {
    scheme_len(raw).unwrap_or_else(|| raw.len() - raw.trim_start_matches('/').len())
}

/// The length of the `scheme://` that `raw` starts with, if any.
fn scheme_len(raw: &str) -> Option<usize> {
    let is_scheme = |s: &str| {
        s.starts_with(|c: char| c.is_ascii_alphabetic())
            && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    };
    raw.split_once("://").filter(|(scheme, _)| is_scheme(scheme)).map(|(scheme, _)| scheme.len() + 3)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REDIS: &[&str] = &["redis", "rediss", "valkey", "valkeys", "unix"];
    const NATS: &[&str] = &crate::nats::SERVER_SCHEMES;

    fn scheme(s: &str) -> Option<Shown> {
        Some(Shown::Scheme(s.to_owned()))
    }

    fn rest(s: &str) -> Option<Shown> {
        Some(Shown::Rest(s.to_owned()))
    }

    #[test]
    fn credentials_are_left_out_of_refused_urls() {
        for (raw, want) in [
            ("redis://u:s3cret@host:bad", "redis://host:bad"),
            ("redis://:s3cret/ZQX@host:6379/1", "redis://host:6379/1"),
            ("redis://:s3cret#ZQX@host:6379", "redis://host:6379"),
            ("redis://:s3cret?ZQX@host:6379", "redis://host:6379"),
            ("redis://:s3cret@ZQX@host:6379", "redis://host:6379"),
            ("bogus://u:s3cret@h:4222", "bogus://h:4222"),
            (":s3cret@host", "host"),
            ("u:s3cret://ZQX@host", "host"),
            ("//u:s3cret@host/x", "//host/x"),
            // No `@`: what is not a port may be a password.
            ("redis://:s3cret", "redis://"),
            ("redis://u:s3cret:ZQX", "redis://u"),
            ("redis://u:s3cret/1?x=y", "redis://u"),
            ("redis://[::1]:s3cret", "redis://[::1]"),
            // No credentials.
            ("redis://host:6379/1?db=x", "redis://host:6379/1?db=x"),
            ("redis://[::1]:6379/x", "redis://[::1]:6379/x"),
            ("redis://[::1", "redis://[::1"),
            ("redis://host/a:b", "redis://host/a:b"),
            ("://x", "://x"),
            ("", ""),
        ] {
            assert_eq!(want, redact_refused_url(raw), "{raw}");
        }
    }

    #[test]
    fn deviation_d093_cut_user_info_is_recognized() {
        for (raw, cut) in [
            ("redis://u:4821#s3cret@host", true),
            ("redis://u:4821?s3cret@host", true),
            ("http://u:4821/s3cret@host/rpc", true),
            ("u:4821#s3cret@host", true),
            ("redis://u:s3cret@host/0?client_name=a@b", false),
            ("redis://host:6379", false),
            ("redis://host:6379/0?client_name=a@b", true),
        ] {
            assert_eq!(cut, userinfo_may_be_cut(raw), "{raw}");
        }
    }

    #[test]
    fn deviation_d093_list_pieces_around_a_comma_in_a_password_are_hidden() {
        assert_eq!(
            vec![
                ("redis://u:4821", scheme("redis://")),
                ("s3cret", scheme("")),
                ("ZQX://u@host:1", rest("host:1")),
                ("redis://h2", None),
            ],
            url_list("redis://u:4821,s3cret,ZQX://u@host:1,redis://h2", REDIS)
        );
        assert_eq!(
            vec![("redis://:pw@h1", None), ("redis://:pw@h2", None)],
            url_list("redis://:pw@h1,redis://:pw@h2", REDIS)
        );
        assert_eq!(vec![("h1:26379", None), ("h2:26379", None)], url_list("h1:26379,h2:26379", REDIS));
        assert_eq!(
            vec![("redis://u:4821#s3cret@host", rest("redis://host"))],
            url_list("redis://u:4821#s3cret@host", REDIS)
        );
    }

    /// Pins D-093: an `@` and a comma in a password make a URL with an `@`
    /// before a later one with an `@` and no scheme; all of the first but its
    /// scheme may be part of the password, and so may all of the later one
    /// up to its last `@`.
    #[test]
    fn deviation_d093_a_password_with_an_at_and_a_comma_is_hidden() {
        assert_eq!(
            vec![("redis://u:p@s", scheme("redis://")), ("s@host", rest("host"))],
            url_list("redis://u:p@s,s@host", REDIS)
        );
        assert_eq!(
            vec![
                ("nats://h0:4222", scheme("nats://")),
                ("nats://u:Qx7m@Zp9L", scheme("")),
                (" wK:4j/Rt5v@h1:4222", rest("h1:4222")),
                (" nats://h2:4222", None),
            ],
            url_list("nats://h0:4222,nats://u:Qx7m@Zp9L, wK:4j/Rt5v@h1:4222, nats://h2:4222", NATS)
        );
        // Everything before such a URL may be part of its password.
        assert_eq!(
            vec![("redis://u:a@h1", scheme("redis://")), ("redis://v:b@h2", scheme("")), ("w:c@h3", rest("h3"))],
            url_list("redis://u:a@h1,redis://v:b@h2,w:c@h3", REDIS)
        );
        // Two passwords, each with an `@` and a comma: the first may run up to
        // the second's last `@`.
        assert_eq!(
            vec![
                ("redis://u:Qx@7m", scheme("redis://")),
                ("Zp@h1", scheme("")),
                ("redis://v:Lw@4j", scheme("")),
                ("Rt@h2", rest("h2")),
            ],
            url_list("redis://u:Qx@7m,Zp@h1,redis://v:Lw@4j,Rt@h2", REDIS)
        );
        // A later URL with an `@` and a scheme the list does not use counts as
        // one without a scheme: that scheme may be part of the password.
        assert_eq!(
            vec![("nats://alice:Qx7m@Zp9L", scheme("nats://")), ("ab://wK4j@host:4222", rest("host:4222"))],
            url_list("nats://alice:Qx7m@Zp9L,ab://wK4j@host:4222", NATS)
        );
        // Only the first URL of a run shows its scheme, which a later one may
        // hold part of the password as.
        assert_eq!(
            vec![
                ("nats://alice:", scheme("nats://")),
                ("Qx7m", scheme("")),
                ("Zp9L://wK4j", scheme("")),
                ("@host:4222", rest("host:4222"))
            ],
            url_list("nats://alice:,Qx7m,Zp9L://wK4j,@host:4222", NATS)
        );
        // A URL without a scheme and with an `@` first in the list is as it is.
        assert_eq!(vec![("u:pw@h1", None), ("redis://h2", None)], url_list("u:pw@h1,redis://h2", REDIS));
    }

    /// Pins D-093: an `@` after the authority, other than in a query value,
    /// may end a password; with an `@`, a scheme a URL may not have may be part
    /// of a password and is left out.
    #[test]
    fn deviation_d093_an_at_after_the_authority_or_an_unknown_scheme() {
        let any_value = |_: &str| true;
        let client_name = |key: &str| key == "client_name";
        for (raw, any, named) in [
            ("redis://u:pw@host/0?client_name=a@b", false, false),
            ("redis://u:pw@host/0?db=0&client_name=a@b", false, false),
            ("redis://:Qx7m@Zp9L?a=wK4j@host", false, true),
            ("redis://:Qx7m@Zp9L?wK4j@host", true, true),
            ("redis://:Qx7m@Zp9L?a=1&wK4j@host", true, true),
            ("redis://:Qx7m@Zp9L/wK4j@host", true, true),
            ("redis://:Qx7m@Zp9L#wK4j@host", true, true),
            ("redis://:Qx7m@Zp9L?client_name=a#wK4j@host", true, true),
            ("redis://:pw@host/0", false, false),
        ] {
            assert_eq!(any, at_after_authority_outside_query_values(raw, any_value), "{raw}");
            assert_eq!(named, at_after_authority_outside_query_values(raw, client_name), "{raw}");
        }
        assert_eq!("h1:26379", redact_refused_listed_url("Qx7m://Zp9Lw@h1:26379", REDIS));
        assert_eq!("redis://h1:26379", redact_refused_listed_url("redis://u:pw@h1:26379", REDIS));
        assert_eq!("bogus://h1", redact_refused_listed_url("bogus://h1", REDIS));
    }
}
