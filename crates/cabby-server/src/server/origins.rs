//! The `allowed_origins` setting (and the `cors_hosts` of the API) as a matcher
//! prepared once, when a handler is built: the WebSocket upgrade and the CORS
//! headers of SSE, Durable Streams, the HTTP broadcast endpoint, the API and the
//! Pusher REST API check an `Origin` header against it.
//!
//! An entry is a host pattern, compared with the host (and port) of the origin
//! whatever its scheme, as in AnyCable: `example.com`, `localhost:8000`,
//! `*.example.com`, `*example.com`, `*`. Or it is a full origin (D-128),
//! `scheme://host[:port]` with `http` or `https`, compared with the origin's
//! scheme, host and port; a wildcard in the host follows the host pattern rules.

use std::borrow::Cow;
use std::fmt;

/// The parsed setting. An empty setting allows any origin; otherwise an origin
/// is allowed when one of the entries matches it.
#[derive(Debug, Clone, Default)]
pub struct AllowedOrigins {
    /// `None`: the setting is empty.
    entries: Option<Box<[Entry]>>,
}

/// An entry of the setting that can never match, left out of the matcher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidEntry {
    /// The entry as written, without surrounding whitespace.
    pub entry: String,
    pub problem: EntryProblem,
}

/// Why an entry can never match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryProblem {
    /// Whitespace inside the entry.
    Whitespace,
    /// A scheme other than `http` or `https`.
    Scheme,
    /// A path, query or fragment beyond a lone trailing slash.
    Path,
    /// Nothing between the scheme and the port.
    EmptyHost,
    /// A host or port no origin can have.
    InvalidHost,
}

impl fmt::Display for EntryProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Whitespace => "it contains whitespace",
            Self::Scheme => "its scheme is not http or https",
            Self::Path => "it has a path, query or fragment",
            Self::EmptyHost => "its host is empty",
            Self::InvalidHost => "its host or port is not valid",
        })
    }
}

impl AllowedOrigins {
    /// Parses a comma-separated setting, leaving out the entries that can never
    /// match.
    pub fn new(setting: &str) -> Self {
        Self::parse(setting).0
    }

    /// [`AllowedOrigins::new`], plus the entries left out, in order. Empty
    /// entries are left out without being reported.
    pub fn parse(setting: &str) -> (Self, Vec<InvalidEntry>) {
        if setting.is_empty() {
            return (Self { entries: None }, Vec::new());
        }
        let mut entries = Vec::new();
        let mut invalid = Vec::new();
        for entry in setting.split(',').map(str::trim) {
            match Entry::parse(entry) {
                Ok(Some(parsed)) => entries.push(parsed),
                Ok(None) => {}
                Err(problem) => invalid.push(InvalidEntry { entry: entry.to_owned(), problem }),
            }
        }
        (Self { entries: Some(entries.into()) }, invalid)
    }

    /// Whether the setting was empty: every origin, and no origin, is allowed.
    pub fn allows_any(&self) -> bool {
        self.entries.is_none()
    }

    /// Whether pages on every site are allowed: the setting is empty, or an
    /// entry's host is `*` (`*`, `https://*`).
    pub fn allows_every_site(&self) -> bool {
        self.entries.as_ref().is_none_or(|entries| entries.iter().any(Entry::every_site))
    }

    /// Whether an `Origin` header value (empty when absent) is allowed.
    pub fn allows(&self, origin: &str) -> bool {
        self.allowed(origin) != OriginMatch::Denied
    }

    /// Whether SSE and Durable Streams refuse a request with these `Origin`
    /// and `Sec-Fetch-Site` header values (empty when absent) (D-207): one a
    /// page sends from an origin the setting does not allow, or, when the
    /// setting is not empty, one without `Origin` that a browser marks
    /// `cross-site` (a request in `no-cors` mode, such as an image's). Other
    /// requests without `Origin` are not refused (clients other than browsers
    /// send neither header).
    pub fn refuses(&self, origin: &str, sec_fetch_site: &str) -> bool {
        if origin.is_empty() {
            !self.allows_any() && sec_fetch_site.eq_ignore_ascii_case("cross-site")
        } else {
            !self.allows(origin)
        }
    }

    /// How an `Origin` header value (empty when absent) is allowed: an entry
    /// that names it wins over one whose host is `*`.
    pub(crate) fn allowed(&self, origin: &str) -> OriginMatch {
        let Some(entries) = &self.entries else {
            return OriginMatch::EverySite;
        };
        if entries.is_empty() {
            return OriginMatch::Denied;
        }
        let origin = lowercase(origin);
        let Some(origin) = OriginParts::parse(&origin) else {
            return OriginMatch::Denied;
        };
        let mut allowed = OriginMatch::Denied;
        for entry in entries.iter().filter(|entry| entry.matches(&origin)) {
            if !entry.every_site() {
                return OriginMatch::Listed;
            }
            allowed = OriginMatch::EverySite;
        }
        allowed
    }
}

/// How [`AllowedOrigins::allowed`] allows an origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OriginMatch {
    /// No entry matches.
    Denied,
    /// The setting is empty, or only entries whose host is `*` match.
    EverySite,
    /// An entry that names the origin's host or domain matches.
    Listed,
}

/// Lower-cases as the entries are (`str::to_lowercase`), without copying a
/// value that is ASCII without upper-case letters.
fn lowercase(s: &str) -> Cow<'_, str> {
    if s.bytes().any(|b| b.is_ascii_uppercase() || !b.is_ascii()) {
        Cow::Owned(s.to_lowercase())
    } else {
        Cow::Borrowed(s)
    }
}

/// One entry of the setting, lower-cased.
#[derive(Debug, Clone)]
enum Entry {
    /// Compared with the origin's host and port as written, whatever the
    /// scheme (AnyCable's `server.OriginAllowed`).
    Host(HostPattern),
    /// Compared with the origin's scheme, host name and port, the scheme's
    /// default port when the origin writes none (D-128).
    Origin { scheme: Scheme, name: HostPattern, port: u16 },
}

impl Entry {
    /// `None` for an empty entry; an error for one that can never match.
    fn parse(entry: &str) -> Result<Option<Self>, EntryProblem> {
        if entry.is_empty() {
            return Ok(None);
        }
        // The whitespace Go's `strings.TrimSpace` removes; a URL host has none.
        if entry.bytes().any(|b| b.is_ascii_whitespace() || b == 0x0b) {
            return Err(EntryProblem::Whitespace);
        }
        let entry = entry.to_lowercase();
        let Some((scheme, rest)) = entry.split_once("://") else {
            // A host never contains these, so such a pattern never matched.
            if entry.contains(['/', '?', '#']) {
                return Err(EntryProblem::Path);
            }
            return Ok(Some(Self::Host(HostPattern::new(&entry))));
        };
        let scheme = Scheme::parse(scheme).ok_or(EntryProblem::Scheme)?;
        let host = rest.strip_suffix('/').unwrap_or(rest);
        if host.contains(['/', '?', '#']) {
            return Err(EntryProblem::Path);
        }
        let (name, port) = split_host(host).ok_or(EntryProblem::InvalidHost)?;
        if name.is_empty() {
            return Err(EntryProblem::EmptyHost);
        }
        if !valid_name(name) {
            return Err(EntryProblem::InvalidHost);
        }
        let port = match port {
            None => scheme.default_port(),
            Some(port) => port.parse().map_err(|_| EntryProblem::InvalidHost)?,
        };
        Ok(Some(Self::Origin { scheme, name: HostPattern::new(name), port }))
    }

    fn host(&self) -> &HostPattern {
        match self {
            Self::Host(host) | Self::Origin { name: host, .. } => host,
        }
    }

    /// Whether the entry's host is `*`: it names no site.
    fn every_site(&self) -> bool {
        matches!(self.host().wildcard, Wildcard::Any)
    }

    fn matches(&self, origin: &OriginParts<'_>) -> bool {
        match self {
            Self::Host(pattern) => pattern.matches(origin.host),
            Self::Origin { scheme, name, port } => {
                origin.scheme == scheme.as_str() && origin.port == Some(*port) && name.matches(origin.name)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scheme {
    Http,
    Https,
}

impl Scheme {
    fn parse(scheme: &str) -> Option<Self> {
        match scheme {
            "http" => Some(Self::Http),
            "https" => Some(Self::Https),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    fn default_port(self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }
}

/// A lower-cased host pattern: the host itself, `*` for any host, or a
/// wildcard. Both `*.example.com` and `*example.com` match subdomains (the
/// latter also matches the apex), but never a different domain sharing the
/// suffix.
#[derive(Debug, Clone)]
struct HostPattern {
    exact: Box<str>,
    wildcard: Wildcard,
}

#[derive(Debug, Clone)]
enum Wildcard {
    None,
    /// `*`.
    Any,
    /// `*.example.com`: hosts ending in `.example.com`.
    Suffix(Box<str>),
    /// `*example.com`: `example.com` and hosts ending in `.example.com`.
    Domain {
        apex: Box<str>,
        dotted: Box<str>,
    },
}

impl HostPattern {
    fn new(pattern: &str) -> Self {
        let wildcard = match pattern.strip_prefix('*') {
            None => Wildcard::None,
            Some("") => Wildcard::Any,
            Some(suffix) if suffix.starts_with('.') => Wildcard::Suffix(suffix.into()),
            Some(apex) => Wildcard::Domain { apex: apex.into(), dotted: format!(".{apex}").into() },
        };
        Self { exact: pattern.into(), wildcard }
    }

    fn matches(&self, host: &str) -> bool {
        host == &*self.exact
            || match &self.wildcard {
                Wildcard::None => false,
                Wildcard::Any => true,
                Wildcard::Suffix(suffix) => host.ends_with(&**suffix),
                Wildcard::Domain { apex, dotted } => host == &**apex || host.ends_with(&**dotted),
            }
    }
}

/// The parts of a lower-cased `Origin` value.
struct OriginParts<'a> {
    scheme: &'a str,
    /// The host with its port as written (Go's `url.URL.Host`).
    host: &'a str,
    /// The host without its port.
    name: &'a str,
    /// The port, or the scheme's default when none is written; `None` for
    /// another scheme without a port, or a port above 65535.
    port: Option<u16>,
}

impl<'a> OriginParts<'a> {
    /// `None` where Go's `url.Parse` fails or yields no host.
    fn parse(raw: &'a str) -> Option<Self> {
        let raw = raw.split('#').next().unwrap_or_default();
        // Go refuses a control character before the fragment.
        if raw.bytes().any(|b| b < b' ' || b == 0x7f) {
            return None;
        }
        // Scheme: a letter, then letters, digits, `+`, `-` or `.`, then `:`.
        let colon = raw.find(':')?;
        let scheme = &raw[..colon];
        let mut chars = scheme.chars();
        if !chars.next().is_some_and(|c| c.is_ascii_alphabetic())
            || !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        {
            return None;
        }
        let rest = raw[colon + 1..].split('?').next().unwrap_or_default();
        let authority = rest.strip_prefix("//")?.split('/').next().unwrap_or_default();
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        if host.is_empty() {
            return None;
        }
        let (name, port) = split_host(host)?;
        if !valid_name(name) {
            return None;
        }
        let port = match port {
            None => Scheme::parse(scheme).map(Scheme::default_port),
            Some(port) => port.parse().ok(),
        };
        Some(Self { scheme, host, name, port })
    }
}

/// Splits a host into its name and its port (Go `parseHost`): `None` when the
/// port is not numeric or a `[` is not closed. An empty port is no port.
fn split_host(host: &str) -> Option<(&str, Option<&str>)> {
    let (name, port) = if host.starts_with('[') {
        host.split_at(host.find(']')? + 1)
    } else {
        host.rfind(':').map_or((host, ""), |i| host.split_at(i))
    };
    if port.is_empty() {
        return Some((name, None));
    }
    let port = port.strip_prefix(':')?;
    port.bytes().all(|b| b.is_ascii_digit()).then_some((name, (!port.is_empty()).then_some(port)))
}

/// Only characters a URL host may carry unescaped (Go's host-mode unescaping).
fn valid_name(name: &str) -> bool {
    name.bytes().all(|b| b >= 0x80 || b.is_ascii_alphanumeric() || b"-_.~!$&'()*+,;=:[]<>\"".contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allows(setting: &str, origin: &str) -> bool {
        AllowedOrigins::new(setting).allows(origin)
    }

    /// Every site is allowed when the setting is empty or an entry's host is
    /// `*`; not when every entry names hosts, or none can match.
    #[test]
    fn allows_every_site_when_empty_or_a_host_is_any() {
        for every in ["", "*", "example.com, *", "https://*", "http://*:8080"] {
            assert!(AllowedOrigins::new(every).allows_every_site(), "{every:?}");
        }
        for limited in ["example.com", "*.example.com", "*example.com", "https://app.example.com", "ftp://x", ","] {
            assert!(!AllowedOrigins::new(limited).allows_every_site(), "{limited:?}");
        }
    }

    /// Pins D-186: an origin an entry names (a host, a domain pattern, a full
    /// origin) is listed; one only an entry whose host is `*` matches is
    /// allowed as every site is, as is any origin by an empty setting.
    #[test]
    fn deviation_d186_tells_listed_origins_from_every_site() {
        use OriginMatch::*;
        for (setting, origin, want) in [
            ("", "https://app.example.com", EverySite),
            ("*", "https://app.example.com", EverySite),
            ("https://*", "https://app.example.com", EverySite),
            ("http://*:8080", "http://app.example.com:8080", EverySite),
            ("https://*", "http://app.example.com", Denied),
            ("app.example.com", "https://app.example.com", Listed),
            ("*.example.com", "https://app.example.com", Listed),
            ("*example.com", "https://example.com", Listed),
            ("https://app.example.com", "https://app.example.com", Listed),
            ("https://app.example.com", "https://other.example.net", Denied),
            ("*, https://app.example.com", "https://app.example.com", Listed),
            ("https://app.example.com, *", "https://app.example.com", Listed),
            ("https://app.example.com, *", "https://other.example.net", EverySite),
            ("*", "null", Denied),
            (",", "https://app.example.com", Denied),
        ] {
            let matcher = AllowedOrigins::new(setting);
            assert_eq!(want, matcher.allowed(origin), "{setting:?} {origin:?}");
            assert_eq!(want != Denied, matcher.allows(origin), "{setting:?} {origin:?}");
        }
    }

    fn invalid(setting: &str) -> Vec<(String, EntryProblem)> {
        AllowedOrigins::parse(setting).1.into_iter().map(|e| (e.entry, e.problem)).collect()
    }

    /// The matcher before D-128 (as AnyCable's `server.OriginAllowed`), kept
    /// as the reference for host patterns.
    fn previous_origin_allowed(origin: &str, hosts: &[&str]) -> bool {
        let origin = origin.to_lowercase();
        let Some(host) = previous_url_host(&origin) else {
            return false;
        };
        for pattern in hosts {
            let pattern = pattern.trim().to_lowercase();
            if pattern.is_empty() {
                continue;
            }
            if host == pattern {
                return true;
            }
            let Some(suffix) = pattern.strip_prefix('*') else {
                continue;
            };
            if suffix.is_empty() {
                return true;
            }
            if suffix.starts_with('.') {
                if host.ends_with(suffix) {
                    return true;
                }
            } else if host == suffix || host.ends_with(&format!(".{suffix}")) {
                return true;
            }
        }
        false
    }

    fn previous_url_host(raw: &str) -> Option<&str> {
        let raw = raw.split('#').next().unwrap_or_default();
        let colon = raw.find(':')?;
        let mut scheme = raw[..colon].chars();
        if !scheme.next().is_some_and(|c| c.is_ascii_alphabetic())
            || !scheme.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        {
            return None;
        }
        let rest = raw[colon + 1..].split('?').next().unwrap_or_default();
        let authority = rest.strip_prefix("//")?.split('/').next().unwrap_or_default();
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        (!host.is_empty() && previous_valid_host(host)).then_some(host)
    }

    fn previous_valid_host(host: &str) -> bool {
        let (name, port) = if host.starts_with('[') {
            match host.find(']') {
                Some(end) => host.split_at(end + 1),
                None => return false,
            }
        } else {
            match host.rfind(':') {
                Some(i) => host.split_at(i),
                None => (host, ""),
            }
        };
        let port_ok = port.is_empty() || port.strip_prefix(':').is_some_and(|p| p.bytes().all(|b| b.is_ascii_digit()));
        port_ok
            && name.bytes().all(|b| b >= 0x80 || b.is_ascii_alphanumeric() || b"-_.~!$&'()*+,;=:[]<>\"".contains(&b))
    }

    /// Host patterns, alone and in pairs, give the answers of the matcher
    /// before D-128 for every origin.
    #[test]
    fn host_patterns_give_the_answers_of_the_previous_matcher() {
        const ENTRIES: &[&str] = &[
            "",
            " ",
            "example.com",
            "EXAMPLE.com",
            " example.com ",
            "localhost:8000",
            "my.localhost:8080",
            "MY.localhost:8080",
            "*.localhost:8080",
            "*.example.com",
            "*example.com",
            "*",
            "**",
            "*.",
            "*:8080",
            "secure.origin",
            "[::1]:3000",
            "example.com:443",
            "example.com:",
            "Bücher.example",
            "user@example.com",
            "http:example.com",
            "example.com/",
            "exa mple.com",
        ];
        const ORIGINS: &[&str] = &[
            "",
            "null",
            "example.com",
            "http://example.com",
            "https://EXAMPLE.com",
            "https://example.com:443",
            "http://example.com:",
            "http://localhost:8000",
            "http://my.localhost:8080",
            "http://MY.localhost:8080",
            "http://localhost:8080",
            "https://app.example.com",
            "https://a.b.example.com",
            "https://otherexample.com",
            "http://secure.origin",
            "http://[::1]:3000",
            "file://",
            "chrome-extension://example.com",
            "http://user@example.com",
            "http://example.com/path?q=1#f",
            "http://example.com:abc",
            "https://BÜCHER.example",
            "http://*.example.com",
            "http://*example.com",
            "1http://example.com",
            "//example.com",
        ];
        let mut settings: Vec<String> = ENTRIES.iter().map(|e| (*e).to_owned()).collect();
        for a in ENTRIES {
            for b in ENTRIES {
                settings.push(format!("{a},{b}"));
            }
        }
        for setting in &settings {
            let matcher = AllowedOrigins::new(setting);
            let hosts: Vec<&str> = setting.split(',').collect();
            for origin in ORIGINS {
                let previous = setting.is_empty() || previous_origin_allowed(origin, &hosts);
                assert_eq!(previous, matcher.allows(origin), "setting {setting:?}, origin {origin:?}");
            }
        }
    }

    /// An empty setting allows any origin, and an absent one; a setting whose
    /// entries are all empty or never match allows none (as AnyCable's split
    /// list of empty entries).
    #[test]
    fn an_empty_setting_allows_any_origin() {
        let any = AllowedOrigins::new("");
        assert!(any.allows_any());
        for origin in ["", "null", "https://app.example.com", "ftp://files.example.com"] {
            assert!(any.allows(origin), "{origin:?}");
        }
        for setting in [",", " ", " , ", "ftp://files.example.com", "https://app.example.com/path"] {
            let none = AllowedOrigins::new(setting);
            assert!(!none.allows_any(), "{setting:?}");
            for origin in ["", "https://app.example.com", "ftp://files.example.com"] {
                assert!(!none.allows(origin), "{setting:?} {origin:?}");
            }
        }
    }

    /// Go's `url.Parse` refuses a control character (tab, CR and LF among
    /// them) before the fragment, so such an `Origin` matches no entry, as in
    /// Go. Before, one after the host (in the path, the query or the
    /// userinfo) matched the host's entry.
    #[test]
    fn origins_with_control_characters_match_no_entry() {
        let matcher = AllowedOrigins::new("example.com,https://app.example.com");
        for origin in [
            "http://example.com/\r\n",
            "http://example.com/\t",
            "https://app.example.com?\n",
            "http://example.com/\x7f",
            "http://u\r@example.com",
            "http://example.com\x00",
        ] {
            assert!(!matcher.allows(origin), "{origin:?}");
            assert!(!AllowedOrigins::new("*").allows(origin), "{origin:?}");
        }
        // Go does not check the fragment for them.
        assert!(matcher.allows("http://example.com#\t"));
    }

    /// Pins D-207: SSE and Durable Streams refuse an `Origin` the setting does
    /// not allow (an opaque `null` origin too, also with `*`), and a request
    /// without one only when a browser marks it `cross-site` and the setting
    /// is not empty.
    #[test]
    fn deviation_d207_refuses_only_origins_not_allowed() {
        let listed = AllowedOrigins::new("https://a.example");
        for (origin, site) in [("", ""), ("", "same-origin"), ("", "none"), ("https://a.example", "cross-site")] {
            assert!(!listed.refuses(origin, site), "{origin:?} {site:?}");
        }
        for origin in ["https://other.example", "http://a.example", "null"] {
            assert!(listed.refuses(origin, ""), "{origin:?}");
        }
        assert!(listed.refuses("", "cross-site"));
        assert!(listed.refuses("", "Cross-Site"));
        let every_site = AllowedOrigins::new("*");
        assert!(every_site.refuses("null", "") && every_site.refuses("", "cross-site"));
        assert!(!every_site.refuses("https://other.example", "cross-site"));
        let empty = AllowedOrigins::new("");
        assert!(!empty.refuses("https://other.example", "") && !empty.refuses("", "cross-site"));
    }

    /// Pins D-128: an entry with a scheme is a full origin, compared with the
    /// origin's scheme and host.
    #[test]
    fn deviation_d128_full_origins_match_their_scheme_and_host() {
        assert!(allows("http://localhost:8000", "http://localhost:8000"));
        assert!(allows("https://app.example.com", "https://app.example.com"));
        assert!(!allows("https://app.example.com", "https://other.example.com"));
        assert!(!allows("https://app.example.com", "https://example.com"));
        assert!(!allows("https://example.com", "https://app.example.com"));
        assert!(!allows("https://app.example.com", "https://app.example.com.other.net"));
    }

    #[test]
    fn a_full_origin_needs_the_same_scheme() {
        assert!(!allows("https://app.example.com", "http://app.example.com"));
        assert!(!allows("http://localhost:8000", "https://localhost:8000"));
        assert!(!allows("https://app.example.com", "wss://app.example.com"));
        // A host pattern matches any scheme, as before.
        for origin in ["http://app.example.com", "https://app.example.com", "chrome-extension://app.example.com"] {
            assert!(allows("app.example.com", origin), "{origin}");
        }
    }

    /// An origin with another scheme (the web view of a mobile or desktop app)
    /// is allowed by a host pattern, which matches any scheme. A full origin is
    /// `http` or `https`, so an entry with another scheme is reported and left
    /// out.
    #[test]
    fn an_origin_with_another_scheme_is_allowed_by_a_host_pattern() {
        assert!(allows("localhost", "capacitor://localhost"));
        assert!(allows("https://app.example.com,localhost", "capacitor://localhost"));
        assert!(!allows("https://localhost", "capacitor://localhost"));
        assert!(!allows("capacitor://localhost", "capacitor://localhost"));
        assert_eq!(invalid("capacitor://localhost"), vec![("capacitor://localhost".to_owned(), EntryProblem::Scheme)]);
    }

    /// An entry without a port matches the scheme's default port, given or
    /// omitted in the origin.
    #[test]
    fn a_full_origin_without_a_port_matches_the_default_port() {
        for origin in ["https://app.example.com", "https://app.example.com:443"] {
            assert!(allows("https://app.example.com", origin), "{origin}");
        }
        for origin in ["http://app.example.com", "http://app.example.com:80"] {
            assert!(allows("http://app.example.com", origin), "{origin}");
        }
        for origin in ["https://app.example.com:80", "https://app.example.com:8443"] {
            assert!(!allows("https://app.example.com", origin), "{origin}");
        }
        for origin in ["http://app.example.com:443", "http://app.example.com:8080"] {
            assert!(!allows("http://app.example.com", origin), "{origin}");
        }
        // A host pattern still compares the port as written, as before.
        assert!(!allows("app.example.com", "https://app.example.com:443"));
    }

    /// An entry with a port matches that port only; the default port written
    /// out is the default port.
    #[test]
    fn a_full_origin_with_a_port_matches_that_port_only() {
        assert!(allows("http://localhost:8000", "http://localhost:8000"));
        for origin in ["http://localhost", "http://localhost:80", "http://localhost:8001", "http://localhost:800"] {
            assert!(!allows("http://localhost:8000", origin), "{origin}");
        }
        for origin in ["https://app.example.com", "https://app.example.com:443"] {
            assert!(allows("https://app.example.com:443", origin), "{origin}");
        }
        assert!(allows("http://app.example.com:80", "http://app.example.com"));
        assert!(!allows("https://app.example.com:443", "https://app.example.com:8443"));
        assert!(!allows("https://app.example.com:8443", "https://app.example.com"));
    }

    /// A wildcard in the host of a full origin follows the host pattern rules;
    /// the scheme and port still apply.
    #[test]
    fn a_full_origin_may_have_a_wildcard_host() {
        let subdomains = "https://*.example.com";
        for origin in ["https://app.example.com", "https://a.b.example.com", "https://app.example.com:443"] {
            assert!(allows(subdomains, origin), "{origin}");
        }
        for origin in [
            "https://example.com",
            "https://otherexample.com",
            "http://app.example.com",
            "https://app.example.com:8443",
        ] {
            assert!(!allows(subdomains, origin), "{origin}");
        }

        let with_apex = "https://*example.com";
        for origin in ["https://example.com", "https://app.example.com"] {
            assert!(allows(with_apex, origin), "{origin}");
        }
        assert!(!allows(with_apex, "https://otherexample.com"));

        let with_port = "http://*.localhost:3000";
        assert!(allows(with_port, "http://app.localhost:3000"));
        assert!(!allows(with_port, "http://app.localhost"));

        let any_host = "https://*";
        assert!(allows(any_host, "https://anything.example.net"));
        assert!(!allows(any_host, "http://anything.example.net"));
        assert!(!allows(any_host, "https://anything.example.net:8443"));
    }

    #[test]
    fn full_origins_ignore_case() {
        assert!(allows("HTTPS://App.Example.COM", "https://app.example.com"));
        assert!(allows("https://app.example.com", "HTTPS://APP.EXAMPLE.COM"));
        assert!(allows("https://*.Example.com", "https://APP.example.COM:443"));
        assert!(allows("Https://Bücher.example", "https://BÜCHER.example"));
    }

    #[test]
    fn a_single_trailing_slash_is_ignored() {
        assert!(allows("https://app.example.com/", "https://app.example.com"));
        assert!(allows("http://localhost:8000/", "http://localhost:8000"));
        assert_eq!(
            invalid("https://app.example.com//"),
            vec![("https://app.example.com//".into(), EntryProblem::Path)]
        );
    }

    #[test]
    fn lists_mix_both_forms() {
        let setting = "secure.origin, https://app.example.com ,*.localhost:8080,http://localhost:3000,";
        for origin in [
            "https://secure.origin",
            "http://secure.origin",
            "https://app.example.com",
            "http://my.localhost:8080",
            "http://localhost:3000",
        ] {
            assert!(allows(setting, origin), "{origin}");
        }
        for origin in [
            "http://app.example.com",
            "http://localhost:3001",
            "https://localhost:3000",
            "http://localhost:8080",
            "https://other.example.net",
        ] {
            assert!(!allows(setting, origin), "{origin}");
        }
    }

    /// An `Origin` that is `null`, empty or not a URL with a host matches no
    /// entry, as before.
    #[test]
    fn origins_that_are_not_urls_never_match() {
        for setting in ["https://app.example.com", "app.example.com", "*", "https://*", "http://*"] {
            for origin in ["", "null", "app.example.com", "https://", "http://", "not a url", "//app.example.com"] {
                assert!(!allows(setting, origin), "{setting:?} {origin:?}");
            }
        }
    }

    #[test]
    fn full_origins_with_ipv6_hosts() {
        assert!(allows("http://[::1]:3000", "http://[::1]:3000"));
        for origin in ["http://[::1]:3001", "http://[::1]", "https://[::1]:3000", "http://[::2]:3000"] {
            assert!(!allows("http://[::1]:3000", origin), "{origin}");
        }
        for origin in ["http://[::1]", "http://[::1]:80"] {
            assert!(allows("http://[::1]", origin), "{origin}");
        }
        assert!(allows("http://[2001:DB8::1]:3000", "http://[2001:db8::1]:3000"));
        // A host pattern, as before.
        assert!(allows("[::1]:3000", "http://[::1]:3000"));
    }

    /// Pins D-128: each entry that can never match is reported once, in order,
    /// as written, and left out of the matcher.
    #[test]
    fn deviation_d128_entries_that_never_match_are_reported() {
        use EntryProblem::*;
        let setting = "https://app.example.com/path, https://app.example.com?x=1,https://app.example.com#top,\
example.com/,localhost:8000/app,FTP://files.example.com,ws://app.example.com,https://,https://:443,\
http://exa mple.com,exa\tmple.com,https://user@app.example.com,https://app.example.com:http,\
https://app.example.com:70000,http://[::1,good.example.com, ,https://good.example.com,ftp://files.example.com";
        let (matcher, reported) = AllowedOrigins::parse(setting);
        let reported: Vec<(&str, EntryProblem)> = reported.iter().map(|e| (e.entry.as_str(), e.problem)).collect();
        assert_eq!(
            reported,
            vec![
                ("https://app.example.com/path", Path),
                ("https://app.example.com?x=1", Path),
                ("https://app.example.com#top", Path),
                ("example.com/", Path),
                ("localhost:8000/app", Path),
                ("FTP://files.example.com", Scheme),
                ("ws://app.example.com", Scheme),
                ("https://", EmptyHost),
                ("https://:443", EmptyHost),
                ("http://exa mple.com", Whitespace),
                ("exa\tmple.com", Whitespace),
                ("https://user@app.example.com", InvalidHost),
                ("https://app.example.com:http", InvalidHost),
                ("https://app.example.com:70000", InvalidHost),
                ("http://[::1", InvalidHost),
                ("ftp://files.example.com", Scheme),
            ]
        );
        assert!(!matcher.allows_any());
        assert!(matcher.allows("https://good.example.com"));
        assert!(matcher.allows("http://good.example.com"));
        assert!(!matcher.allows("https://app.example.com"));
        assert!(!matcher.allows("ftp://files.example.com"));
    }

    #[test]
    fn entries_that_can_match_are_not_reported() {
        for setting in [
            "",
            ",,",
            "example.com, ,",
            "example.com",
            "*.example.com",
            "*example.com",
            "*",
            "localhost:8000",
            "[::1]:3000",
            "http://localhost:8000",
            "https://app.example.com",
            "https://app.example.com/",
            "HTTPS://APP.EXAMPLE.COM",
            " https://app.example.com ",
            "https://*.example.com",
            "https://*",
            "http://[::1]:3000",
            "https://app.example.com:",
        ] {
            assert_eq!(invalid(setting), vec![], "{setting:?}");
        }
    }

    #[test]
    fn problems_are_described() {
        let described: Vec<String> = [
            EntryProblem::Whitespace,
            EntryProblem::Scheme,
            EntryProblem::Path,
            EntryProblem::EmptyHost,
            EntryProblem::InvalidHost,
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        assert_eq!(
            described,
            [
                "it contains whitespace",
                "its scheme is not http or https",
                "it has a path, query or fragment",
                "its host is empty",
                "its host or port is not valid",
            ]
        );
    }
}
