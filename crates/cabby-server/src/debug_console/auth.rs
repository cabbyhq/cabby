//! Who may use the console: which `Host` and `Origin` a request may name, the
//! sign-in secret, the session cookie and the limit on failed sign-ins.

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cabby_core::utils::{constant_time_eq, hex};
use hmac::{Hmac, KeyInit, Mac};
use http::HeaderMap;
use http::header::{AUTHORIZATION, COOKIE, HOST, ORIGIN};

const COOKIE_NAME: &str = "cabby_debug_session";
/// How long a sign-in lasts.
pub(super) const SESSION_TTL: Duration = Duration::from_secs(12 * 60 * 60);

/// Failed sign-ins allowed per client address within [`FAILURE_WINDOW`].
pub(super) const MAX_FAILURES: u32 = 10;
pub(super) const FAILURE_WINDOW: Duration = Duration::from_secs(60);
/// Client addresses counted on their own; further ones share a count.
const MAX_TRACKED: usize = 1024;
/// Signed-out sessions remembered until they expire.
const MAX_SIGNED_OUT: usize = 1024;

// --- Host and Origin ---------------------------------------------------------

/// Whether `host`, as a listener's setting writes it, is the loopback interface.
pub(super) fn is_loopback(host: &str) -> bool {
    crate::enats::is_loopback_host(host.trim_matches(['[', ']']))
}

/// A `Host` value: a lowercase name or a normalized address, and the port if given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HostPort {
    host: String,
    port: Option<u16>,
}

impl HostPort {
    fn parse(value: &str) -> Option<Self> {
        let (host, port) = match value.strip_prefix('[') {
            Some(rest) => {
                let (ip, port) = rest.split_once(']')?;
                (ip.parse::<Ipv6Addr>().ok()?.to_string(), port)
            }
            None => {
                let (name, port) = value.split_at(value.find(':').unwrap_or(value.len()));
                let valid = !name.is_empty()
                    && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'));
                (valid.then(|| name.to_ascii_lowercase())?, port)
            }
        };
        let port = match port.strip_prefix(':') {
            None if port.is_empty() => None,
            Some(digits) if digits.bytes().all(|b| b.is_ascii_digit()) => Some(digits.parse().ok()?),
            _ => return None,
        };
        Some(Self { host, port })
    }

    /// The session cookie's name for a console opened under this host. A
    /// browser sends a cookie to every port of its host, so the port is in the
    /// name: consoles on two ports of `localhost` keep their sessions apart.
    pub(super) fn cookie_name(&self) -> String {
        self.port.map_or_else(|| COOKIE_NAME.to_owned(), |port| format!("{COOKIE_NAME}_{port}"))
    }

    fn is_ip(&self) -> bool {
        self.host.parse::<IpAddr>().is_ok()
    }
}

/// The entries of `--debug_console_allowed_hosts`.
pub(super) fn parse_hosts(setting: &str) -> Result<Vec<HostPort>, String> {
    if setting.trim().is_empty() {
        return Ok(Vec::new());
    }
    setting
        .split(',')
        .map(str::trim)
        .map(|entry| {
            // An IPv6 address may come without brackets, having no port then.
            let address = entry.parse::<Ipv6Addr>().ok().map(|ip| HostPort { host: ip.to_string(), port: None });
            address.or_else(|| HostPort::parse(entry)).ok_or_else(|| {
                format!("--debug_console_allowed_hosts contains {entry:?}: each entry must be a host or host:port")
            })
        })
        .collect()
}

/// Which `Host` values reach the console. A page on another site whose name
/// resolves to this server sends its own name, which is not among them.
pub(super) enum HostRule {
    /// The configured list: a host with any port, or with that port.
    Listed(Vec<HostPort>),
    /// A loopback listener: its local names, with its port if they have one.
    Loopback { port: u16 },
    /// Any other listener: an address, or a name of the server itself.
    Addresses { host: String },
}

impl HostRule {
    pub(super) fn new(allowed: Vec<HostPort>, listen_host: &str, port: u16) -> Self {
        if !allowed.is_empty() {
            Self::Listed(allowed)
        } else if is_loopback(listen_host) {
            Self::Loopback { port }
        } else {
            Self::Addresses { host: listen_host.to_ascii_lowercase() }
        }
    }

    /// The `Host` of a request, when it has exactly one and the rule takes it.
    pub(super) fn check(&self, headers: &HeaderMap) -> Option<HostPort> {
        let host = HostPort::parse(single(headers, HOST)?.ok()?)?;
        let allowed = match self {
            Self::Listed(list) => {
                list.iter().any(|entry| entry.host == host.host && (entry.port.is_none() || entry.port == host.port))
            }
            Self::Loopback { port } => {
                matches!(host.host.as_str(), "localhost" | "127.0.0.1" | "::1") && host.port.is_none_or(|p| p == *port)
            }
            Self::Addresses { host: own } => host.is_ip() || host.host == "localhost" || host.host == *own,
        };
        allowed.then_some(host)
    }
}

/// The only value of a header: `None` without one, `Some(Err)` for several or
/// one that is not text.
fn single(headers: &HeaderMap, name: http::HeaderName) -> Option<Result<&str, ()>> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    Some(if values.next().is_some() { Err(()) } else { value.to_str().map_err(drop) })
}

/// Whether a request that acts, or opens the live feed, comes from the
/// console's own page or from a client that is not a page: its `Origin`, if
/// any, names `host`, and its `Sec-Fetch-Site`, if any, is `same-origin` or `none`.
pub(super) fn same_site(headers: &HeaderMap, host: &HostPort) -> bool {
    let origin = match single(headers, ORIGIN) {
        None => true,
        Some(Err(())) => false,
        Some(Ok(origin)) => origin_matches(origin, host),
    };
    let fetch_site = match single(headers, http::HeaderName::from_static("sec-fetch-site")) {
        None => true,
        Some(site) => matches!(site, Ok("same-origin" | "none")),
    };
    origin && fetch_site
}

fn origin_matches(origin: &str, host: &HostPort) -> bool {
    let Some((scheme, authority)) = origin.split_once("://") else { return false };
    let default = match scheme {
        "http" => 80,
        "https" => 443,
        _ => return false,
    };
    HostPort::parse(authority)
        .is_some_and(|o| o.host == host.host && o.port.unwrap_or(default) == host.port.unwrap_or(default))
}

// --- Secret and session cookie -----------------------------------------------

/// A sign-in by cookie.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Session {
    /// Increases with every sign-in.
    id: u64,
    /// When it ends (Unix seconds).
    pub expires: u64,
}

/// How a request is signed in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SignedIn {
    Bearer,
    Cookie(Session),
}

/// The sessions that signed out before they expired. When there are too many
/// to remember, the oldest is forgotten and every session up to it has ended.
#[derive(Default)]
struct SignedOut {
    /// Expiry by session ID.
    sessions: BTreeMap<u64, u64>,
    /// Sessions with a lower ID have ended.
    first: u64,
}

impl SignedOut {
    fn insert(&mut self, session: Session, now: u64) {
        self.sessions.retain(|_, expires| *expires > now);
        if session.id < self.first || session.expires <= now {
            return;
        }
        self.sessions.insert(session.id, session.expires);
        if self.sessions.len() > MAX_SIGNED_OUT
            && let Some((id, _)) = self.sessions.pop_first()
        {
            self.first = self.first.max(id.saturating_add(1));
        }
    }

    fn contains(&self, session: Session) -> bool {
        session.id < self.first || self.sessions.contains_key(&session.id)
    }
}

pub(super) fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

fn mac(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(key).expect("HMAC takes a key of any length");
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().into()
}

/// The sign-in secret and the key of the session cookies. The key comes from
/// the secret and a random value made at startup, so cookies end with the process.
pub(super) struct Credentials {
    key: [u8; 32],
    secret: [u8; 32],
    next_id: AtomicU64,
    signed_out: Mutex<SignedOut>,
}

impl Credentials {
    pub(super) fn new(secret: &str) -> Result<Self, String> {
        let mut nonce = [0; 32];
        getrandom::fill(&mut nonce).map_err(|e| format!("no random data for the debug console: {e}"))?;
        let key = mac(secret.as_bytes(), &[b"cabby debug console", &nonce]);
        let secret = mac(&key, &[b"secret:", secret.as_bytes()]);
        Ok(Self { key, secret, next_id: AtomicU64::new(0), signed_out: Mutex::default() })
    }

    /// Compares digests of the secrets, so the time does not depend on how
    /// long or how close `given` is.
    pub(super) fn is_secret(&self, given: &[u8]) -> bool {
        constant_time_eq(&mac(&self.key, &[b"secret:", given]), &self.secret)
    }

    fn signature(&self, Session { id, expires }: Session) -> String {
        hex(&mac(&self.key, &[b"session:", format!("{expires}.{id}").as_bytes()]))
    }

    /// The value of a cookie for a sign-in at `now` (Unix seconds).
    pub(super) fn cookie(&self, now: u64) -> String {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let session = Session { id, expires: now + SESSION_TTL.as_secs() };
        format!("{}.{id}.{}", session.expires, self.signature(session))
    }

    /// The session of the cookie `name`, if it is valid at `now`.
    pub(super) fn session(&self, headers: &HeaderMap, name: &str, now: u64) -> Option<Session> {
        headers
            .get_all(COOKIE)
            .iter()
            .filter_map(|line| line.to_str().ok())
            .flat_map(|line| line.split(';'))
            .filter_map(|pair| pair.trim().strip_prefix(name)?.strip_prefix('='))
            .filter_map(|value| {
                let mut parts = value.splitn(3, '.');
                let (expires, id) = (parts.next()?.parse().ok()?, parts.next()?.parse().ok()?);
                let session = Session { id, expires };
                constant_time_eq(self.signature(session).as_bytes(), parts.next()?.as_bytes()).then_some(session)
            })
            .find(|session| self.goes_on(*session, now))
    }

    /// Whether `session` has neither expired nor signed out.
    pub(super) fn goes_on(&self, session: Session, now: u64) -> bool {
        session.expires > now && !self.signed_out.lock().unwrap_or_else(PoisonError::into_inner).contains(session)
    }

    /// Ends `session`: its cookie is not accepted again.
    pub(super) fn sign_out(&self, session: Session, now: u64) {
        self.signed_out.lock().unwrap_or_else(PoisonError::into_inner).insert(session, now);
    }
}

/// The token of `Authorization: Bearer <token>`.
pub(super) fn bearer(headers: &HeaderMap) -> Option<&[u8]> {
    let value = headers.get(AUTHORIZATION)?.as_bytes();
    let (scheme, token) = value.split_at_checked(7)?;
    scheme.eq_ignore_ascii_case(b"bearer ").then_some(token)
}

// --- Failed sign-ins ---------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Attempt {
    Accepted,
    Refused,
    /// Not checked: too many failures. The time until the next may be made.
    Limited(Duration),
}

/// Failed sign-ins per client address, within a window from the first one.
#[derive(Default)]
pub(super) struct Failures(Mutex<HashMap<IpAddr, (Instant, u32)>>);

/// The address counted for a client: an IPv6 client has its whole /64.
fn client_key(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(ip) => IpAddr::V6(Ipv6Addr::from_bits(ip.to_bits() & (u128::MAX << 64))),
        v4 => v4,
    }
}

impl Failures {
    /// Runs `check` unless `ip` has failed too often, and counts a failure.
    /// One attempt at a time, so simultaneous ones do not pass the limit.
    pub(super) fn attempt(&self, ip: Option<IpAddr>, now: Instant, check: impl FnOnce() -> bool) -> Attempt {
        let mut failures = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let shared = IpAddr::V4(Ipv4Addr::UNSPECIFIED);
        let mut key = ip.map_or(shared, client_key);
        let current = |since: Instant| now.saturating_duration_since(since) < FAILURE_WINDOW;
        if failures.len() >= MAX_TRACKED && !failures.contains_key(&key) {
            failures.retain(|_, (since, _)| current(*since));
            if failures.len() >= MAX_TRACKED {
                key = shared;
            }
        }
        let (since, count) = failures.get(&key).copied().filter(|(since, _)| current(*since)).unwrap_or((now, 0));
        if count >= MAX_FAILURES {
            return Attempt::Limited(FAILURE_WINDOW - now.saturating_duration_since(since));
        }
        if check() {
            failures.remove(&key);
            return Attempt::Accepted;
        }
        failures.insert(key, (since, count + 1));
        Attempt::Refused
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(*name, value.parse().unwrap());
        }
        headers
    }

    fn allows(rule: &HostRule, host: &str) -> bool {
        rule.check(&headers(&[("host", host)])).is_some()
    }

    #[test]
    fn deviation_d248_a_loopback_console_takes_local_hosts_only() {
        for listen in ["127.0.0.1", "localhost", "::1", "[::1]"] {
            let rule = HostRule::new(Vec::new(), listen, 8091);
            for host in ["localhost", "LOCALHOST:8091", "127.0.0.1", "127.0.0.1:8091", "[::1]", "[::1]:8091"] {
                assert!(allows(&rule, host), "{listen} {host}");
            }
            for host in [
                "example.com",
                "example.com:8091",
                "localhost:80",
                "localhost.example.com",
                "localhost:",
                "localhost:+8091",
                "127.0.0.1:8091:8091",
                "127.0.0.1@example.com",
                "192.0.2.1",
                "::1",
                "[::1",
                "",
            ] {
                assert!(!allows(&rule, host), "{listen} {host}");
            }
            assert!(rule.check(&HeaderMap::new()).is_none(), "no Host");
            assert!(rule.check(&headers(&[("host", "localhost"), ("host", "localhost")])).is_none(), "two Hosts");
        }
    }

    #[test]
    fn deviation_d248_the_allowed_hosts_replace_the_default() {
        let list = parse_hosts(" Debug.example.com , proxy.test:8443, ::1, 192.0.2.1 ").unwrap();
        let rule = HostRule::new(list, "127.0.0.1", 8091);
        for host in ["debug.example.com", "DEBUG.EXAMPLE.COM:444", "proxy.test:8443", "[::1]:1", "192.0.2.1"] {
            assert!(allows(&rule, host), "{host}");
        }
        for host in ["localhost", "proxy.test", "proxy.test:8444", "example.com", "x.debug.example.com"] {
            assert!(!allows(&rule, host), "{host}");
        }
        assert_eq!(Ok(Vec::new()), parse_hosts(" "));
        for bad in ["a,", "*", "*.example.com", "http://a", "a:b", "a:70000", "a/b", "[a]"] {
            assert!(parse_hosts(bad).unwrap_err().starts_with("--debug_console_allowed_hosts"), "{bad}");
        }
    }

    /// A name that is not the server's own must be listed on any listener.
    #[test]
    fn deviation_d248_other_listeners_take_addresses_and_their_own_name() {
        let rule = HostRule::new(Vec::new(), "0.0.0.0", 8091);
        for host in ["192.0.2.1:8091", "[2001:db8::1]:9000", "localhost:9000", "127.0.0.1"] {
            assert!(allows(&rule, host), "{host}");
        }
        assert!(!allows(&rule, "example.com:8091"));
        let rule = HostRule::new(Vec::new(), "Console.internal", 8091);
        assert!(allows(&rule, "console.internal:8091") && !allows(&rule, "example.com"));
    }

    #[test]
    fn deviation_d248_an_origin_must_name_the_host() {
        let host = |s| HostPort::parse(s).unwrap();
        for (origin, to) in [
            ("http://localhost:8091", "localhost:8091"),
            ("https://debug.example.com", "debug.example.com"),
            ("https://debug.example.com", "debug.example.com:443"),
            ("http://[::1]:8091", "[::1]:8091"),
        ] {
            assert!(same_site(&headers(&[("origin", origin)]), &host(to)), "{origin} {to}");
        }
        for (origin, to) in [
            ("http://example.com", "localhost:8091"),
            ("http://localhost:3000", "localhost:8091"),
            ("http://localhost", "localhost:8091"),
            ("http://127.0.0.1:8091", "localhost:8091"),
            ("null", "localhost"),
            ("", "localhost"),
            ("file://localhost", "localhost"),
        ] {
            assert!(!same_site(&headers(&[("origin", origin)]), &host(to)), "{origin} {to}");
        }
        for (site, allowed) in [("same-origin", true), ("none", true), ("same-site", false), ("cross-site", false)] {
            assert_eq!(allowed, same_site(&headers(&[("sec-fetch-site", site)]), &host("localhost")), "{site}");
        }
        assert!(same_site(&HeaderMap::new(), &host("localhost")), "not a browser");
        let twice = headers(&[("origin", "http://localhost"), ("origin", "http://example.com")]);
        assert!(!same_site(&twice, &host("localhost")));
    }

    #[test]
    fn deviation_d248_cookies_expire_and_end_with_the_process() {
        let credentials = Credentials::new("s3cret").unwrap();
        assert!(credentials.is_secret(b"s3cret"));
        for wrong in [&b""[..], b"s3cre", b"s3crets", b"S3cret"] {
            assert!(!credentials.is_secret(wrong));
        }

        let value = credentials.cookie(1000);
        let expires = 1000 + SESSION_TTL.as_secs();
        let cookie = |value: &str| headers(&[("cookie", &format!("a=b; {COOKIE_NAME}={value}; c=d"))]);
        let session = |credentials: &Credentials, value: &str, now| {
            credentials.session(&cookie(value), COOKIE_NAME, now).map(|session| session.expires)
        };
        assert_eq!(Some(expires), session(&credentials, &value, 1000));
        assert_eq!(Some(expires), session(&credentials, &value, expires - 1));
        assert_eq!(None, session(&credentials, &value, expires));
        let [_, id, signature] = value.split('.').collect::<Vec<_>>()[..] else { panic!("{value}") };
        for forged in [
            format!("{}.{id}.{signature}", expires + 1),
            format!("{expires}.9.{signature}"),
            format!("{expires}.{id}."),
            format!("{expires}.{id}"),
            signature.to_owned(),
        ] {
            assert_eq!(None, session(&credentials, &forged, 1000), "{forged}");
        }
        let restarted = Credentials::new("s3cret").unwrap();
        assert_eq!(None, session(&restarted, &value, 1000));
    }

    #[test]
    fn deviation_d248_the_cookie_is_named_for_the_port() {
        let name = |host| HostPort::parse(host).unwrap().cookie_name();
        assert_eq!("cabby_debug_session_8091", name("localhost:8091"));
        assert_eq!("cabby_debug_session_8092", name("localhost:8092"));
        assert_eq!("cabby_debug_session", name("debug.example.com"));
    }

    /// The set of signed-out sessions is bounded, and forgetting one never
    /// lets its cookie be used again.
    #[test]
    fn deviation_d248_signed_out_sessions_stay_signed_out() {
        let credentials = Credentials::new("s3cret").unwrap();
        let open = |now| {
            let cookie = format!("{COOKIE_NAME}={}", credentials.cookie(now));
            credentials.session(&headers(&[("cookie", &cookie)]), COOKIE_NAME, now).unwrap()
        };
        // Two sign-ins of one second are two sessions.
        let (first, second) = (open(1000), open(1000));
        credentials.sign_out(first, 1000);
        assert!(!credentials.goes_on(first, 1000) && credentials.goes_on(second, 1000));

        let others: Vec<Session> = (0..MAX_SIGNED_OUT).map(|_| open(1000)).collect();
        let last = open(1000);
        for session in &others {
            credentials.sign_out(*session, 1000);
        }
        let remembered = || credentials.signed_out.lock().unwrap().sessions.len();
        assert_eq!(MAX_SIGNED_OUT, remembered());
        assert!(!credentials.goes_on(first, 1000), "forgotten, and still ended");
        assert!(others.iter().all(|session| !credentials.goes_on(*session, 1000)));
        assert!(credentials.goes_on(last, 1000));

        // Advance the cutoff further, then attempt out-of-order sign-outs for
        // already-invalidated sessions (e.g. concurrent logouts): the cutoff
        // must never move backwards and evicted sessions must stay ended.
        let extra: Vec<Session> = (0..10).map(|_| open(1000)).collect();
        for session in &extra {
            credentials.sign_out(*session, 1000);
        }
        let cutoff = credentials.signed_out.lock().unwrap().first;
        assert!(cutoff > others[0].id, "cutoff advanced past evicted entries");
        credentials.sign_out(first, 1000);
        credentials.sign_out(second, 1000);
        assert_eq!(cutoff, credentials.signed_out.lock().unwrap().first);
        assert_eq!(MAX_SIGNED_OUT, remembered());
        assert!(!credentials.goes_on(first, 1000));
        assert!(!credentials.goes_on(second, 1000));
        assert!(others.iter().all(|session| !credentials.goes_on(*session, 1000)));
        assert!(extra.iter().all(|session| !credentials.goes_on(*session, 1000)));
        assert!(credentials.goes_on(last, 1000));

        let later = 1000 + SESSION_TTL.as_secs();
        credentials.sign_out(open(later), later);
        assert_eq!(1, remembered(), "expired ones are removed");
    }

    #[test]
    fn deviation_d248_failed_sign_ins_are_limited_per_address() {
        let failures = Failures::default();
        let (one, two) = (Some("192.0.2.1".parse().unwrap()), Some("192.0.2.2".parse().unwrap()));
        let start = Instant::now();
        for _ in 0..MAX_FAILURES {
            assert_eq!(Attempt::Refused, failures.attempt(one, start, || false));
        }
        let later = start + Duration::from_secs(20);
        assert_eq!(
            Attempt::Limited(Duration::from_secs(40)),
            failures.attempt(one, later, || unreachable!("not checked"))
        );
        assert_eq!(Attempt::Accepted, failures.attempt(two, later, || true));
        assert_eq!(Attempt::Accepted, failures.attempt(one, start + FAILURE_WINDOW, || true));
        assert!(failures.0.lock().unwrap().is_empty(), "a sign-in clears the count");
    }

    #[test]
    fn deviation_d248_the_failure_counts_are_bounded() {
        let failures = Failures::default();
        let now = Instant::now();
        for i in 0..2 * MAX_TRACKED as u32 {
            failures.attempt(Some(IpAddr::V4(Ipv4Addr::from_bits(0x0a00_0000 + i))), now, || false);
        }
        assert!(failures.0.lock().unwrap().len() <= MAX_TRACKED + 1);
        let other = Some("192.0.2.1".parse().unwrap());
        assert!(matches!(failures.attempt(other, now, || true), Attempt::Limited(_)), "counted together");
        assert_eq!(Attempt::Accepted, failures.attempt(other, now + FAILURE_WINDOW, || true));
        let v6 = |s: &str| client_key(s.parse().unwrap());
        assert_eq!(v6("2001:db8::1"), v6("2001:db8::ffff:2"));
        assert_ne!(v6("2001:db8::1"), v6("2001:db8:0:1::1"));
        assert_eq!(v6("::ffff:192.0.2.1"), v6("192.0.2.1"));
    }
}
