//! Connecting to PostgreSQL: the runtime the adapters run on, what a
//! [`PostgresConfig`] resolves to (TLS through the workspace `rustls`), a small
//! pool of command connections and the dedicated `LISTEN` connection.
//!
//! Topology (D-070): `LISTEN` runs on its own long-lived connection, which
//! needs a direct or session-mode connection (not PgBouncer transaction
//! pooling). It is checked with `SELECT 1` every `keepalive_interval`, so a
//! half-open TCP connection is detected; on any failure it reconnects with
//! backoff and issues `LISTEN` again for every channel. While it waits more
//! than a second after a failed connection attempt, it checks once a second
//! whether Postgres takes a connection and answers `SELECT 1`
//! ([`crate::reconnect`]); the first that does starts the attempt at once.
//! `NOTIFY`, `INSERT`, `SELECT` and cleanup queries use separate command
//! connections, so they never wait behind notifications.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::logger::Logger;
use cabby_core::utils::blocking;
use cabby_core::{log_error, log_info, log_warn};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio::runtime::Runtime;
use tokio::sync::{Notify, mpsc};
use tokio::task::AbortHandle;
use tokio_postgres::types::ToSql;
use tokio_postgres::{AsyncMessage, Client, Row, Statement};
use tokio_postgres_rustls::MakeRustlsConnect;
use tokio_util::sync::CancellationToken;

use super::{Metrics, PgError, PostgresConfig, error_text, limit_text, no_answer, seconds};
use crate::reconnect::{Wake, wait_for_retry};

/// How long opening a connection may take.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one query (or a pipelined batch) may take before its connection
/// is considered broken and dropped.
pub(crate) const QUERY_TIMEOUT: Duration = Duration::from_secs(10);
/// Received messages waiting for the node (per adapter); beyond this they
/// are dropped and counted.
pub(crate) const INBOX_CAPACITY: usize = 8192;

/// A bounded queue of received messages: pushing never blocks the `LISTEN`
/// connection; a message that finds it full is dropped, counted
/// (`postgres_dropped_total`) and logged (at the 1st, 2nd, 4th, 8th, ... drop).
pub(crate) struct Inbox<T> {
    tx: mpsc::Sender<T>,
    dropped: AtomicUsize,
    metrics: Metrics,
    log: Logger,
}

impl<T> Inbox<T> {
    pub fn new(capacity: usize, metrics: Metrics, log: Logger) -> (Self, mpsc::Receiver<T>) {
        let (tx, rx) = mpsc::channel(capacity);
        (Self { tx, dropped: AtomicUsize::new(0), metrics, log }, rx)
    }

    pub fn push(&self, item: T) {
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(item) {
            self.metrics.dropped();
            let n = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            if n.is_power_of_two() {
                log_warn!(self.log, "the node is not keeping up with Postgres notifications; dropped messages", "dropped" => n);
            }
        }
    }
}

/// How long a `LISTEN` connection must stay up before a loss reconnects
/// without the accumulated backoff.
pub(crate) const STABLE_CONNECTION: Duration = Duration::from_secs(30);
/// The longest wait between reconnect attempts.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// The runtime Postgres connections and background tasks run on, separate
/// from the caller's runtime so that the synchronous adapter interfaces can
/// wait for it from anywhere (as the Redis and NATS adapters do).
pub(crate) fn runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("cabby-postgres")
            .enable_all()
            .build()
            .expect("building the Postgres runtime")
    })
}

/// Runs `fut` on the Postgres runtime and waits for it.
pub(crate) fn block_on<F>(fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    runtime().spawn(async move {
        let _ = tx.send(fut.await);
    });
    blocking::wait(move || rx.recv()).expect("Postgres runtime task panicked")
}

/// The delay before reconnect attempt `attempt` (0-based): 250 ms, then
/// `2^attempt` seconds with up to 50% jitter, at most [`MAX_BACKOFF`].
pub(crate) fn backoff(attempt: u32) -> Duration {
    if attempt == 0 {
        return Duration::from_millis(250);
    }
    let base = Duration::from_secs(1u64 << attempt.min(5)).min(MAX_BACKOFF);
    let mut b = [0u8; 2];
    let jitter = if getrandom::fill(&mut b).is_ok() { u64::from(u16::from_le_bytes(b)) } else { 0 };
    (base + base.mul_f64(jitter as f64 / f64::from(u16::MAX) / 2.0)).min(MAX_BACKOFF)
}

/// `sslmode` as libpq names it; tokio-postgres knows the first three.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SslMode {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

/// How the server certificate is checked when TLS is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verify {
    /// Chain and host name.
    Full,
    /// Chain only (`sslmode=verify-ca`).
    Chain,
    /// Nothing (`--postgres_tls_verify=false` with `prefer` or `require`).
    None,
}

/// The TLS-related parameters taken out of a connection string, and the
/// string tokio-postgres parses (with `sslmode` mapped to what it knows).
/// `Debug` leaves the connection string out (D-210).
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ParsedUrl {
    pub conninfo: String,
    pub sslmode: SslMode,
    pub sslrootcert: Option<String>,
    /// What the connection string points at may be part of its password, so
    /// texts don't show it ([`description`], D-210): the hosts and database
    /// are read after an `@` that may be in the password (a `/` in it ended
    /// the user info early), or after an `@` in a `password=` value.
    pub hidden: bool,
}

impl std::fmt::Debug for ParsedUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { conninfo: _, sslmode, sslrootcert, hidden } = self;
        // A hidden URL's query values may be part of its password.
        let sslrootcert = sslrootcert.as_ref().map(|path| if *hidden { "***" } else { path.as_str() });
        f.debug_struct("ParsedUrl")
            .field("conninfo", &"***")
            .field("sslmode", sslmode)
            .field("sslrootcert", &sslrootcert)
            .field("hidden", hidden)
            .finish()
    }
}

/// What texts show of a connection string: its [`description`], `***` when it
/// does not parse, nothing when it is empty.
pub(crate) fn shown_url(url: &str) -> String {
    if url.trim().is_empty() {
        return String::new();
    }
    parse(url.trim()).map_or_else(|_| "***".to_owned(), |(parsed, config)| description(&parsed, &config))
}

fn parse_sslmode(v: &str) -> Result<SslMode, String> {
    Ok(match v {
        "disable" => SslMode::Disable,
        "prefer" | "allow" => SslMode::Prefer,
        "require" => SslMode::Require,
        "verify-ca" => SslMode::VerifyCa,
        "verify-full" => SslMode::VerifyFull,
        _ => return Err("invalid sslmode (use disable, prefer, require, verify-ca or verify-full)".to_owned()),
    })
}

fn tokio_sslmode(m: SslMode) -> &'static str {
    match m {
        SslMode::Disable => "disable",
        SslMode::Prefer => "prefer",
        _ => "require",
    }
}

/// Takes `sslmode` and `sslrootcert` out of a URI (`postgres://...?...`) or
/// a key/value string, as tokio-postgres doesn't know `verify-ca`,
/// `verify-full` or `sslrootcert`; everything else is left to tokio-postgres's
/// own parser. In a URI, the user name and password are percent-encoded
/// again, so a literal `?`, `/` or `@` in a password parses.
#[cfg(test)]
pub(crate) fn parse_url(url: &str) -> Result<ParsedUrl, String> {
    parse_url_with(url, false)
}

/// The URI schemes accepted (case-insensitive).
const SCHEMES: [&str; 2] = ["postgres", "postgresql"];

/// Where the `://` after a URI's scheme is: a string that starts with a
/// scheme. In a key/value string a `key=` comes before any value, so a `://`
/// in a value does not make it a URI.
fn scheme_end(url: &str) -> Option<usize> {
    url.find("://").filter(|&i| !url[..i].contains('='))
}

/// Parses a connection string as written, then, for a URI that doesn't
/// parse, with the lenient user info split ([`split_userinfo`]). Errors never
/// contain parts of the string: they could be credentials.
pub(crate) fn parse(url: &str) -> Result<(ParsedUrl, tokio_postgres::Config), String> {
    let invalid = |e: String| format!("invalid --postgres_url: {e}");
    let is_uri = match scheme_end(url) {
        Some(i) if SCHEMES.iter().any(|s| url[..i].eq_ignore_ascii_case(s)) => true,
        Some(_) => return Err(invalid("the scheme must be postgres:// or postgresql://".to_owned())),
        None => false,
    };
    let mut first_error = None;
    // tokio-postgres reads a URI's user info up to its first `@`: when the
    // authority has none but the path does (a `/` in a password), only the
    // lenient split reads the user info as tokio-postgres does.
    let attempts = match scheme_end(url).map(|i| split_userinfo_strict(&url[i + 3..])) {
        Some((None, hostpart)) if is_uri && hostpart.split('?').next().is_some_and(|b| b.contains('@')) => &[true][..],
        _ if is_uri => &[false, true][..],
        _ => &[false][..],
    };
    for lenient in attempts {
        let parsed = parse_url_with(url, *lenient).map_err(invalid)?;
        match parsed.conninfo.parse::<tokio_postgres::Config>() {
            Ok(config) => return Ok((parsed, config)),
            Err(e) => {
                first_error.get_or_insert_with(|| sanitize(&error_text(&e)));
            }
        }
    }
    Err(invalid(first_error.unwrap_or_default()))
}

/// Replaces what an error quotes (`...` or "...") with an ellipsis: all from
/// the first quote character to the last, as a quoted value may hold quote
/// characters itself (D-210); to the end when there is only one.
fn sanitize(text: &str) -> String {
    let is_quote = |c: char| c == '`' || c == '"';
    let Some(first) = text.find(is_quote) else { return text.to_owned() };
    let quote = &text[first..=first];
    match text.rfind(is_quote).filter(|&last| last > first) {
        Some(last) => format!("{}{quote}\u{2026}{}", &text[..first], &text[last..]),
        None => format!("{}{quote}\u{2026}", &text[..first]),
    }
}

fn parse_url_with(url: &str, lenient: bool) -> Result<ParsedUrl, String> {
    let mut sslmode = SslMode::Prefer;
    let mut sslrootcert = None;
    let mut hidden = false;
    let uri = scheme_end(url).filter(|i| SCHEMES.iter().any(|s| url[..*i].eq_ignore_ascii_case(s)));
    let conninfo = if let Some(scheme_len) = uri {
        let scheme = format!("{}://", url[..scheme_len].to_ascii_lowercase());
        let rest = &url[scheme_len + 3..];
        let (userinfo, hostpart) = if lenient { split_userinfo(rest) } else { split_userinfo_strict(rest) };
        let (base, query) = match hostpart.split_once('?') {
            Some((b, q)) => (b, Some(q)),
            None => (hostpart, None),
        };
        // tokio-postgres reads the user info up to the first `@`: one left
        // before the query means the hosts or database it reads may be part of
        // the password; so may they when the user info read holds a query
        // with a `password=` (an `@` in its value), and when the query holds
        // an `@` (`?host=` or `?dbname=` may be part of the password then,
        // also when no user info was read: `alice:4821?host=Zp9L@db` reads as
        // host `alice`, port `4821`).
        hidden = base.contains('@')
            || (lenient && userinfo.is_some_and(|u| u.contains("password=")))
            || query.is_some_and(|q| q.contains('@'));
        let mut kept = Vec::new();
        for pair in query.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            match k {
                "sslmode" => sslmode = parse_sslmode(&percent_decode(v))?,
                "sslrootcert" => sslrootcert = Some(percent_decode(v)),
                // tokio-postgres reads up to the first `@` anywhere as user info;
                // it percent-decodes parameters, so an encoded `@` is the same value.
                _ => kept.push(pair.replace('@', "%40")),
            }
        }
        kept.push(format!("sslmode={}", tokio_sslmode(sslmode)));
        let userinfo = userinfo.map(|u| {
            let (user, password) = match u.split_once(':') {
                Some((user, password)) => (user, Some(password)),
                None => (u, None),
            };
            match password {
                Some(p) => format!("{}:{}@", encode_userinfo(user), encode_userinfo(p)),
                None => format!("{}@", encode_userinfo(user)),
            }
        });
        format!("{scheme}{}{base}?{}", userinfo.unwrap_or_default(), kept.join("&"))
    } else {
        let mut kept = Vec::new();
        for (key, value, raw) in key_values(url)? {
            match key.as_str() {
                "sslmode" => sslmode = parse_sslmode(&value)?,
                "sslrootcert" => sslrootcert = Some(value),
                _ => kept.push(raw),
            }
        }
        kept.push(format!("sslmode={}", tokio_sslmode(sslmode)));
        kept.join(" ")
    };
    Ok(ParsedUrl { conninfo, sslmode, sslrootcert, hidden })
}

/// Splits `[userinfo@]host...` as RFC 3986 does: the authority ends at the
/// first `/` or `?`, and the user info at its last `@`.
fn split_userinfo_strict(rest: &str) -> (Option<&str>, &str) {
    let end = rest.find(['/', '?']).unwrap_or(rest.len());
    match rest[..end].rfind('@') {
        Some(at) => (Some(&rest[..at]), &rest[at + 1..]),
        None => (None, rest),
    }
}

/// The lenient split, for strings the strict one can't parse (a literal
/// `?`, `/` or `@` in a password): the user info ends at the last `@` before
/// the first `/` or `?` that follows the first `@`, so `@`, `/` and `?` in a
/// password are kept in it.
fn split_userinfo(rest: &str) -> (Option<&str>, &str) {
    let Some(first_at) = rest.find('@') else { return (None, rest) };
    let end = rest[first_at..].find(['/', '?']).map_or(rest.len(), |i| first_at + i);
    let at = rest[..end].rfind('@').unwrap_or(first_at);
    (Some(&rest[..at]), &rest[at + 1..])
}

/// Percent-encodes what a URI's user info can't hold literally; `%XX`
/// sequences already encoded are kept.
fn encode_userinfo(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    for (i, &b) in bytes.iter().enumerate() {
        let encoded = b == b'%' && bytes.get(i + 1..i + 3).is_some_and(|h| h.iter().all(u8::is_ascii_hexdigit));
        if b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=".contains(&b) || encoded {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The `key=value` pairs of a libpq key/value string: (key, unquoted value,
/// the pair as written). Values may be single-quoted, with `\'` and `\\`
/// escapes; spaces around `=` are allowed.
fn key_values(s: &str) -> Result<Vec<(String, String, String)>, String> {
    let chars: Vec<char> = s.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    let skip_ws = |i: &mut usize| {
        while *i < chars.len() && chars[*i].is_whitespace() {
            *i += 1;
        }
    };
    loop {
        skip_ws(&mut i);
        if i >= chars.len() {
            return Ok(out);
        }
        let start = i;
        while i < chars.len() && chars[i] != '=' && !chars[i].is_whitespace() {
            i += 1;
        }
        let key: String = chars[start..i].iter().collect();
        skip_ws(&mut i);
        if i >= chars.len() || chars[i] != '=' {
            return Err("a key/value pair has no \"=\"".to_owned());
        }
        i += 1;
        skip_ws(&mut i);
        let mut value = String::new();
        if i < chars.len() && chars[i] == '\'' {
            i += 1;
            loop {
                match chars.get(i) {
                    None => return Err("a quoted value is not terminated".to_owned()),
                    Some('\'') => {
                        i += 1;
                        break;
                    }
                    Some('\\') if i + 1 < chars.len() => {
                        value.push(chars[i + 1]);
                        i += 2;
                    }
                    Some(c) => {
                        value.push(*c);
                        i += 1;
                    }
                }
            }
        } else {
            while i < chars.len() && !chars[i].is_whitespace() {
                if chars[i] == '\\' && i + 1 < chars.len() {
                    i += 1;
                }
                value.push(chars[i]);
                i += 1;
            }
        }
        let raw: String = chars[start..i].iter().collect();
        out.push((key, value, raw));
    }
}

/// The `%XX` escapes of a URI parameter decoded, as tokio-postgres decodes
/// the others: a `%` that two hex digits do not follow stays as written.
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let hex = |at: usize| bytes.get(at).and_then(|&c| char::from(c).to_digit(16));
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let (Some(high), Some(low)) = (hex(i + 1), hex(i + 2))
        {
            out.push((high << 4 | low) as u8);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// How certificates are verified for `mode`: `verify-full` and `verify-ca`
/// always verify; `prefer` and `require` verify chain and host name unless
/// `--postgres_tls_verify=false`.
pub(crate) fn verification(mode: SslMode, tls_verify: bool) -> Verify {
    match mode {
        SslMode::VerifyFull => Verify::Full,
        SslMode::VerifyCa => Verify::Chain,
        _ if tls_verify => Verify::Full,
        _ => Verify::None,
    }
}

/// A CA file to verify the server with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CaFile {
    pub path: String,
    /// How errors name it: the setting it came from and, unless it came from
    /// a URL whose description is hidden (D-210), its path.
    pub named: String,
}

/// The CA file to verify with: the flag first, else `sslrootcert` from the
/// URL (`hidden`: from a URL whose description is hidden); `None` for the
/// system roots (`sslrootcert=system` means them too, as in libpq).
pub(crate) fn ca_file(c: &PostgresConfig, parsed: &ParsedUrl) -> Option<CaFile> {
    if !c.tls_ca_cert_path.is_empty() {
        let path = c.tls_ca_cert_path.clone();
        return Some(CaFile { named: format!("--postgres_tls_ca_cert_path {path:?}"), path });
    }
    let path = parsed.sslrootcert.as_deref().filter(|p| !p.is_empty() && *p != "system")?;
    let from = "sslrootcert in --postgres_url";
    let named = if parsed.hidden { from.to_owned() } else { format!("{from} {path:?}") };
    Some(CaFile { path: path.to_owned(), named })
}

/// Builds the rustls client configuration (ring, TLS 1.2+).
pub(crate) fn tls_config(verify: Verify, ca: Option<CaFile>) -> Result<ClientConfig, String> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS12, &rustls::version::TLS13])
        .map_err(|e| e.to_string())?;
    if verify == Verify::None {
        return Ok(builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerification))
            .with_no_client_auth());
    }
    let native = if ca.is_none() { rustls_native_certs::load_native_certs().certs } else { Vec::new() };
    let roots = roots(native, ca.as_ref())?;
    let webpki = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
        .build()
        .map_err(|e| format!("failed to build the TLS verifier: {e}"))?;
    let verifier: Arc<dyn ServerCertVerifier> = match verify {
        Verify::Chain => Arc::new(ChainOnly(webpki)),
        _ => webpki,
    };
    Ok(builder.dangerous().with_custom_certificate_verifier(verifier).with_no_client_auth())
}

/// The CA certificates to verify the server with: the file `ca`, or else the
/// system roots (`native`). None at all is an error naming the settings that
/// fix it.
fn roots(native: Vec<CertificateDer<'static>>, ca: Option<&CaFile>) -> Result<RootCertStore, String> {
    let mut roots = RootCertStore::empty();
    let Some(CaFile { path, named }) = ca else {
        for cert in native {
            let _ = roots.add(cert);
        }
        if roots.is_empty() {
            return Err("no system CA certificates found to verify the Postgres server: set \
                        --postgres_tls_ca_cert_path, or --postgres_tls_verify=false, or use sslmode=disable"
                .to_owned());
        }
        return Ok(roots);
    };
    let pem = std::fs::read(path).map_err(|e| format!("failed to read {named}: {e}"))?;
    let added = CertificateDer::pem_slice_iter(&pem).flatten().filter(|c| roots.add(c.clone()).is_ok()).count();
    if added == 0 {
        return Err(format!("no CA certificate found in {named}"));
    }
    Ok(roots)
}

/// `sslmode=verify-ca`: the chain must verify; the host name is not checked.
#[derive(Debug)]
struct ChainOnly(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for ChainOnly {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        use rustls::{CertificateError, Error};
        match self.0.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now) {
            Err(Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// `--postgres_tls_verify=false`: any certificate is accepted.
#[derive(Debug)]
struct NoVerification;

impl ServerCertVerifier for NoVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider().signature_verification_algorithms.supported_schemes()
    }
}

/// Everything needed to open connections for a [`PostgresConfig`].
#[derive(Clone)]
pub(crate) struct ConnectSpec {
    config: tokio_postgres::Config,
    tls: MakeRustlsConnect,
    /// `host:port/database`, without credentials (for logs and errors).
    pub description: String,
    /// The description is hidden ([`ParsedUrl::hidden`]): so is what the
    /// server's errors quote, such as the database name.
    hidden: bool,
    pub keepalive: Option<Duration>,
}

impl ConnectSpec {
    /// Resolves the configuration; `flag` names the adapter in errors
    /// (`--pubsub=postgres`).
    pub fn from_config(c: &PostgresConfig, flag: &str) -> Result<Self, String> {
        if c.url.trim().is_empty() {
            return Err(format!(
                "{flag} needs a connection URL: set --postgres_url, CABBY_POSTGRES_URL or [postgres] url"
            ));
        }
        let (parsed, config) = parse(c.url.trim())?;
        let tls = if parsed.sslmode == SslMode::Disable {
            // Never used: the connection is plain.
            tls_config(Verify::None, None)?
        } else {
            tls_config(verification(parsed.sslmode, c.tls_verify), ca_file(c, &parsed))?
        };
        Ok(Self {
            description: description(&parsed, &config),
            hidden: parsed.hidden,
            config,
            tls: MakeRustlsConnect::new(tls),
            keepalive: c.keepalive(),
        })
    }

    /// Opens a command connection named `app` (`application_name`); its I/O
    /// runs on the Postgres runtime.
    pub async fn connect(&self, app: &str) -> Result<Client, PgError> {
        self.open(app, None).await.map(|(client, ..)| client)
    }

    /// Whether Postgres takes a connection named `app` and answers
    /// `SELECT 1` on it; the connection is closed again, also when the check
    /// is dropped while it waits for the answer (the task reading the socket
    /// would wait for it otherwise).
    pub async fn answers(&self, app: &str) -> bool {
        let Ok((client, _, task)) = self.open(app, None).await else { return false };
        let task = AbortOnDrop(Some(task));
        let answered = client.simple_query("SELECT 1").await.is_ok();
        // Nothing is pending: dropping the client closes the connection.
        task.disarm();
        answered
    }

    /// Opens a connection whose notifications go straight to `sink` from the
    /// task reading the socket (sinks never block), so they keep flowing while
    /// a query on the connection is awaited. [`Ended`] tells when and why the
    /// connection ends.
    pub async fn connect_listening(&self, app: &str, sink: Arc<dyn ListenSink>) -> Result<(Client, Ended), PgError> {
        self.open(app, Some(sink)).await.map(|(client, ended, _)| (client, ended))
    }

    /// An error text of the server as texts show it: with what it quotes
    /// left out when the description is hidden, as a quoted user or database
    /// may be part of the password (D-210).
    pub(crate) fn shown(&self, text: String) -> String {
        if self.hidden { sanitize(&text) } else { text }
    }

    /// Opens a connection: its client, its end, and the task reading its
    /// socket, which runs until the connection ends unless it is aborted.
    async fn open(
        &self,
        app: &str,
        sink: Option<Arc<dyn ListenSink>>,
    ) -> Result<(Client, Ended, AbortHandle), PgError> {
        let mut config = self.config.clone();
        config.application_name(truncate(app, super::MAX_IDENTIFIER));
        config.connect_timeout(CONNECT_TIMEOUT);
        config.keepalives(true);
        config.keepalives_idle(Duration::from_secs(30));
        config.keepalives_interval(Duration::from_secs(10));
        config.keepalives_retries(3);
        let (client, mut conn) = tokio::time::timeout(CONNECT_TIMEOUT, config.connect(self.tls.clone()))
            .await
            .map_err(|_| {
                PgError(format!("timed out after {} connecting to {}", seconds(CONNECT_TIMEOUT), self.description))
            })?
            .map_err(|e| {
                PgError(format!("failed to connect to {}: {}", self.description, self.shown(error_text(&e))))
            })?;
        let ended = Ended::default();
        let end = ended.clone();
        let task = runtime().spawn(async move {
            let _ended = end.token.clone().drop_guard();
            let mut conn = std::pin::pin!(&mut conn);
            while let Some(message) = std::future::poll_fn(|cx| conn.as_mut().poll_message(cx)).await {
                match message {
                    Ok(AsyncMessage::Notification(n)) => {
                        if let Some(sink) = &sink {
                            sink.notification(n.channel(), n.payload());
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let _ = end.error.set(limit_text(&e, &[]));
                        break;
                    }
                }
            }
        });
        Ok((client, ended, task.abort_handle()))
    }
}

/// Aborts a task when dropped, unless disarmed first.
struct AbortOnDrop(Option<AbortHandle>);

impl AbortOnDrop {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

/// The end of a connection: its token is cancelled when the task reading
/// the socket stops, and the error that stopped it is kept. That error is
/// often the server's own message: a FATAL it sends before it closes the
/// connection (an idle session or idle-in-transaction timeout, an
/// administrator's `pg_terminate_backend`, a shutdown), which the queries
/// on the connection only see as `connection closed`.
#[derive(Clone, Default)]
pub(crate) struct Ended {
    token: CancellationToken,
    error: Arc<OnceLock<String>>,
}

impl Ended {
    /// Waits for the end; returns why the connection ended.
    pub async fn wait(&self) -> String {
        self.token.cancelled().await;
        self.reason()
    }

    fn reason(&self) -> String {
        self.error.get().cloned().unwrap_or_else(|| "connection closed".to_owned())
    }

    /// The text of `e`, a query's error on the connection: when the
    /// connection is closed, why it ended (waiting a moment for its task to
    /// stop).
    pub async fn explain(&self, e: &tokio_postgres::Error) -> String {
        if !e.is_closed() {
            return limit_text(e, &[]);
        }
        let _ = tokio::time::timeout(Duration::from_secs(1), self.token.cancelled()).await;
        self.reason()
    }
}

fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// What texts show of a parsed connection string: [`describe`], or `***`
/// when that may be part of the password ([`ParsedUrl::hidden`], D-210).
pub(crate) fn description(parsed: &ParsedUrl, config: &tokio_postgres::Config) -> String {
    if parsed.hidden { "***".to_owned() } else { describe(config) }
}

/// `host:port[,host:port]/database`: what a connection string points at,
/// without user name, password or parameters (a missing database name stays
/// empty rather than showing the user name it defaults to).
pub(crate) fn describe(config: &tokio_postgres::Config) -> String {
    let ports = config.get_ports();
    let hosts: Vec<String> = config
        .get_hosts()
        .iter()
        .enumerate()
        .map(|(i, h)| {
            let port = ports.get(i).or(ports.first()).copied().unwrap_or(5432);
            match h {
                tokio_postgres::config::Host::Tcp(host) => {
                    if host.contains(':') {
                        format!("[{host}]:{port}")
                    } else {
                        format!("{host}:{port}")
                    }
                }
                #[cfg(unix)]
                tokio_postgres::config::Host::Unix(path) => format!("{}:{port}", path.display()),
            }
        })
        .collect();
    let hosts = if hosts.is_empty() { "localhost:5432".to_owned() } else { hosts.join(",") };
    format!("{hosts}/{}", config.get_dbname().unwrap_or_default())
}

/// A command connection with its prepared statements.
pub(crate) struct Conn {
    pub client: Client,
    statements: Mutex<HashMap<String, Statement>>,
}

impl Conn {
    pub fn new(client: Client) -> Self {
        Self { client, statements: Mutex::new(HashMap::new()) }
    }

    /// The prepared statement for `sql` (prepared once per connection).
    pub async fn prepare(&self, sql: &str) -> Result<Statement, tokio_postgres::Error> {
        if let Some(s) = self.statements.lock().unwrap_or_else(PoisonError::into_inner).get(sql) {
            return Ok(s.clone());
        }
        let statement = self.client.prepare(sql).await?;
        self.statements.lock().unwrap_or_else(PoisonError::into_inner).insert(sql.to_owned(), statement.clone());
        Ok(statement)
    }

    pub async fn query(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, tokio_postgres::Error> {
        let statement = self.prepare(sql).await?;
        self.client.query(&statement, params).await
    }
}

/// Owned query parameters (queries run on the Postgres runtime).
pub(crate) type Params = Vec<Box<dyn ToSql + Sync + Send>>;

/// Borrows owned parameters as tokio-postgres takes them.
pub(crate) fn refs(params: &Params) -> Vec<&(dyn ToSql + Sync)> {
    params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect()
}

/// A few command connections, opened on first use and reopened after a
/// failure. Queries are spread over them round-robin; each connection
/// pipelines the queries sent to it.
///
/// Every call has one deadline ([`QUERY_TIMEOUT`]) covering the connect and
/// the query, and uses an open connection when there is one: the chosen slot,
/// else any slot (the chosen one then reconnects in the background). Only a
/// caller with no open connection connects itself, without holding a lock;
/// others wait for that connect within their deadline. After such a connect
/// fails, calls fail at once for [`FAIL_FAST`] while no connection is open,
/// so an unreachable server costs one deadline, not one per queued caller.
pub(crate) struct Pool {
    spec: Arc<ConnectSpec>,
    app: String,
    slots: Vec<Mutex<Slot>>,
    next: AtomicUsize,
    /// Signalled whenever a connect finishes.
    connected: Notify,
    /// Until when calls with no open connection fail at once, and why.
    failed: Mutex<Option<(Instant, String)>>,
    metrics: Metrics,
}

#[derive(Default)]
struct Slot {
    conn: Option<Arc<Conn>>,
    connecting: bool,
    /// No background reconnect before then (after one failed).
    retry_after: Option<Instant>,
}

/// How long calls fail at once after a failed connect (while no connection
/// is open), and how long a slot waits before reconnecting in the background
/// again.
pub(crate) const FAIL_FAST: Duration = Duration::from_secs(1);

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A slot being connected; dropping it unfinished (a cancelled connect)
/// frees the slot and wakes the waiters.
struct Connecting<'a> {
    pool: &'a Pool,
    slot: usize,
    done: bool,
}

impl Connecting<'_> {
    /// Stores the outcome; `background` failures don't make callers fail fast.
    fn finish(mut self, result: Result<Client, PgError>, background: bool) -> Result<Arc<Conn>, PgError> {
        self.done = true;
        let out = {
            let mut slot = lock(&self.pool.slots[self.slot]);
            slot.connecting = false;
            match result {
                Ok(client) => {
                    let conn = Arc::new(Conn::new(client));
                    slot.conn = Some(conn.clone());
                    slot.retry_after = None;
                    *lock(&self.pool.failed) = None;
                    Ok(conn)
                }
                Err(e) => {
                    slot.retry_after = Some(Instant::now() + FAIL_FAST);
                    if !background {
                        *lock(&self.pool.failed) = Some((Instant::now() + FAIL_FAST, e.0.clone()));
                    }
                    Err(e)
                }
            }
        };
        self.pool.connected.notify_waiters();
        out
    }
}

impl Drop for Connecting<'_> {
    fn drop(&mut self) {
        if !self.done {
            lock(&self.pool.slots[self.slot]).connecting = false;
            self.pool.connected.notify_waiters();
        }
    }
}

impl Pool {
    pub fn new(spec: Arc<ConnectSpec>, app: &str, size: usize, metrics: Metrics) -> Arc<Self> {
        Arc::new(Self {
            spec,
            app: app.to_owned(),
            slots: (0..size.max(1)).map(|_| Mutex::new(Slot::default())).collect(),
            next: AtomicUsize::new(0),
            connected: Notify::new(),
            failed: Mutex::new(None),
            metrics,
        })
    }

    /// The server, as messages name it.
    pub fn description(&self) -> String {
        self.spec.description.clone()
    }

    fn open(slot: &Slot) -> Option<Arc<Conn>> {
        slot.conn.as_ref().filter(|c| !c.client.is_closed()).cloned()
    }

    /// Marks slot `i` as connecting if it is free (and, when `respect_retry`,
    /// not waiting after a failed background connect).
    fn claim(&self, i: usize, respect_retry: bool) -> Option<Connecting<'_>> {
        let mut slot = lock(&self.slots[i]);
        let waiting = respect_retry && slot.retry_after.is_some_and(|t| Instant::now() < t);
        if slot.connecting || Self::open(&slot).is_some() || waiting {
            return None;
        }
        slot.connecting = true;
        slot.conn = None;
        Some(Connecting { pool: self, slot: i, done: false })
    }

    /// Reconnects slot `i` on the runtime, unless it is already connecting.
    fn reconnect_in_background(self: &Arc<Self>, i: usize) {
        if self.claim(i, true).map(|mut c| c.done = true).is_none() {
            return;
        }
        let pool = self.clone();
        runtime().spawn(async move {
            // Claimed above; the guard takes over here.
            let guard = Connecting { pool: &pool, slot: i, done: false };
            let result = pool.spec.connect(&pool.app).await;
            if result.is_err() {
                pool.metrics.error();
            }
            let _ = guard.finish(result, true);
        });
    }

    /// A connection by `deadline`: an open one if any, else a new one.
    pub async fn get(self: &Arc<Self>, deadline: tokio::time::Instant) -> Result<Arc<Conn>, PgError> {
        let first = self.next.fetch_add(1, Ordering::Relaxed) % self.slots.len();
        loop {
            let notified = self.connected.notified();
            if let Some(c) = Self::open(&lock(&self.slots[first])) {
                return Ok(c);
            }
            if let Some(c) = self.slots.iter().find_map(|s| Self::open(&lock(s))) {
                self.reconnect_in_background(first);
                return Ok(c);
            }
            if let Some((until, why)) = lock(&self.failed).as_ref()
                && Instant::now() < *until
            {
                return Err(PgError(why.clone()));
            }
            let order = (0..self.slots.len()).map(|k| (first + k) % self.slots.len());
            let Some(guard) = order.into_iter().find_map(|i| self.claim(i, false)) else {
                // Every slot is connecting: wait for one.
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    return Err(PgError(format!(
                        "timed out after {} waiting for a connection to {}",
                        seconds(QUERY_TIMEOUT),
                        self.spec.description
                    )));
                }
                continue;
            };
            let result = match tokio::time::timeout_at(deadline, self.spec.connect(&self.app)).await {
                Ok(r) => r,
                Err(_) => Err(PgError(format!(
                    "timed out after {} connecting to {}",
                    seconds(QUERY_TIMEOUT),
                    self.spec.description
                ))),
            };
            return guard.finish(result, false);
        }
    }

    /// Drops `conn` from the pool (after a timeout or a broken connection).
    pub fn discard(&self, conn: &Arc<Conn>) {
        for slot in &self.slots {
            let mut slot = lock(slot);
            if slot.conn.as_ref().is_some_and(|c| Arc::ptr_eq(c, conn)) {
                slot.conn = None;
            }
        }
    }

    /// Runs one query within one deadline (connect included); failures are
    /// counted, and a connection that timed out or closed is dropped.
    pub async fn query(self: &Arc<Self>, sql: &str, params: &Params) -> Result<Vec<Row>, PgError> {
        self.query_coded(sql, params).await.map_err(|e| e.error)
    }

    /// [`Pool::query`], keeping the SQLSTATE of an error the server reported.
    pub async fn query_coded(self: &Arc<Self>, sql: &str, params: &Params) -> Result<Vec<Row>, QueryError> {
        let started = Instant::now();
        let deadline = tokio::time::Instant::now() + QUERY_TIMEOUT;
        let conn = match self.get(deadline).await {
            Ok(c) => c,
            Err(e) => {
                self.metrics.error();
                return Err(QueryError { error: e, code: None });
            }
        };
        let result = tokio::time::timeout_at(deadline, conn.query(sql, &refs(params))).await;
        self.metrics.took(started.elapsed());
        match result {
            Ok(Ok(rows)) => Ok(rows),
            Ok(Err(e)) => {
                self.metrics.error();
                if conn.client.is_closed() {
                    self.discard(&conn);
                }
                Err(QueryError { code: e.code().cloned(), error: PgError(limit_text(&e, &[])) })
            }
            Err(_) => {
                self.metrics.error();
                self.discard(&conn);
                Err(QueryError { error: no_answer("query", QUERY_TIMEOUT, &self.spec.description), code: None })
            }
        }
    }
}

/// A failed [`Pool::query_coded`]: the error, and the SQLSTATE when the
/// server reported it.
pub(crate) struct QueryError {
    pub error: PgError,
    pub code: Option<tokio_postgres::error::SqlState>,
}

/// Receives what the `LISTEN` connection gets.
pub(crate) trait ListenSink: Send + Sync + 'static {
    fn notification(&self, channel: &str, payload: &str);
    /// The connection is up and every channel is listened to (again);
    /// `reconnected` is false for the first connection.
    fn connected(&self, _reconnected: bool) {}
    /// `channels` are listened to on the current connection (after each
    /// `LISTEN`/`UNLISTEN` round).
    fn listening(&self, _channels: &BTreeSet<String>) {}
    /// The connection is gone: nothing is listened to until it is back.
    fn lost(&self) {}
}

#[derive(Default)]
struct ListenState {
    /// Channels to listen to.
    desired: BTreeSet<String>,
    /// Channels listened to on the current connection.
    confirmed: BTreeSet<String>,
    connected: bool,
}

struct ListenShared {
    state: Mutex<ListenState>,
    changed: Condvar,
    wake: Notify,
}

impl ListenShared {
    fn lock(&self) -> std::sync::MutexGuard<'_, ListenState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The dedicated `LISTEN` connection.
pub(crate) struct Listener {
    shared: Arc<ListenShared>,
    stop: CancellationToken,
}

impl Listener {
    /// Starts listening to `channels` in the background.
    pub fn start(
        spec: Arc<ConnectSpec>,
        app: &str,
        channels: impl IntoIterator<Item = String>,
        sink: Arc<dyn ListenSink>,
        metrics: Metrics,
        log: Logger,
    ) -> Self {
        let shared = Arc::new(ListenShared {
            state: Mutex::new(ListenState { desired: channels.into_iter().collect(), ..Default::default() }),
            changed: Condvar::new(),
            wake: Notify::new(),
        });
        let stop = CancellationToken::new();
        runtime().spawn(listen_loop(spec, app.to_owned(), shared.clone(), sink, metrics, log, stop.clone()));
        Self { shared, stop }
    }

    /// Listens to `channel` when `listen` is set; `pending` runs (with the
    /// state locked) when a connection is up and `channel` is not listened to
    /// on it yet, so a confirmation cannot come in between (D-105).
    pub fn listen_tracked(&self, channel: &str, listen: bool, pending: impl FnOnce()) {
        let mut st = self.shared.lock();
        let added = listen && st.desired.insert(channel.to_owned());
        if st.connected && !st.confirmed.contains(channel) {
            pending();
        }
        drop(st);
        if added {
            self.shared.wake.notify_one();
        }
    }

    /// Stops listening to `channel`: the connection's next round sends the
    /// `UNLISTEN` (this does not wait for it), and waits for the channel
    /// ([`ListenWaiter::wait_listening`]) end at once.
    pub fn unlisten(&self, channel: &str) {
        if self.shared.lock().desired.remove(channel) {
            self.shared.changed.notify_all();
            self.shared.wake.notify_one();
        }
    }

    /// A handle to wait on the connection's state without holding any lock.
    pub fn waiter(&self) -> ListenWaiter {
        ListenWaiter(self.shared.clone())
    }

    pub fn shutdown(&self) {
        self.stop.cancel();
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Waits for a [`Listener`]'s state (cheap to clone; holds no lock).
#[derive(Clone)]
pub(crate) struct ListenWaiter(Arc<ListenShared>);

impl ListenWaiter {
    /// Waits up to `timeout` until `channel` is listened to (across
    /// reconnects); false at once when it is not wanted.
    pub fn wait_listening(&self, channel: &str, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        blocking::wait(|| {
            let mut st = self.0.lock();
            loop {
                if st.confirmed.contains(channel) {
                    return true;
                }
                if !st.desired.contains(channel) {
                    return false;
                }
                let now = Instant::now();
                if now >= deadline {
                    return false;
                }
                st = self.0.changed.wait_timeout(st, deadline - now).unwrap_or_else(PoisonError::into_inner).0;
            }
        })
    }

    /// Waits up to `timeout` until connected with every channel listened to.
    pub fn wait_ready(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        blocking::wait(|| {
            let mut st = self.0.lock();
            loop {
                if st.connected && st.confirmed == st.desired {
                    return true;
                }
                let now = Instant::now();
                if now >= deadline {
                    return false;
                }
                st = self.0.changed.wait_timeout(st, deadline - now).unwrap_or_else(PoisonError::into_inner).0;
            }
        })
    }
}

/// `LISTEN "a"; UNLISTEN "b"` bringing `confirmed` to `desired`.
fn sync_sql(desired: &BTreeSet<String>, confirmed: &BTreeSet<String>) -> String {
    let mut sql = String::new();
    for c in desired.difference(confirmed) {
        sql.push_str(&format!("LISTEN {};", super::quote(c)));
    }
    for c in confirmed.difference(desired) {
        sql.push_str(&format!("UNLISTEN {};", super::quote(c)));
    }
    sql
}

/// The statements bringing the connection to the desired channels, and the
/// desired set they reach. Channels about to be unlistened leave `confirmed`
/// first, so nothing waits on a channel while its `UNLISTEN` is in flight.
fn begin_sync(st: &mut ListenState) -> (String, BTreeSet<String>) {
    let sql = sync_sql(&st.desired, &st.confirmed);
    let desired = st.desired.clone();
    st.confirmed.retain(|c| desired.contains(c));
    (sql, desired)
}

/// Records a sync round's channels (`desired` as [`begin_sync`] took it) as
/// listened to on a connection that is up; true when they are every channel
/// desired now, false when the desired set changed while the round was in
/// flight.
fn end_sync(st: &mut ListenState, desired: &BTreeSet<String>) -> bool {
    st.confirmed.clone_from(desired);
    st.connected = true;
    st.desired == *desired
}

/// The `LISTEN` connection's reconnect schedule.
#[derive(Default)]
struct Reconnects {
    /// Attempts made since the last connection that stayed up.
    attempt: u32,
    /// While the attempt in progress was started before it was due, because
    /// Postgres answered a check: when it was due.
    early: Option<tokio::time::Instant>,
}

impl Reconnects {
    /// When the next attempt is due after a failure at `now`, and whether its
    /// wait is checked: only after a connection attempt failed (`unreachable`),
    /// as a connection that was up and was lost says Postgres answers, and a
    /// check would cut short the backoff of a server that keeps closing
    /// sessions. An attempt started early that failed before it was due is
    /// not counted: the wait for it goes on, without checks.
    fn next(&mut self, now: tokio::time::Instant, unreachable: bool) -> (tokio::time::Instant, bool) {
        match self.early.take() {
            Some(due) if now < due => (due, false),
            _ => {
                let delay = backoff(self.attempt);
                self.attempt = self.attempt.saturating_add(1);
                (now + delay, unreachable)
            }
        }
    }

    /// Waits for the attempt due at `due`, checking whether Postgres answers
    /// (on a connection named `check`) when `probing`; false when stopping.
    async fn wait(
        &mut self,
        due: tokio::time::Instant,
        probing: bool,
        spec: &ConnectSpec,
        check: &str,
        stop: &CancellationToken,
        log: &Logger,
    ) -> bool {
        match wait_for_retry(due, stop, probing, || spec.answers(check)).await {
            Wake::Stop => false,
            Wake::Due => true,
            Wake::Answered => {
                log_info!(log, "Postgres answers, reconnecting the LISTEN connection before the scheduled attempt");
                self.early = Some(due);
                true
            }
        }
    }
}

/// The milliseconds until `due`, for the logs.
fn millis_until(due: tokio::time::Instant) -> i64 {
    i64::try_from(due.saturating_duration_since(tokio::time::Instant::now()).as_millis()).unwrap_or(i64::MAX)
}

async fn listen_loop(
    spec: Arc<ConnectSpec>,
    app: String,
    shared: Arc<ListenShared>,
    sink: Arc<dyn ListenSink>,
    metrics: Metrics,
    log: Logger,
    stop: CancellationToken,
) {
    let check = format!("{app} check");
    let mut reconnects = Reconnects::default();
    let mut ever_connected = false;
    loop {
        let client = tokio::select! {
            biased;
            () = stop.cancelled() => return,
            c = spec.connect_listening(&app, sink.clone()) => c,
        };
        let (client, ended) = match client {
            Ok(c) => c,
            Err(e) => {
                metrics.error();
                let (due, probing) = reconnects.next(tokio::time::Instant::now(), true);
                log_warn!(log, "failed to connect the LISTEN connection, retrying", "error" => e.0, "retry_in_ms" => millis_until(due));
                if !reconnects.wait(due, probing, &spec, &check, &stop, &log).await {
                    return;
                }
                continue;
            }
        };
        let connected_at = Instant::now();
        let reconnected = ever_connected;
        if reconnected {
            metrics.reconnect();
            log_info!(log, "LISTEN connection restored");
        }
        ever_connected = true;

        let lost = serve(&client, &ended, &shared, sink.as_ref(), spec.keepalive, &stop, reconnected).await;
        {
            let mut st = shared.lock();
            st.connected = false;
            st.confirmed.clear();
        }
        shared.changed.notify_all();
        sink.lost();
        let Some(reason) = lost else { return };
        metrics.error();
        // Only a connection that stayed up resets the backoff, so a server
        // that closes sessions right after they connect isn't hammered.
        if connected_at.elapsed() >= STABLE_CONNECTION {
            reconnects.attempt = 0;
        }
        let (due, probing) = reconnects.next(tokio::time::Instant::now(), false);
        log_error!(log, "LISTEN connection lost, reconnecting", "error" => reason, "retry_in_ms" => millis_until(due));
        if !reconnects.wait(due, probing, &spec, &check, &stop, &log).await {
            return;
        }
    }
}

/// The heartbeat waits for its answer up to the keepalive interval (at most
/// [`QUERY_TIMEOUT`]).
fn heartbeat_timed_out(wait: Duration) -> String {
    format!("heartbeat (SELECT 1) timed out after {} (at most --postgres_keepalive_interval)", seconds(wait))
}

/// Runs one connection: keeps `LISTEN` in sync with the desired channels and
/// sends heartbeats (the connection task forwards notifications). Returns why it ended (`None`:
/// stopped).
async fn serve(
    client: &Client,
    ended: &Ended,
    shared: &ListenShared,
    sink: &dyn ListenSink,
    keepalive: Option<Duration>,
    stop: &CancellationToken,
    reconnected: bool,
) -> Option<String> {
    let mut announced = false;
    let mut next_ping = keepalive.map(|k| tokio::time::Instant::now() + k);
    loop {
        let (sql, desired) = begin_sync(&mut shared.lock());
        if !sql.is_empty() {
            match tokio::time::timeout(QUERY_TIMEOUT, client.batch_execute(&sql)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return Some(ended.explain(&e).await),
                Err(_) => return Some(format!("LISTEN timed out after {}", seconds(QUERY_TIMEOUT))),
            }
        }
        let complete = end_sync(&mut shared.lock(), &desired);
        shared.changed.notify_all();
        sink.listening(&desired);
        if !announced {
            // The connection is announced (pub/sub catches up from then on)
            // once every channel desired is listened to: one added while the
            // first round was in flight gets its round first.
            if !complete {
                continue;
            }
            announced = true;
            sink.connected(reconnected);
        }
        let ping = async {
            match next_ping {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = stop.cancelled() => return None,
            reason = ended.wait() => return Some(reason),
            () = shared.wake.notified() => {}
            () = ping => {
                let wait = keepalive.unwrap_or(QUERY_TIMEOUT).min(QUERY_TIMEOUT);
                match tokio::time::timeout(wait, client.simple_query("SELECT 1")).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => return Some(ended.explain(&e).await),
                    Err(_) => return Some(heartbeat_timed_out(wait)),
                }
                next_ping = keepalive.map(|k| tokio::time::Instant::now() + k);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sslmode_is_taken_out_of_uris() {
        let p = parse_url("postgres://u:p@db:5432/app?sslmode=verify-full&application_name=x").unwrap();
        assert_eq!(SslMode::VerifyFull, p.sslmode);
        assert_eq!("postgres://u:p@db:5432/app?application_name=x&sslmode=require", p.conninfo);

        let p = parse_url("postgresql://db/app?sslrootcert=%2Fetc%2Fca.pem&sslmode=verify-ca").unwrap();
        assert_eq!((SslMode::VerifyCa, Some("/etc/ca.pem".to_owned())), (p.sslmode, p.sslrootcert));

        let p = parse_url("postgres://db/app").unwrap();
        assert_eq!((SslMode::Prefer, "postgres://db/app?sslmode=prefer"), (p.sslmode, p.conninfo.as_str()));

        let p = parse_url("postgres://db/app?sslmode=disable").unwrap();
        assert_eq!(SslMode::Disable, p.sslmode);

        assert!(parse_url("postgres://db/app?sslmode=bogus").is_err());
    }

    /// In the parameters Cabby reads from a URI, a `%` that two hex digits do
    /// not follow stays as written, as tokio-postgres keeps it in the others.
    #[test]
    fn uri_parameters_keep_a_percent_without_two_hex_digits() {
        let root = |url: &str| parse_url(url).unwrap().sslrootcert.unwrap();
        assert_eq!("/c a.pem", root("postgres://db/app?sslrootcert=/c%20a.pem"));
        assert_eq!("/ca%+1.pem", root("postgres://db/app?sslrootcert=/ca%+1.pem"));
        assert_eq!("/ca%zz%4", root("postgres://db/app?sslrootcert=/ca%zz%4"));
    }

    #[test]
    fn sslmode_is_taken_out_of_key_value_strings() {
        let p = parse_url("host=db user=u password=p dbname=app sslmode=verify-full sslrootcert=/ca.pem").unwrap();
        assert_eq!(SslMode::VerifyFull, p.sslmode);
        assert_eq!(Some("/ca.pem".to_owned()), p.sslrootcert);
        assert_eq!("host=db user=u password=p dbname=app sslmode=require", p.conninfo);
    }

    fn parsed(url: &str) -> (SslMode, tokio_postgres::Config) {
        let (p, config) = parse(url).unwrap_or_else(|e| panic!("{url}: {e}"));
        (p.sslmode, config)
    }

    #[test]
    fn passwords_with_reserved_characters_parse() {
        let (mode, c) = parsed("postgres://u:pa?ss/w@rd@db:5432/app?sslmode=verify-full");
        assert_eq!(SslMode::VerifyFull, mode);
        assert_eq!(Some("u"), c.get_user());
        assert_eq!(Some(&b"pa?ss/w@rd"[..]), c.get_password());
        assert_eq!("db:5432/app", describe(&c));

        let (mode, c) = parsed("postgres://u:p%40ss@db/app");
        assert_eq!(SslMode::Prefer, mode);
        assert_eq!(Some(&b"p@ss"[..]), c.get_password());
    }

    #[test]
    fn quoted_key_value_strings_parse() {
        let (mode, c) = parsed(
            r"host=db password='with space \'quote\'' dbname = app sslmode='verify-ca' sslrootcert='/etc/my ca.pem'",
        );
        assert_eq!(SslMode::VerifyCa, mode);
        assert_eq!(Some(&b"with space 'quote'"[..]), c.get_password());
        assert_eq!(Some("app"), c.get_dbname());
        let p = parse_url(r"host=db sslrootcert='/etc/my ca.pem'").unwrap();
        assert_eq!(Some("/etc/my ca.pem".to_owned()), p.sslrootcert);
    }

    fn spec(url: &str) -> Result<ConnectSpec, String> {
        let mut c = PostgresConfig::new();
        c.url = url.into();
        c.tls_verify = false;
        ConnectSpec::from_config(&c, "--pubsub=postgres")
    }

    #[test]
    fn other_schemes_are_rejected_without_echoing_the_url() {
        for url in [
            "postgis://u:s3cret@db/app",
            "postgress://u:s3cret@db/app?sslmode=require",
            "jdbc:postgresql://u:s3cret@db/app",
        ] {
            let err = spec(url).err().unwrap_or_else(|| panic!("{url} was accepted"));
            assert_eq!("invalid --postgres_url: the scheme must be postgres:// or postgresql://", err, "{url}");
        }
    }

    #[test]
    fn errors_never_echo_the_connection_string() {
        for url in [
            "u:s3cret@host",
            "host=db user=u password=my s3cret dbname=app",
            "host=db password='s3cret dbname=app",
            "postgres://u:s3cret@db:54a32/app",
            "postgres://u:s3cret@db/app?connect_timeout=s3cret",
            "postgres://u:s3cret@db:5432/app?sslmode=require&bogus=s3cret",
            "postgres://u:s3cret@db/app?sslmode=s3cret",
        ] {
            let err = spec(url).err().unwrap_or_else(|| panic!("{url} was accepted"));
            assert!(err.starts_with("invalid --postgres_url"), "{url}: {err}");
            assert!(!err.contains("s3cret") && !err.contains("u:"), "{url}: {err}");
        }
    }

    /// Every connection string from the review: accepted or not, neither the
    /// description nor the error shows a secret or the user name.
    #[test]
    fn no_connection_string_leaks_into_messages() {
        let cases = [
            "postgres://u:s3cret@[::1]:5433/app",
            "postgres://u:s3cret@h1:5432,h2:5433/app?target_session_attrs=read-write",
            "postgres://u:s3cret@db/app?options=-c%20statement_timeout%3D5s",
            "postgres:///app?host=/var/run/postgresql&user=u&password=s3cret",
            "postgres://db/app?user=u&password=s3cret/x?y",
            "postgres://u@db/app?password=s3cret",
            "postgres://u:s3cret@db/app?bogus=1",
            "postgres://u:s3cret@db:notaport/app",
            "host=db password='s3 cret' dbname=app sslmode = verify-full",
            "host=db password='s3cret dbname=app",
            "host=db password=s3cret dbname",
            "host=db user=u password=s3cret dbname=app sslmode=nope",
            "host=db user=u password=s3cret dbname=app bogus=1",
            "postgis://u:s3cret@db/app?sslmode=require",
            "u:s3cret@db/app",
            "host=db user=u password=s3cret, dbname=app port=x",
            "postgres://db/app?user=u&password=p@s3cret",
            "postgres://db:5432/app?user=u&password=s3cret&application_name=a@b",
            "postgres://u:s3cret@db/app?options=-c%20search_path%3Da@b",
            "postgres://u:s3cret@db/app@x",
            "postgres://u:s3cret@db/app?port=abc",
        ];
        for url in cases {
            let shown = match spec(url) {
                Ok(s) => s.description,
                Err(e) => e,
            };
            assert!(!shown.contains("s3cret") && !shown.contains("s3 cret") && !shown.contains("u:"), "{url}: {shown}");
        }
    }

    /// A key/value string is no URI because a value contains `://`; before,
    /// it was refused with the URI scheme error.
    #[test]
    fn key_value_strings_may_contain_a_scheme_separator() {
        let s = spec("host=db user=u password=a://s3cret dbname=app").unwrap();
        assert_eq!(Some(&b"a://s3cret"[..]), s.config.get_password());
        assert_eq!(Some("u"), s.config.get_user());
        let s = spec("host=db application_name='cabby://worker' sslmode=disable").unwrap();
        assert_eq!(Some("cabby://worker"), s.config.get_application_name());
    }

    #[test]
    fn the_scheme_is_case_insensitive() {
        let s = spec("POSTGRES://u:s3cret@db/app").unwrap();
        assert_eq!("db:5432/app", s.description);
        let s = spec("PostgreSQL://u:s3cret@db/app").unwrap();
        assert_eq!("db:5432/app", s.description);
    }

    /// D-210: everything from the first quote character to the last is left
    /// out, so a quote inside a quoted value does not end it early.
    #[test]
    fn sanitize_leaves_out_all_that_is_quoted() {
        assert_eq!("invalid value for `\u{2026}`: x", sanitize("invalid value for `port`: x"));
        assert_eq!("database \"\u{2026}\" does not exist", sanitize("database \"Qx7m\"Zp9L`wK4j\" does not exist"));
        assert_eq!("unterminated `\u{2026}", sanitize("unterminated `Qx7m Zp9L"));
        assert_eq!("nothing quoted", sanitize("nothing quoted"));
    }

    /// Pins D-210: when the description is hidden, what the server's error
    /// quotes (here the database name, part of the password) is left out of
    /// the connection error. A server that answers the startup message with
    /// an error stands in for Postgres.
    #[tokio::test]
    async fn deviation_d210_a_hidden_url_leaves_the_server_error_quotes_out() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut len = [0u8; 4];
            sock.read_exact(&mut len).await.unwrap();
            let mut startup = vec![0u8; u32::from_be_bytes(len) as usize - 4];
            sock.read_exact(&mut startup).await.unwrap();
            let mut fields = Vec::new();
            for (code, value) in [
                (b'S', "FATAL"),
                (b'V', "FATAL"),
                (b'C', "3D000"),
                (b'M', "database \"Qx7m@Zp9L\"wK4j\" does not exist"),
            ] {
                fields.push(code);
                fields.extend_from_slice(value.as_bytes());
                fields.push(0);
            }
            fields.push(0);
            let mut reply = vec![b'E'];
            reply.extend_from_slice(&(fields.len() as u32 + 4).to_be_bytes());
            reply.extend_from_slice(&fields);
            sock.write_all(&reply).await.unwrap();
        });

        let s = spec(&format!("postgres://u:pw@127.0.0.1:{port}/Qx7m@Zp9L?sslmode=disable")).unwrap();
        assert_eq!("***", s.description);
        let Err(PgError(err)) = s.connect("cabby").await else { panic!("the server refuses") };
        assert_eq!("failed to connect to ***: FATAL: database \"\u{2026}\" does not exist", err);
    }

    /// A check cut off while it waits for Postgres's answer closes its
    /// connection. A server that takes the connection and never answers
    /// `SELECT 1` stands in for Postgres, and sees the connection end.
    #[tokio::test]
    async fn a_check_cut_off_waiting_for_the_answer_closes_its_connection() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut len = [0u8; 4];
            sock.read_exact(&mut len).await.unwrap();
            let mut startup = vec![0u8; u32::from_be_bytes(len) as usize - 4];
            sock.read_exact(&mut startup).await.unwrap();
            // AuthenticationOk, ReadyForQuery.
            sock.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await.unwrap();
            // The query, unanswered, until the connection ends.
            let mut buf = [0u8; 1024];
            while sock.read(&mut buf).await.is_ok_and(|n| n > 0) {}
        });

        let s = spec(&format!("postgres://u@127.0.0.1:{port}/app?sslmode=disable")).unwrap();
        let check = tokio::time::timeout(Duration::from_millis(300), s.answers("cabby check")).await;
        assert!(check.is_err(), "the server does not answer");
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("the connection ends with the check")
            .unwrap();
    }

    #[test]
    fn credentials_in_the_query_stay_out_of_the_host() {
        let s = spec("postgres://db/app?user=u&password=s3cret@x").unwrap();
        // An `@` in the query: what it names may be part of a password (D-210).
        assert_eq!("***", s.description);
        assert_eq!(Some(&b"s3cret@x"[..]), s.config.get_password());
        assert_eq!(Some("u"), s.config.get_user());
    }

    #[test]
    fn descriptions_never_show_the_user_name() {
        let s = spec("host=db user=cabby_user password=s3cret").unwrap();
        assert_eq!("db:5432/", s.description);
        let s = spec("postgres://cabby_user:s3cret@db").unwrap();
        assert!(!s.description.contains("cabby_user"), "{}", s.description);
    }

    #[test]
    fn verification_is_secure_by_default() {
        assert_eq!(Verify::Full, verification(SslMode::Require, true));
        assert_eq!(Verify::Full, verification(SslMode::Prefer, true));
        assert_eq!(Verify::None, verification(SslMode::Require, false));
        assert_eq!(Verify::Full, verification(SslMode::VerifyFull, false), "explicit verify-full wins");
        assert_eq!(Verify::Chain, verification(SslMode::VerifyCa, false));
    }

    #[test]
    fn descriptions_never_contain_credentials() {
        let mut c = PostgresConfig::new();
        for url in [
            "postgres://cabby:s3cret@db.internal:6432/app?sslmode=disable",
            "postgres://cabby@db.internal:6432/app?password=s3cret&sslmode=disable",
            "host=db.internal port=6432 user=cabby password=s3cret dbname=app sslmode=disable",
        ] {
            c.url = url.into();
            let spec = ConnectSpec::from_config(&c, "--pubsub=postgres").unwrap();
            assert_eq!("db.internal:6432/app", spec.description, "{url}");
            assert!(!spec.description.contains("s3cret") && !spec.description.contains("cabby"));
        }
    }

    #[test]
    fn errors_never_contain_credentials() {
        let mut c = PostgresConfig::new();
        c.url = "postgres://cabby:s3cret@db/app?bogus_option=1".into();
        let err = ConnectSpec::from_config(&c, "--pubsub=postgres").err().unwrap();
        assert!(err.starts_with("invalid --postgres_url"), "{err}");
        assert!(!err.contains("s3cret"), "{err}");

        c.url = "postgres://cabby:s3cret@db/app?sslmode=nope".into();
        let err = ConnectSpec::from_config(&c, "--pubsub=postgres").err().unwrap();
        assert!(!err.contains("s3cret"), "{err}");
    }

    #[test]
    fn an_empty_url_is_reported_with_the_flag() {
        let err = ConnectSpec::from_config(&PostgresConfig::new(), "--broker=postgres").err().unwrap();
        assert_eq!(
            "--broker=postgres needs a connection URL: set --postgres_url, CABBY_POSTGRES_URL or [postgres] url",
            err
        );
    }

    #[test]
    fn a_missing_ca_file_is_reported() {
        let mut c = PostgresConfig::new();
        c.url = "postgres://db/app?sslmode=verify-full".into();
        c.tls_ca_cert_path = "/nonexistent/ca.pem".into();
        let err = ConnectSpec::from_config(&c, "--pubsub=postgres").err().unwrap();
        assert!(err.contains("--postgres_tls_ca_cert_path"), "{err}");
    }

    #[test]
    fn ca_errors_name_where_the_path_came_from() {
        let mut c = PostgresConfig::new();
        c.url = "postgres://db/app?sslmode=verify-full&sslrootcert=/nonexistent/url-ca.pem".into();
        let err = ConnectSpec::from_config(&c, "--pubsub=postgres").err().unwrap();
        assert!(err.contains("sslrootcert in --postgres_url") && err.contains("/nonexistent/url-ca.pem"), "{err}");

        c.tls_ca_cert_path = "/nonexistent/flag-ca.pem".into();
        let err = ConnectSpec::from_config(&c, "--pubsub=postgres").err().unwrap();
        assert!(err.contains("--postgres_tls_ca_cert_path") && err.contains("/nonexistent/flag-ca.pem"), "{err}");
    }

    #[test]
    fn sslrootcert_system_means_the_system_roots() {
        let p = parse_url("postgres://db/app?sslmode=verify-full&sslrootcert=system").unwrap();
        assert_eq!(None, ca_file(&PostgresConfig::new(), &p));
        let p = parse_url("host=db sslrootcert=system").unwrap();
        assert_eq!(None, ca_file(&PostgresConfig::new(), &p));
    }

    #[test]
    fn missing_system_roots_name_the_settings() {
        let err = roots(Vec::new(), None).err().unwrap();
        assert!(err.contains("--postgres_tls_ca_cert_path") && err.contains("--postgres_tls_verify=false"), "{err}");
    }

    #[test]
    fn sslmode_disable_needs_no_roots() {
        let mut c = PostgresConfig::new();
        c.url = "postgres://db/app?sslmode=disable".into();
        c.tls_ca_cert_path = "/nonexistent/ca.pem".into();
        assert!(ConnectSpec::from_config(&c, "--pubsub=postgres").is_ok(), "no TLS: no CA is read");
    }

    #[test]
    fn listen_sync_quotes_channels() {
        let desired: BTreeSet<String> = ["a_1".to_owned(), "a_cmd".to_owned()].into();
        let confirmed: BTreeSet<String> = ["a_2".to_owned(), "a_cmd".to_owned()].into();
        assert_eq!("LISTEN \"a_1\";UNLISTEN \"a_2\";", sync_sql(&desired, &confirmed));
    }

    #[test]
    fn unlistened_channels_leave_confirmed_before_the_unlisten_is_sent() {
        let mut st = ListenState {
            desired: ["a".to_owned()].into(),
            confirmed: ["a".to_owned(), "b".to_owned()].into(),
            connected: true,
        };
        let (sql, desired) = begin_sync(&mut st);
        assert_eq!("UNLISTEN \"b\";", sql);
        let only_a: BTreeSet<String> = ["a".to_owned()].into();
        assert_eq!(only_a, st.confirmed, "b is no longer reported as listened to");
        assert_eq!(only_a, desired);
    }

    /// A channel desired while a sync round is in flight (a stream subscribed
    /// as the connection comes back) makes the round incomplete: the
    /// connection is announced as up, and pub/sub catches up, once a further
    /// round has listened to it as well.
    #[test]
    fn a_channel_added_during_a_sync_round_needs_a_further_round() {
        let mut st = ListenState { desired: ["a".to_owned()].into(), ..Default::default() };
        let (sql, desired) = begin_sync(&mut st);
        assert_eq!("LISTEN \"a\";", sql);
        st.desired.insert("b".to_owned());

        assert!(!end_sync(&mut st, &desired), "b is not listened to yet");
        assert!(st.connected);
        assert_eq!(desired, st.confirmed);

        let (sql, desired) = begin_sync(&mut st);
        assert_eq!("LISTEN \"b\";", sql);
        assert!(end_sync(&mut st, &desired));
        assert_eq!(st.desired, st.confirmed);
    }

    /// Unlistening a channel wakes whoever waits for it to be listened to:
    /// the wait ends at once, the channel being no longer wanted, even while
    /// the connection is down. Before, the wait went on until the connection
    /// was back or for its whole timeout.
    #[test]
    fn an_unlisten_ends_the_waits_for_the_channel() {
        struct Ignore;
        impl ListenSink for Ignore {
            fn notification(&self, _channel: &str, _payload: &str) {}
        }
        // Nothing listens on the port: the connection stays down.
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let mut c = PostgresConfig::new();
        c.url = format!("postgres://u@127.0.0.1:{port}/db?sslmode=disable");
        let spec = Arc::new(ConnectSpec::from_config(&c, "test").unwrap());
        let listener =
            Listener::start(spec, "test", ["a".to_owned()], Arc::new(Ignore), Metrics::none(), Logger::default());

        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = listener.waiter();
        std::thread::spawn(move || tx.send(waiter.wait_listening("a", Duration::from_secs(60))));
        // Gives the waiter time to start waiting: had it not yet, it would
        // return at once and the test would show nothing.
        std::thread::sleep(Duration::from_millis(200));
        listener.unlisten("a");

        assert_eq!(Ok(false), rx.recv_timeout(Duration::from_secs(5)), "the wait ends: `a` is not wanted");
    }

    #[test]
    fn a_full_inbox_drops_and_counts() {
        let registry = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let (inbox, mut rx) = Inbox::new(2, Metrics::register(registry.clone()), Logger::default());
        for i in 0..5 {
            inbox.push(i);
        }
        assert_eq!(3, registry.counter(super::super::DROPPED).unwrap().value());
        assert_eq!((Ok(0), Ok(1)), (rx.try_recv(), rx.try_recv()), "the first ones are kept");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn a_cancelled_connect_frees_its_slot() {
        // A server that accepts connections and never answers.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for s in listener.incoming().flatten() {
                held.push(s);
            }
        });
        let mut c = PostgresConfig::new();
        c.url = format!("postgres://u@127.0.0.1:{port}/db?sslmode=disable");
        let pool = Pool::new(Arc::new(ConnectSpec::from_config(&c, "test").unwrap()), "test", 1, Metrics::none());
        let p = pool.clone();
        let connecting = block_on(async move {
            let far = tokio::time::Instant::now() + Duration::from_secs(30);
            let cancelled = tokio::time::timeout(Duration::from_millis(200), p.get(far)).await;
            assert!(cancelled.is_err(), "the connect was still running");
            lock(&p.slots[0]).connecting
        });
        assert!(!connecting, "a dropped connect must free its slot");
    }

    #[test]
    fn timeouts_say_what_how_long_and_where() {
        assert_eq!(
            "query timed out after 10s: no answer from db:5432/app",
            no_answer("query", QUERY_TIMEOUT, "db:5432/app").0
        );
        assert_eq!(
            "heartbeat (SELECT 1) timed out after 1s (at most --postgres_keepalive_interval)",
            heartbeat_timed_out(Duration::from_secs(1))
        );
        assert_eq!("1.5s", seconds(Duration::from_millis(1500)));
    }

    #[test]
    fn backoff_grows_and_is_capped() {
        assert_eq!(Duration::from_millis(250), backoff(0));
        assert!(backoff(1) >= Duration::from_secs(2) && backoff(1) <= Duration::from_secs(3));
        assert!(backoff(30) <= MAX_BACKOFF);
    }

    /// Each failure counts an attempt and waits by the backoff; only waits
    /// after a failed connection attempt may be checked (`wait_for_retry`
    /// checks only those over a second).
    #[test]
    fn reconnect_attempts_follow_the_backoff() {
        let (mut r, now) = (Reconnects::default(), tokio::time::Instant::now());
        assert_eq!((now + Duration::from_millis(250), false), r.next(now, false));
        let (due, probing) = r.next(now, true);
        assert!(probing);
        assert!((Duration::from_secs(2)..=Duration::from_secs(3)).contains(&(due - now)), "{:?}", due - now);
        let (due, probing) = r.next(now, false);
        assert!(!probing, "a lost connection's wait is checked");
        assert!((Duration::from_secs(4)..=Duration::from_secs(6)).contains(&(due - now)), "{:?}", due - now);
        assert_eq!(3, r.attempt);
    }

    /// An attempt Postgres' answer started early is the scheduled one: when
    /// it fails before it was due, the wait for it goes on without checks and
    /// nothing more is counted; when it fails later, the next wait follows the
    /// backoff.
    #[test]
    fn an_early_attempt_is_the_scheduled_one() {
        let now = tokio::time::Instant::now();
        let due = now + Duration::from_secs(5);
        let mut r = Reconnects { attempt: 2, early: Some(due) };
        assert_eq!((due, false), r.next(now + Duration::from_secs(1), true));
        assert_eq!((2, None), (r.attempt, r.early));

        r.early = Some(due);
        let (next, probing) = r.next(due, true);
        assert!(probing);
        assert!((Duration::from_secs(4)..=Duration::from_secs(6)).contains(&(next - due)), "{:?}", next - due);
        assert_eq!((3, None), (r.attempt, r.early));
    }
}
