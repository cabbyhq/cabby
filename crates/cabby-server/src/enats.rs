//! Embedded NATS server (upstream package `enats`).
//!
//! Upstream links the NATS server (a Go library) into the binary. There is no
//! maintained NATS server in Rust, so Cabby runs the official `nats-server`
//! binary as a supervised child process configured from [`Config`] (see
//! `docs/enats.md` for the strategy and its limits). The binary is found in
//! `CABBY_NATS_SERVER_BIN` (or `CABBY_NATS_SERVER`), next to the Cabby
//! executable, or on `PATH`.

use std::ffi::OsString;
use std::io::{BufRead, BufReader, Read};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::logger::{Level, Logger};
use cabby_core::nats::client::{Credentials, go_url_credentials, url_credentials, with_url_credentials};
use cabby_core::nats::{SERVER_SCHEMES, servers_without_credentials};
use cabby_core::toml_config::{string_list, toml_quote};
use cabby_core::utils::{MessageVerifier, nanoid, redact_refused_listed_url};
use cabby_core::{log_at, log_debug, log_error, log_warn};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnatsError(pub String);

impl std::fmt::Display for EnatsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for EnatsError {}

/// Upstream `enats.Config`. `Default` is Go's zero value (`var c Config`), which
/// upstream tests use directly; defaults come from [`Config::new`].
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Config {
    pub enabled: bool,
    pub debug: bool,
    pub trace: bool,
    pub name: String,
    pub service_addr: String,
    /// Application key supplied by the runner, never printed or read from this section.
    pub secret_base: String,
    pub cluster_addr: String,
    pub cluster_name: String,
    pub gateway_addr: String,
    pub gateway_advertise: String,
    pub gateways: Vec<String>,
    pub routes: Vec<String>,
    pub jetstream: bool,
    pub store_dir: String,
    /// Seconds.
    pub jetstream_ready_timeout: i64,
    /// Bytes; 0 means the server default.
    pub max_payload: i64,
}

/// The addresses without credentials (D-217).
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Every field, so that a new one is shown on purpose.
        let Self {
            enabled,
            debug,
            trace,
            name,
            service_addr,
            secret_base: _,
            cluster_addr,
            cluster_name,
            gateway_addr,
            gateway_advertise,
            gateways,
            routes,
            jetstream,
            store_dir,
            jetstream_ready_timeout,
            max_payload,
        } = self;
        let (shown, all) = (shown_addr, shown_addrs);
        f.debug_struct("Config")
            .field("enabled", enabled)
            .field("debug", debug)
            .field("trace", trace)
            .field("name", name)
            .field("service_addr", &shown(service_addr))
            .field("cluster_addr", &shown(cluster_addr))
            .field("cluster_name", cluster_name)
            .field("gateway_addr", &shown(gateway_addr))
            .field("gateway_advertise", &shown(gateway_advertise))
            .field("gateways", &all(gateways))
            .field("routes", &all(routes))
            .field("jetstream", jetstream)
            .field("store_dir", store_dir)
            .field("jetstream_ready_timeout", jetstream_ready_timeout)
            .field("max_payload", max_payload)
            .finish()
    }
}

/// An address of the configuration (a route, a gateway's, ...) as texts show
/// it: without credentials (D-217).
fn shown_addr(addr: &str) -> String {
    servers_without_credentials(addr)
}

/// Addresses of the configuration as texts show them ([`shown_addr`]).
fn shown_addrs(addrs: &[String]) -> Vec<String> {
    addrs.iter().map(|a| shown_addr(a)).collect()
}

/// The line that logs a started server: its address without credentials
/// (D-217).
pub fn started_message(service_addr: &str) -> String {
    format!("Embedded NATS server started: {}", servers_without_credentials(service_addr))
}

/// The credentials of the service address `addr`, which the server requires
/// of clients (D-217); none without. Credentials that cannot be read (an `@`
/// in the address, but none read from it, a `,` in it, or credentials
/// Cabby's clients read otherwise from the address), that the server
/// would not require (an empty token, a password with an empty user) or
/// would read as a bcrypt hash are an error, which names no secret.
fn required_credentials(addr: &str) -> Result<Option<Credentials>, EnatsError> {
    let refused = |why: &str| {
        EnatsError(format!(
            "invalid credentials in the embedded NATS service address {}: {why}",
            servers_without_credentials(addr)
        ))
    };
    // Credentials that cannot be read leave no part of the address that is
    // known not to be part of them: the error names none.
    let unreadable = || {
        EnatsError(
            "invalid credentials in the embedded NATS service address (--enats_addr): they can't be read; \
             percent-encode special characters in them"
                .into(),
        )
    };
    let credentials = go_url_credentials(addr);
    let secret = match &credentials {
        None if addr.contains('@') => return Err(unreadable()),
        // A comma would make it a list, of which clients read the first URL
        // with credentials.
        Some(_) if addr.contains(',') => return Err(unreadable()),
        None => return Ok(None),
        Some(Credentials::Token(token)) if token.is_empty() => {
            return Err(refused("the token is empty, and the server would take clients without one"));
        }
        Some(Credentials::UserPassword(user, _)) if user.is_empty() => {
            return Err(refused("the user is empty, and the server would take clients without credentials"));
        }
        // Cabby's clients would present others ([`url_credentials`]): the
        // server would refuse them.
        Some(_) if url_credentials(addr) != credentials => return Err(unreadable()),
        Some(Credentials::Token(secret) | Credentials::UserPassword(_, secret)) => secret,
    };
    if is_bcrypt_hash(secret) {
        return Err(refused(
            "it begins like a bcrypt hash ($2a$10$...), and the server would compare clients' credentials \
             with it as with a hash",
        ));
    }
    Ok(credentials)
}

// nats-server accepts only user/password authorization for routes and
// gateways. Token URLs use a fixed user and carry the token as the password.
struct PeerAuth {
    user: String,
    password: String,
    userinfo: String,
}

fn with_userinfo(url: &str, userinfo: &str) -> String {
    let (scheme, rest) = url.split_once("://").unwrap_or(("nats", url));
    let host = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
    format!("{scheme}://{userinfo}@{host}")
}

impl PeerAuth {
    fn token(password: String, encoded: &str) -> Self {
        Self { user: "cabby".into(), password, userinfo: format!("cabby:{encoded}") }
    }

    fn parse(url: &str, flag: &str) -> Result<Option<Self>, EnatsError> {
        let Some((prefix, _)) = url.rsplit_once('@') else { return Ok(None) };
        let invalid =
            || EnatsError(format!("invalid embedded NATS credentials in {flag}. Percent-encode special characters"));
        let encoded = prefix.split_once("://").map_or(prefix, |(_, s)| s);
        if encoded.contains([',', '@', '/', '?', '#']) {
            return Err(invalid());
        }
        let full = if url.contains("://") { url.to_owned() } else { format!("nats://{url}") };
        let auth = match go_url_credentials(&full).ok_or_else(invalid)? {
            Credentials::Token(token) if !token.is_empty() => Self::token(token, encoded),
            Credentials::UserPassword(user, password) if !user.is_empty() => {
                Self { user, password, userinfo: encoded.to_owned() }
            }
            _ => return Err(invalid()),
        };
        if is_bcrypt_hash(&auth.password) {
            return Err(invalid());
        }
        Ok(Some(auth))
    }

    fn write(&self, out: &mut String) {
        out.push_str(&format!(
            "  authorization: {{\n    user: {}\n    password: {}\n  }}\n",
            quote(&self.user),
            quote(&self.password)
        ));
    }
}

fn peer_urls<'a>(
    urls: impl Iterator<Item = &'a str>,
    flag: &str,
    default: Option<&PeerAuth>,
) -> Result<String, EnatsError> {
    let urls = urls
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(|url| {
            let explicit = PeerAuth::parse(url, flag)?;
            Ok(explicit.as_ref().or(default).map_or_else(|| url.to_owned(), |auth| with_userinfo(url, &auth.userinfo)))
        })
        .collect::<Result<Vec<_>, EnatsError>>()?;
    Ok(quote_list(urls.iter().map(String::as_str)))
}

/// Whether nats-server reads `secret` as a bcrypt hash: `$2`, then `a`, `b`,
/// `x` or `y`, `$`, two digits and `$` (`$2a$10$...`). nats-server 2.15
/// reads `$2$04$...`, without the letter, as a plain secret.
fn is_bcrypt_hash(secret: &str) -> bool {
    let Some(rest) = secret.strip_prefix("$2").and_then(|r| r.strip_prefix(['a', 'b', 'x', 'y'])) else {
        return false;
    };
    let bytes = rest.as_bytes();
    bytes.len() >= 4 && bytes[0] == b'$' && bytes[1..3].iter().all(u8::is_ascii_digit) && bytes[3] == b'$'
}

cabby_core::toml_section!(Config, "enats.Config" {
    "enabled" => enabled,
    "debug" => debug,
    "trace" => trace,
    "name" => name,
    "service_addr" => service_addr,
    "cluster_addr" => cluster_addr,
    "cluster_name" => cluster_name,
    "gateway_addr" => gateway_addr,
    "gateway_advertise" => gateway_advertise,
    "gateways" => gateways,
    "routes" => routes,
    "jetstream" => jetstream,
    "jetstream_store_dir" => store_dir,
    "jetstream_ready_timeout" => jetstream_ready_timeout,
    "max_payload" => max_payload,
});

impl Config {
    /// Upstream `enats.NewConfig()`.
    pub fn new() -> Self {
        Self {
            service_addr: crate::nats::DEFAULT_URL.to_owned(),
            cluster_name: "anycable-cluster".to_owned(),
            // seconds
            jetstream_ready_timeout: 30,
            ..Default::default()
        }
    }

    /// Whether the server takes clients without credentials on an address
    /// that other hosts may reach (not a loopback one). Credentials that
    /// can't be read stop its start instead.
    pub(crate) fn takes_anonymous_clients_from_other_hosts(&self) -> bool {
        matches!(required_credentials(&self.service_addr), Ok(None))
            && parse_host_port(&self.service_addr).is_ok_and(|(host, _)| !is_loopback_host(&host))
    }

    pub(crate) fn fly_client_auth(&mut self) {
        if !self.secret_base.is_empty() && !self.service_addr.contains('@') {
            let token = MessageVerifier::new(&self.secret_base).sign(b"cabby/enats/client/v1");
            self.service_addr = with_userinfo(&self.service_addr, &token);
        }
    }

    /// A listener's own credentials take precedence over the first peer
    /// with credentials. Other explicit peer URLs keep their own settings.
    fn peer_auth<'a>(
        &self,
        addr: &str,
        flag: &str,
        peers: impl Iterator<Item = &'a str>,
        peer_flag: &str,
        label: &[u8],
    ) -> Result<Option<PeerAuth>, EnatsError> {
        if let Some(auth) = PeerAuth::parse(addr, flag)? {
            return Ok(Some(auth));
        }
        for url in peers {
            if let Some(auth) = PeerAuth::parse(url.trim(), peer_flag)? {
                return Ok(Some(auth));
            }
        }
        let key = if self.secret_base.is_empty() {
            match required_credentials(&self.service_addr)? {
                Some(Credentials::Token(token)) => token,
                Some(Credentials::UserPassword(user, password)) => format!("{}:{user}:{password}", user.len()),
                None => return Ok(None),
            }
        } else {
            self.secret_base.clone()
        };
        let token = MessageVerifier::new(&key).sign(label);
        Ok(Some(PeerAuth::token(token.clone(), &token)))
    }

    fn cluster_auth(&self) -> Result<Option<PeerAuth>, EnatsError> {
        self.peer_auth(
            &self.cluster_addr,
            "--enats_cluster",
            self.routes.iter().map(String::as_str),
            "--enats_cluster_routes",
            b"cabby/enats/cluster/v1",
        )
    }

    fn gateway_auth(&self) -> Result<Option<PeerAuth>, EnatsError> {
        let urls = self.gateways.iter().filter_map(|g| g.split_once(':')).flat_map(|(_, urls)| urls.split(','));
        self.peer_auth(&self.gateway_addr, "--enats_gateway", urls, "--enats_gateways", b"cabby/enats/gateway/v1")
    }

    pub(crate) fn anonymous_warnings(&self) -> Vec<&'static str> {
        let mut warnings = Vec::new();
        if self.takes_anonymous_clients_from_other_hosts() {
            warnings.push(ANONYMOUS_CLIENTS_FROM_OTHER_HOSTS);
        }
        let exposed = |addr: &str| {
            !self.cluster_name.is_empty()
                && !addr.is_empty()
                && parse_host_port(addr).is_ok_and(|(host, _)| !is_loopback_host(&host))
        };
        if exposed(&self.cluster_addr) && matches!(self.cluster_auth(), Ok(None)) {
            warnings.push("Embedded NATS cluster accepts connections without credentials on a non-loopback address. Set --enats_cluster credentials or --secret");
        }
        if exposed(&self.gateway_addr) && matches!(self.gateway_auth(), Ok(None)) {
            warnings.push("Embedded NATS gateway accepts connections without credentials on a non-loopback address. Set --enats_gateway credentials or --secret");
        }
        warnings
    }

    pub fn to_toml(&self) -> String {
        fn flag(out: &mut String, key: &str, on: bool) {
            out.push_str(if on { "" } else { "# " });
            out.push_str(key);
            out.push_str(" = true\n");
        }
        fn optional(out: &mut String, key: &str, value: &str) {
            if value.is_empty() {
                out.push_str(&format!("# {key} = \"\"\n"));
            } else {
                out.push_str(&format!("{key} = {}\n", toml_quote(value)));
            }
        }
        fn list(out: &mut String, key: &str, values: &[String]) {
            if values.is_empty() {
                out.push_str(&format!("# {key} = []\n"));
            } else {
                out.push_str(&format!("{key} = {}\n", string_list(values)));
            }
        }

        let mut out = String::new();
        flag(&mut out, "enabled", self.enabled);
        out.push_str("#\n# Verbose  logging settings\n");
        flag(&mut out, "debug", self.debug);
        flag(&mut out, "trace", self.trace);
        out.push_str("#\n# Service name\n");
        out.push_str(&format!("name = {}\n", toml_quote(&self.name)));
        out.push_str("#\n# Service address\n");
        out.push_str(&format!("service_addr = {}\n", toml_quote(&self.service_addr)));
        out.push_str("#\n# Cluster configuration\n#\n");
        optional(&mut out, "cluster_addr", &self.cluster_addr);
        if self.cluster_name.is_empty() {
            out.push_str("# cluster_name = \"\"\n");
        } else if self.cluster_addr.is_empty() {
            out.push_str(&format!("# cluster_name = {}\n", toml_quote(&self.cluster_name)));
        } else {
            out.push_str(&format!("cluster_name = {}\n", toml_quote(&self.cluster_name)));
        }
        optional(&mut out, "gateway_addr", &self.gateway_addr);
        optional(&mut out, "gateway_advertise", &self.gateway_advertise);
        list(&mut out, "gateways", &self.gateways);
        list(&mut out, "routes", &self.routes);
        out.push_str("#\n# JetStream configuration\n#\n");
        flag(&mut out, "jetstream", self.jetstream);
        optional(&mut out, "jetstream_store_dir", &self.store_dir);
        if self.jetstream {
            out.push_str(&format!("jetstream_ready_timeout = {}\n", self.jetstream_ready_timeout));
        } else {
            out.push_str(&format!("# jetstream_ready_timeout = {}\n", self.jetstream_ready_timeout));
        }
        out.push_str("#\n# Maximum message payload size\n#\n");
        if self.max_payload > 0 {
            out.push_str(&format!("max_payload = {}\n", self.max_payload));
        } else {
            out.push_str("# max_payload = 1048576\n");
        }
        out
    }

    /// Decodes TOML into `self`, keeping fields the document omits.
    pub fn decode_toml(&mut self, toml: &str) -> Result<(), EnatsError> {
        cabby_core::toml_config::decode(self, toml).map_err(|e| EnatsError(e.0))?;
        Ok(())
    }
}

/// Upstream `serverStartTimeout`: how long `start` waits for the server to
/// accept connections.
const SERVER_START_TIMEOUT: Duration = Duration::from_secs(5);
/// How long `shutdown` (and the watchdog) waits for a graceful exit before
/// killing the server.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// The warning when the server takes clients without credentials on an
/// address that is not a loopback one (D-217).
pub const ANONYMOUS_CLIENTS_FROM_OTHER_HOSTS: &str = "the embedded NATS server takes clients without credentials on an \
address other hosts may reach; put a token in --enats_addr (nats://<token>@host:port) for clients to present";
const PROBE_INTERVAL: Duration = Duration::from_millis(20);

/// `host` and `port` of a `scheme://[user@]host:port` address (upstream
/// `url.Parse` + `Hostname()`/`Port()`). A missing port is reported as `None`.
/// Errors name the address without its user and password (D-080).
pub(crate) fn parse_host_port(addr: &str) -> Result<(String, Option<u16>), EnatsError> {
    let invalid = |reason: &str| EnatsError(format!("{reason}: {}", redact_refused_listed_url(addr, &SERVER_SCHEMES)));
    let rest = addr.split_once("://").map_or(addr, |(_, r)| r);
    let rest = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let hostport = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    let (host, port) = if let Some(v6) = hostport.strip_prefix('[') {
        let (host, tail) = v6.split_once(']').ok_or_else(|| invalid("invalid address"))?;
        (host, tail.strip_prefix(':'))
    } else {
        match hostport.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (hostport, None),
        }
    };
    let port = match port.filter(|p| !p.is_empty()) {
        Some(p) => Some(p.parse::<u16>().map_err(|e| invalid(&format!("port is not valid ({e})")))?),
        None => None,
    };
    Ok((host.to_owned(), port))
}

/// Whether `host` names the loopback interface: `localhost` (any case) or a
/// loopback address.
pub(crate) fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// The host this process connects to for a server listening on `host`: a
/// server listening on every interface (an empty host, nats-server's default,
/// or an unspecified address: `0.0.0.0`, `::`, `0:0::0`) is reached on the
/// loopback address.
pub(crate) fn connect_host(host: &str) -> &str {
    match host.parse::<std::net::IpAddr>() {
        _ if host.is_empty() => "127.0.0.1",
        Ok(std::net::IpAddr::V4(ip)) if ip.is_unspecified() => "127.0.0.1",
        Ok(std::net::IpAddr::V6(ip)) if ip.is_unspecified() => "::1",
        _ => host,
    }
}

/// Who answers on `host` and `port`, on any address `host` resolves to
/// (nats-server given a host name listens on one of them, `localhost` its
/// IPv4 address, not always the first): the server named `name`, which has
/// read its configuration since the name comes from it; another process; or
/// nothing.
fn listener(host: &str, port: u16, name: &str) -> Listener {
    let Ok(addrs) = (connect_host(host), port).to_socket_addrs() else { return Listener::None };
    let mut found = Listener::None;
    for addr in addrs {
        let Ok(stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(200)) else { continue };
        if info_names(&stream, name) {
            return Listener::Ours;
        }
        found = Listener::Foreign;
    }
    found
}

/// Who answers on a server's client address ([`listener`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Listener {
    None,
    /// The server started: its `INFO` line names it.
    Ours,
    /// Another process, NATS server or not.
    Foreign,
}

/// How long a readiness probe waits for the `INFO` line a NATS server
/// sends to every client as it connects.
const INFO_TIMEOUT: Duration = Duration::from_millis(500);

/// Whether the first line read from `stream` is a NATS `INFO` line whose
/// `server_name` is `name`.
fn info_names(stream: &TcpStream, name: &str) -> bool {
    let _ = stream.set_read_timeout(Some(INFO_TIMEOUT));
    let mut line = String::new();
    BufReader::new(stream.take(64 * 1024)).read_line(&mut line).is_ok()
        && line
            .strip_prefix("INFO ")
            .and_then(|info| serde_json::from_str::<serde_json::Value>(info.trim()).ok())
            .is_some_and(|info| info["server_name"] == name)
}

/// `host:port`, with an IPv6 host in brackets (Go `net.JoinHostPort`).
fn join_host_port(host: &str, port: u16) -> String {
    if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
}

/// The client URL of a server listening on `host` and `port`.
fn client_url(host: &str, port: u16) -> String {
    format!("nats://{}", join_host_port(connect_host(host), port))
}

fn address_with_port(addr: &str, what: &str) -> Result<(String, u16), EnatsError> {
    match parse_host_port(addr) {
        Ok((host, Some(port))) => Ok((host, port)),
        Ok((_, None)) => Err(EnatsError(format!("failed to parse {what}, cause: port cannot be empty"))),
        Err(e) => Err(EnatsError(format!("failed to parse {what}, cause: {e}"))),
    }
}

/// A quoted string in the nats-server configuration format, whose escapes
/// are `\"`, `\\`, `\t`, `\n`, `\r` and `\xXX` (none of JSON's `\uXXXX`,
/// `\b` or `\f`): other control characters are written as `\xXX`.
fn quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if c.is_ascii_control() => out.push_str(&format!("\\x{:02x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn quote_list<'a>(items: impl IntoIterator<Item = &'a str>) -> String {
    format!("[{}]", items.into_iter().map(quote).collect::<Vec<_>>().join(", "))
}

/// The shared parent of the default store dirs: `nats-data` in the temp dir.
fn default_store_parent() -> PathBuf {
    std::env::temp_dir().join("nats-data")
}

/// Creates `dir` (mode 0700 on Unix) unless something is there already;
/// its parent must exist. Never follows a symlink at `dir`. Errors name
/// `dir`.
fn make_dir(dir: &Path) -> std::io::Result<()> {
    match create_new_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        created => created,
    }
}

/// Creates `dir` (mode 0700 on Unix); fails when anything is there already,
/// a symlink included, or when its parent is missing. Errors name `dir`.
fn create_new_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir).map_err(|e| std::io::Error::new(e.kind(), format!("{}: {e}", dir.display())))
}

/// Whether `name` names one entry of a directory: not empty, no path
/// separator, not `.` or `..`.
fn is_plain_name(name: &str) -> bool {
    let mut parts = Path::new(name).components();
    matches!((parts.next(), parts.next()), (Some(std::path::Component::Normal(n)), None) if n == name)
}

/// Creates the default store dir `<parent>/<name>` (`parent` is
/// `<tmp>/nats-data`, which another user may have created first). `name`
/// must be a plain directory name ([`is_plain_name`]), so the store dir
/// stays in `parent`; `parent` is created when missing and checked
/// ([`check_shared_parent`]) before anything is made in it; then the store
/// dir is made private ([`create_private_dir`]).
fn create_default_store(parent: &Path, name: &str, owner: u32) -> std::io::Result<PathBuf> {
    if !is_plain_name(name) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "server name {name:?} can't name a directory in {}; set --enats_store_dir or another --enats_server_name",
                parent.display()
            ),
        ));
    }
    make_dir(parent)?;
    check_shared_parent(parent, owner)?;
    let store = parent.join(name);
    create_private_dir(&store, owner)?;
    Ok(store)
}

/// Creates `dir` (its parent must exist) and makes it private: on Unix it
/// must be a directory (not a symlink) owned by `owner`, and gets mode 0700,
/// set through an open handle that is checked to be that directory. Errors
/// name `dir`.
fn create_private_dir(dir: &Path, owner: u32) -> std::io::Result<()> {
    make_dir(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let named = |e: std::io::Error| std::io::Error::new(e.kind(), format!("{}: {e}", dir.display()));
        let refuse = |why: String| std::io::Error::other(format!("{}: {why}", dir.display()));
        let link = std::fs::symlink_metadata(dir).map_err(named)?;
        if !link.file_type().is_dir() {
            return Err(refuse("not a directory (a symlink or another file)".into()));
        }
        if link.uid() != owner {
            return Err(refuse(format!(
                "owned by uid {}, not by this user (uid {owner}); remove it or set --enats_store_dir",
                link.uid()
            )));
        }
        let handle = std::fs::File::open(dir).map_err(named)?;
        let opened = handle.metadata().map_err(named)?;
        if (opened.dev(), opened.ino()) != (link.dev(), link.ino()) {
            return Err(refuse("replaced while it was being opened".into()));
        }
        handle.set_permissions(std::fs::Permissions::from_mode(0o700)).map_err(named)?;
    }
    #[cfg(not(unix))]
    let _ = owner;
    Ok(())
}

/// Checks the shared parent of the default store dir (`<tmp>/nats-data`),
/// which another user may have created first: on Unix it must be a directory
/// (not a symlink) owned by `owner` or root, and either not writable by group
/// and others, or sticky (as `/tmp` is), so no other user can replace the
/// store dir inside it.
fn check_shared_parent(parent: &Path, owner: u32) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let refuse = |why: String| {
            std::io::Error::other(format!("{}: {why}; remove it or set --enats_store_dir", parent.display()))
        };
        let meta = std::fs::symlink_metadata(parent)
            .map_err(|e| std::io::Error::new(e.kind(), format!("{}: {e}", parent.display())))?;
        if !meta.file_type().is_dir() {
            return Err(refuse("not a directory (a symlink or another file)".into()));
        }
        if meta.uid() != owner && meta.uid() != 0 {
            return Err(refuse(format!("owned by uid {}, not by this user (uid {owner}) or root", meta.uid())));
        }
        let mode = meta.permissions().mode();
        if mode & 0o022 != 0 && mode & 0o1000 == 0 {
            return Err(refuse(format!("writable by other users and not sticky (mode {:o})", mode & 0o777)));
        }
    }
    #[cfg(not(unix))]
    let _ = (parent, owner);
    Ok(())
}

/// Creates `path` as a new file (mode 0600 on Unix, never through an existing
/// path or symlink) and fills it with `fill`; removes it again if that fails.
/// Errors name the path.
fn create_private_file(
    path: &Path,
    fill: impl FnOnce(&mut std::fs::File) -> std::io::Result<()>,
) -> std::io::Result<std::fs::File> {
    let named = |e: std::io::Error| std::io::Error::new(e.kind(), format!("{}: {e}", path.display()));
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path).map_err(named)?;
    if let Err(e) = fill(&mut file) {
        drop(file);
        let _ = std::fs::remove_file(path);
        return Err(named(e));
    }
    Ok(file)
}

/// The name of the configuration file in a server's run directory.
const CONF_FILE: &str = "nats.conf";

/// How the name of a server's run directory begins.
const RUN_DIR_PREFIX: &str = "cabby-enats-";

/// Creates a new private run directory (mode 0700 on Unix, never through an
/// existing path or symlink) with a random suffix in the temp dir, for the
/// server's configuration file and its ports file; returns its path and its
/// owner (this process's user, on Unix).
fn create_run_dir(port: u16) -> std::io::Result<(PathBuf, u32)> {
    let name = format!("{RUN_DIR_PREFIX}{}-{}-{}", std::process::id(), port, nanoid(12));
    let dir = std::env::temp_dir().join(name);
    create_new_dir(&dir)?;
    #[cfg(unix)]
    let owner = {
        use std::os::unix::fs::MetadataExt;
        std::fs::symlink_metadata(&dir).map(|m| m.uid())
    };
    #[cfg(not(unix))]
    let owner: std::io::Result<u32> = Ok(0);
    match owner {
        Ok(owner) => Ok((dir, owner)),
        Err(e) => {
            remove_run_files(&dir);
            Err(std::io::Error::new(e.kind(), format!("{}: {e}", dir.display())))
        }
    }
}

/// Removes a server's run directory.
fn remove_run_files(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

/// Whether a server has written its ports file (`<executable>_<pid>.ports`)
/// in its run directory `dir`, which it does once it listens. The directory
/// is new and private: only a server given its configuration writes there,
/// whichever process that is (a wrapper's child included).
fn ports_file_written(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|entries| {
        entries.flatten().any(|e| Path::new(&e.file_name()).extension().is_some_and(|x| x == "ports"))
    })
}

/// The variables naming the `nats-server` executable, in precedence order:
/// `CABBY_NATS_SERVER_BIN` and its older spelling `CABBY_NATS_SERVER`. They are
/// the only server variables that aren't flags (D-061).
pub const SERVER_BINARY_ENV: [&str; 2] = ["CABBY_NATS_SERVER_BIN", "CABBY_NATS_SERVER"];

/// The `nats-server` executable: [`SERVER_BINARY_ENV`], a `nats-server` next to
/// the running executable, or `nats-server` on `PATH`.
pub fn server_binary() -> PathBuf {
    if let Some(p) = configured_server_binary(|k| std::env::var_os(k)) {
        return p;
    }
    if let Ok(exe) = std::env::current_exe() {
        let bundled = exe.with_file_name(format!("nats-server{}", std::env::consts::EXE_SUFFIX));
        if bundled.is_file() {
            return bundled;
        }
    }
    PathBuf::from("nats-server")
}

/// The first non-empty [`SERVER_BINARY_ENV`] variable, as a path.
fn configured_server_binary(get: impl Fn(&str) -> Option<std::ffi::OsString>) -> Option<PathBuf> {
    SERVER_BINARY_ENV.iter().find_map(|k| get(k).filter(|p| !p.is_empty())).map(PathBuf::from)
}

/// Whether [`Service::start`] has a `nats-server` to run: a variable of
/// [`SERVER_BINARY_ENV`] names one (taken as given: a wrong path is reported
/// when the server starts), or one is next to the running executable or on
/// `PATH` (D-139).
pub fn server_binary_found() -> bool {
    if configured_server_binary(|k| std::env::var_os(k)).is_some() {
        return true;
    }
    let bin = server_binary();
    bin.is_absolute() || find_executable(&bin, std::env::var_os("PATH").as_deref()).is_some()
}

/// The `nats-server` executable [`Service::start`] would run
/// ([`server_binary`]), checked: an executable file at the path a variable
/// of [`SERVER_BINARY_ENV`] names or next to the running executable, or one
/// on `PATH`.
pub fn server_executable() -> Option<PathBuf> {
    let bin = server_binary();
    if bin.components().count() > 1 {
        is_executable(&bin).then_some(bin)
    } else {
        find_executable(&bin, std::env::var_os("PATH").as_deref())
    }
}

/// The first executable file named `name` in the directories of `path` (a
/// `PATH` value), as a command without a slash is looked up.
fn find_executable(name: &Path, path: Option<&std::ffi::OsStr>) -> Option<PathBuf> {
    std::env::split_paths(path?).map(|dir| dir.join(name)).find(|p| is_executable(p))
}

/// A file this process's effective user may run.
#[cfg(unix)]
fn is_executable(p: &Path) -> bool {
    p.is_file() && crate::file_access::may_access(p, rustix::fs::Access::EXEC_OK)
}

#[cfg(not(unix))]
fn is_executable(p: &Path) -> bool {
    p.is_file()
}

struct Running {
    child: Child,
    /// Stops the server if this process ends without stopping it (see
    /// [`spawn_watchdog`]); `None` when it could not be started.
    watchdog: Option<Child>,
    output: Arc<Mutex<OutputTail>>,
    /// The run directory ([`create_run_dir`]).
    dir: PathBuf,
    host: String,
    port: u16,
}

/// The most server output kept (for start-up and exit errors).
const OUTPUT_LIMIT: usize = 64 * 1024;
/// How much of the kept output an unexpected exit logs.
const EXIT_OUTPUT_LIMIT: usize = 4 * 1024;
/// How often the running server is checked.
const WATCH_INTERVAL: Duration = Duration::from_millis(200);

/// The last [`OUTPUT_LIMIT`] bytes of the server's output.
#[derive(Default)]
struct OutputTail {
    buf: std::collections::VecDeque<u8>,
}

impl OutputTail {
    fn push_line(&mut self, line: &[u8]) {
        self.buf.extend(line);
        self.buf.push_back(b'\n');
        let excess = self.buf.len().saturating_sub(OUTPUT_LIMIT);
        self.buf.drain(..excess);
    }

    /// The last `limit` bytes, from a line start when possible.
    fn text(&self, limit: usize) -> String {
        let skip = self.buf.len().saturating_sub(limit);
        let mut bytes: Vec<u8> = self.buf.iter().skip(skip).copied().collect();
        if skip > 0
            && let Some(nl) = bytes.iter().position(|b| *b == b'\n')
        {
            bytes.drain(..=nl);
        }
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

impl Running {
    /// What a failed start says when another process answered on the
    /// server's address.
    fn in_use_note(&self, in_use: bool) -> String {
        if in_use {
            format!(" ({} is in use by another process)", join_host_port(&self.host, self.port))
        } else {
            String::new()
        }
    }
}

type ExitHandler = Box<dyn Fn(EnatsError) + Send + Sync>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Embedded NATS service (upstream `enats.Service`), backed by a supervised
/// `nats-server` child process.
pub struct Service {
    config: Config,
    log: Logger,
    name: Mutex<String>,
    /// Held through a start, so that starts at once run one server.
    starting: Mutex<()>,
    running: Arc<Mutex<Option<Running>>>,
    on_exit: Arc<Mutex<Option<ExitHandler>>>,
}

impl Service {
    /// Upstream `NewService(config)`.
    pub fn new(config: &Config) -> Self {
        Self {
            config: config.clone(),
            log: Logger::default().with("context", "enats"),
            name: Mutex::new(String::new()),
            starting: Mutex::new(()),
            running: Arc::default(),
            on_exit: Arc::default(),
        }
    }

    /// Called (once) if the server process exits on its own after it started;
    /// upstream's in-process server cannot outlive the AnyCable process, so the
    /// runner stops with this error.
    pub fn on_exit(&self, handler: impl Fn(EnatsError) + Send + Sync + 'static) {
        *lock(&self.on_exit) = Some(Box::new(handler));
    }

    /// The server name: the configured one, or the service address without
    /// its credentials (D-217), `:` and `/` replaced, plus a random suffix
    /// (upstream `serverName`).
    pub fn server_name(&self) -> String {
        let mut name = lock(&self.name);
        if name.is_empty() {
            *name = if self.config.name.is_empty() {
                let addr = redact_refused_listed_url(&self.config.service_addr, &SERVER_SCHEMES);
                format!("{}-{}", addr.replace(':', "-").replace('/', ""), nanoid(3))
            } else {
                self.config.name.clone()
            };
        }
        name.clone()
    }

    /// The default JetStream store directory (`nats-data/<server name>` in the
    /// temp dir), when JetStream is on without `store_dir`.
    fn default_store_dir(&self) -> Option<PathBuf> {
        (self.config.jetstream && self.config.store_dir.is_empty())
            .then(|| default_store_parent().join(self.server_name()))
    }

    /// The nats-server configuration equivalent to upstream's `server.Options`.
    pub fn server_config(&self) -> Result<String, EnatsError> {
        self.config_text(self.default_store_dir().as_deref(), None)
    }

    /// [`Service::server_config`] with the default store directory, if any,
    /// and the run directory the server writes its ports file in, if any.
    fn config_text(&self, default_store: Option<&Path>, run_dir: Option<&Path>) -> Result<String, EnatsError> {
        let c = &self.config;
        let (host, port) = match parse_host_port(&c.service_addr) {
            Ok((host, Some(port))) => (host, port),
            Ok((_, None)) => {
                return Err(EnatsError("failed to parse NATS server URL, can not fetch port".into()));
            }
            Err(e) => return Err(EnatsError(format!("error parsing NATS service addr, cause: {e}"))),
        };
        let name = self.server_name();
        let mut out = String::new();
        out.push_str(&format!("server_name: {}\n", quote(&name)));
        out.push_str(&format!("host: {}\nport: {port}\n", quote(&host)));
        // Credentials in the service address are required of clients (D-217).
        match required_credentials(&c.service_addr)? {
            Some(Credentials::Token(token)) => {
                out.push_str(&format!("authorization: {{\n  token: {}\n}}\n", quote(&token)));
            }
            Some(Credentials::UserPassword(user, password)) => out.push_str(&format!(
                "authorization: {{\n  user: {}\n  password: {}\n}}\n",
                quote(&user),
                quote(&password)
            )),
            None => {}
        }
        if let Some(dir) = run_dir {
            out.push_str(&format!("ports_file_dir: {}\n", quote(&dir.display().to_string())));
        }
        out.push_str(&format!("debug: {}\ntrace: {}\n", c.debug, c.trace));
        if c.max_payload > 0 {
            out.push_str(&format!("max_payload: {}\n", c.max_payload));
        }
        if c.jetstream {
            let store = default_store.map_or_else(|| c.store_dir.clone(), |p| p.display().to_string());
            out.push_str(&format!("jetstream: {{\n  store_dir: {}\n}}\n", quote(&store)));
        }
        let cluster = if !c.cluster_addr.is_empty() && !c.cluster_name.is_empty() {
            Some(
                address_with_port(&c.cluster_addr, "cluster URL")
                    .map_err(|e| EnatsError(format!("failed to configure NATS cluster, cause: {}", e.0)))?,
            )
        } else {
            None
        };
        if cluster.is_some() || !c.routes.is_empty() {
            out.push_str("cluster: {\n");
            if let Some((h, p)) = &cluster {
                out.push_str(&format!("  name: {}\n  host: {}\n  port: {p}\n", quote(&c.cluster_name), quote(h)));
            }
            let auth = c.cluster_auth()?;
            if let Some(auth) = &auth {
                auth.write(&mut out);
            }
            if !c.routes.is_empty() {
                let routes = peer_urls(c.routes.iter().map(String::as_str), "--enats_cluster_routes", auth.as_ref())?;
                out.push_str(&format!("  routes: {routes}\n"));
            }
            out.push_str("}\n");
        }
        if !c.gateway_addr.is_empty() && !c.cluster_name.is_empty() {
            let (h, p) = address_with_port(&c.gateway_addr, "gateway URL")
                .map_err(|e| EnatsError(format!("failed to configure NATS gateway, cause: {}", e.0)))?;
            out.push_str(&format!(
                "gateway: {{\n  name: {}\n  host: {}\n  port: {p}\n",
                quote(&c.cluster_name),
                quote(&h)
            ));
            let auth = c.gateway_auth()?;
            if let Some(auth) = &auth {
                auth.write(&mut out);
            }
            if !c.gateway_advertise.is_empty() {
                out.push_str(&format!("  advertise: {}\n", quote(&c.gateway_advertise)));
            }
            if !c.gateways.is_empty() {
                out.push_str("  gateways: [\n");
                for g in &c.gateways {
                    let (gname, urls) = g.split_once(':').ok_or_else(|| {
                        EnatsError(format!(
                            "failed to configure NATS gateway, cause: gateway has unknown format: {}",
                            shown_addr(g)
                        ))
                    })?;
                    out.push_str(&format!(
                        "    {{ name: {}, urls: {} }}\n",
                        quote(gname),
                        peer_urls(urls.split(','), "--enats_gateways", auth.as_ref())?
                    ));
                }
                out.push_str("  ]\n");
            }
            out.push_str("}\n");
        }
        Ok(out)
    }

    /// Starts the server and waits until it accepts connections (upstream
    /// `Start` + `WaitReady`). JetStream readiness is not awaited, as upstream
    /// (see [`Service::wait_jetstream_ready`]).
    pub fn start(&self) -> Result<(), EnatsError> {
        self.start_with(&server_binary())
    }

    /// [`Service::start`] with an explicit `nats-server` executable. A
    /// service whose server runs already is not started again; a start made
    /// while another is under way waits for it.
    pub fn start_with(&self, bin: &Path) -> Result<(), EnatsError> {
        let _starting = lock(&self.starting);
        if lock(&self.running).is_some() {
            return Err(EnatsError("failed to start NATS server, cause: it is running already".into()));
        }
        let default_store = self.default_store_dir();
        // Checked before anything is created.
        self.config_text(default_store.as_deref(), None)?;
        let (host, port) = match parse_host_port(&self.config.service_addr)? {
            (h, Some(p)) => (h, p),
            (_, None) => return Err(EnatsError("failed to parse NATS server URL, can not fetch port".into())),
        };

        let (dir, owner) = create_run_dir(port)
            .map_err(|e| EnatsError(format!("failed to start NATS server, cause: writing config: {e}")))?;
        let conf_path = dir.join(CONF_FILE);
        let written = self.config_text(default_store.as_deref(), Some(&dir)).and_then(|conf| {
            create_private_file(&conf_path, |f| std::io::Write::write_all(f, conf.as_bytes()))
                .map_err(|e| EnatsError(format!("failed to start NATS server, cause: writing config: {e}")))
        });
        if let Err(e) = written {
            remove_run_files(&dir);
            return Err(e);
        }
        if default_store.is_some()
            && let Err(e) = create_default_store(&default_store_parent(), &self.server_name(), owner)
        {
            remove_run_files(&dir);
            return Err(EnatsError(format!("failed to start NATS server, cause: creating store dir: {e}")));
        }

        let mut command = Command::new(bin);
        command.arg("-c").arg(&conf_path).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        own_process_group(&mut command);
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(e) => {
                remove_run_files(&dir);
                return Err(EnatsError(format!("failed to start NATS server, cause: running {bin:?}: {e}")));
            }
        };

        // Drain the output continuously. In debug mode its records go to the
        // log (upstream sets the server's logger to `log.With("service",
        // "nats")` only when debugging).
        let output = Arc::new(Mutex::new(OutputTail::default()));
        let echo = self.config.debug.then(|| self.log.with("service", "nats"));
        let streams: [Box<dyn Read + Send>; 2] = [
            Box::new(child.stdout.take().expect("piped stdout")),
            Box::new(child.stderr.take().expect("piped stderr")),
        ];
        for stream in streams {
            let sink = Arc::clone(&output);
            let echo = echo.clone();
            std::thread::spawn(move || drain_output(stream, &sink, echo.as_ref()));
        }

        let url = client_url(&host, port);
        let watchdog = spawn_watchdog(child.id(), &dir);
        if watchdog.is_none() {
            log_debug!(
                self.log,
                "cannot start the embedded NATS server watchdog; the server outlives a killed process"
            );
        }
        *lock(&self.running) = Some(Running { child, watchdog, output, dir, host, port });
        if let Err(e) = self.wait_ready() {
            // Nothing is left of a start that failed: the server (if it still
            // runs), its watchdog and its config file go.
            let _ = self.shutdown();
            return Err(e);
        }
        // The server has read its configuration (it wrote its ports file),
        // and reads it again only to reload it, which Cabby never asks for:
        // the file, which may hold credentials, goes now (D-217).
        if let Some(r) = lock(&self.running).as_ref() {
            let _ = std::fs::remove_file(r.dir.join(CONF_FILE));
        }
        self.watch();
        for warning in self.config.anonymous_warnings() {
            log_warn!(self.log, warning);
        }
        // Upstream waits for JetStream in the background (`go WaitJetStreamReady`),
        // only logging the outcome.
        if self.config.jetstream {
            let max = Duration::from_secs(u64::try_from(self.config.jetstream_ready_timeout).unwrap_or(0));
            let (leader, log) = (self.is_jetstream_leader(), self.log.clone());
            let addr = self.config.service_addr.clone();
            let _ = std::thread::Builder::new()
                .name("cabby-enats-jetstream".into())
                .spawn(move || wait_jetstream(url, &addr, max, leader, log));
        }
        Ok(())
    }

    /// Supervises the started server: if it exits before [`Service::shutdown`],
    /// the exit is logged and reported to the [`Service::on_exit`] handler.
    fn watch(&self) {
        let (running, on_exit) = (Arc::clone(&self.running), Arc::clone(&self.on_exit));
        let log = self.log.clone();
        let spawned = std::thread::Builder::new().name("cabby-enats-watch".into()).spawn(move || {
            loop {
                std::thread::sleep(WATCH_INTERVAL);
                let mut guard = lock(&running);
                let Some(r) = guard.as_mut() else { return };
                if !has_exited(&mut r.child) {
                    continue;
                }
                let Some(mut r) = guard.take() else { return };
                drop(guard);
                // Before the server is reaped (the exit above leaves it
                // unreaped), so that the watchdog never signals its process
                // group once its ID is free for reuse.
                stop_watchdog(&mut r.watchdog);
                // What the server started (a wrapper's child) goes too; the
                // server is reaped there.
                stop_child(&mut r.child, SHUTDOWN_TIMEOUT);
                let status = exit_status(&mut r.child);
                remove_run_files(&r.dir);
                let output = lock(&r.output).text(EXIT_OUTPUT_LIMIT);
                let err = EnatsError(format!("embedded NATS server exited unexpectedly: {status}"));
                log_error!(log, "embedded NATS server exited unexpectedly", "status" => status.clone(), "output" => output);
                if let Some(handler) = lock(&on_exit).as_ref() {
                    handler(err);
                }
                return;
            }
        });
        drop(spawned);
    }

    /// Waits until the server started is ready (upstream `WaitReady`): it
    /// has written its ports file, which it does once it has read its
    /// configuration and listens, and a client of its address gets its
    /// `INFO` line, which names it. A server of the same name that another
    /// process runs writes no ports file in this one's run directory.
    pub fn wait_ready(&self) -> Result<(), EnatsError> {
        let deadline = Instant::now() + SERVER_START_TIMEOUT;
        let name = self.server_name();
        // Whether another process answered on the address: the server cannot
        // listen there, and exits (or is never reached there).
        let mut in_use = false;
        loop {
            {
                let mut running = lock(&self.running);
                let Some(r) = running.as_mut() else {
                    return Err(EnatsError("NATS server is not started".into()));
                };
                let exited = has_exited(&mut r.child);
                // After the exit too, so that what answers then is known.
                let answer = listener(&r.host, r.port, &name);
                if exited {
                    // The server is gone: anything that answers is another process.
                    in_use |= answer != Listener::None;
                    // Before the server is reaped, as in the supervision.
                    stop_watchdog(&mut r.watchdog);
                    let status = exit_status(&mut r.child);
                    let out = lock(&r.output).text(OUTPUT_LIMIT);
                    let note = r.in_use_note(in_use);
                    return Err(EnatsError(format!("failed to start NATS server{note}: exited with {status}\n{out}")));
                }
                if answer == Listener::Ours && ports_file_written(&r.dir) {
                    return Ok(());
                }
                in_use |= answer == Listener::Foreign;
                if Instant::now() >= deadline {
                    let secs = SERVER_START_TIMEOUT.as_secs();
                    let why = if ports_file_written(&r.dir) {
                        ""
                    } else {
                        ": it wrote no ports file, so no server started with this configuration"
                    };
                    let out = lock(&r.output).text(OUTPUT_LIMIT);
                    return Err(EnatsError(format!(
                        "failed to start NATS server within {secs} seconds{}{why}\n{out}",
                        r.in_use_note(in_use)
                    )));
                }
            }
            std::thread::sleep(PROBE_INTERVAL);
        }
    }

    /// Waits up to `max_seconds` for JetStream to answer API requests
    /// (upstream `WaitJetStreamReady`); a no-op without JetStream.
    pub fn wait_jetstream_ready(&self, max_seconds: i64) -> Result<(), EnatsError> {
        if !self.config.jetstream {
            return Ok(());
        }
        let url = {
            let running = lock(&self.running);
            let r = running.as_ref().ok_or_else(|| EnatsError("NATS server is not started".into()))?;
            client_url(&r.host, r.port)
        };
        let max = Duration::from_secs(u64::try_from(max_seconds).unwrap_or(0));
        wait_jetstream(url, &self.config.service_addr, max, self.is_jetstream_leader(), self.log.clone())
    }

    /// Upstream's `JetStreamIsLeader()` is true for a server outside a cluster;
    /// a clustered child does not say whether it leads the meta group (false).
    fn is_jetstream_leader(&self) -> bool {
        self.config.cluster_addr.is_empty() || self.config.cluster_name.is_empty()
    }

    /// A one-line summary for logs (upstream `Description`).
    pub fn description(&self) -> String {
        let c = &self.config;
        let mut out = format!("server_name: {}", self.server_name());
        if !c.cluster_addr.is_empty() {
            out.push_str(&format!(", cluster: {}, cluster_name: {}", shown_addr(&c.cluster_addr), c.cluster_name));
        }
        if !c.routes.is_empty() {
            out.push_str(&format!(", routes: {}", shown_addrs(&c.routes).join(",")));
        }
        if !c.gateway_addr.is_empty() {
            let gateways = shown_addrs(&c.gateways).join(" ");
            out.push_str(&format!(", gateway: {}, gateways: [{gateways}]", shown_addr(&c.gateway_addr)));
            if !c.gateway_advertise.is_empty() {
                out.push_str(&format!(", gateway_advertise: {}", shown_addr(&c.gateway_advertise)));
            }
        }
        out
    }

    /// Stops the server gracefully (SIGINT: JetStream is flushed, lame-duck
    /// clients are told), killing it if it does not exit in time.
    pub fn shutdown(&self) -> Result<(), EnatsError> {
        let Some(mut r) = lock(&self.running).take() else {
            return Ok(());
        };
        // Before the server: once the server is reaped, its pid may be reused.
        stop_watchdog(&mut r.watchdog);
        stop_child(&mut r.child, SHUTDOWN_TIMEOUT);
        remove_run_files(&r.dir);
        Ok(())
    }
}

/// Reads the server's output `stream` until it ends, keeping each line in
/// `tail` and logging it to `echo`. A line that is not UTF-8 (a traced
/// message, say) is logged with replacement characters: reading must go on,
/// as a server that writes into a closed pipe stops.
fn drain_output(stream: impl Read, tail: &Mutex<OutputTail>, echo: Option<&Logger>) {
    let mut reader = BufReader::new(stream);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        if !matches!(reader.read_until(b'\n', &mut buf), Ok(1..)) {
            return;
        }
        let line = buf.strip_suffix(b"\n").unwrap_or(&buf);
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        // A child diagnostic may quote a route or gateway URL, including
        // its user info. Keep it out of both debug logs and startup errors.
        let line = if line.contains(&b'@') && line.windows(3).any(|w| w == b"://") {
            b"[embedded NATS address redacted]".as_slice()
        } else {
            line
        };
        if let Some(log) = echo {
            let text = String::from_utf8_lossy(line);
            let (level, msg) = server_log_record(&text);
            log_at!(log, level, msg);
        }
        lock(tail).push_line(line);
    }
}

/// A `nats-server` output line (`[pid] date time [LVL] message`) as upstream's
/// `LogEntry` logs it: `Noticef` and `Infof` at info, `Tracef` and `Debugf` at
/// debug, `Warnf` at warn, `Errorf` (and `Fatalf`) at error. Lines in another
/// format are logged whole at info.
fn server_log_record(line: &str) -> (Level, &str) {
    let tagged = (|| {
        let rest = line.strip_prefix('[')?.split_once("] ")?.1;
        let rest = rest.split_once(' ')?.1.split_once(' ')?.1;
        let (tag, msg) = rest.strip_prefix('[')?.split_once("] ")?;
        let level = match tag {
            "INF" => Level::Info,
            "DBG" | "TRC" => Level::Debug,
            "WRN" => Level::Warn,
            "ERR" | "FTL" => Level::Error,
            _ => return None,
        };
        Some((level, msg))
    })();
    tagged.unwrap_or((Level::Info, line))
}

/// Upstream `WaitJetStreamReady`'s loop: waits up to `max` for JetStream to
/// answer API requests at `url`, presenting the credentials of the service
/// address `addr`.
fn wait_jetstream(url: String, addr: &str, max: Duration, leader: bool, log: Logger) -> Result<(), EnatsError> {
    let addr = addr.to_owned();
    cabby_core::nats::client::block_on(async move {
        let start = Instant::now();
        loop {
            if start.elapsed() > max {
                return Err(EnatsError(format!("JetStream is not ready after {} seconds", max.as_secs())));
            }
            match async_connect(&url, &addr).await {
                Err(e) => {
                    log_debug!(log, "NATS server not accepting connections", "error" => e.to_string());
                    // Upstream retries at once (in-process connections fail fast).
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                Ok(client) => {
                    let js = async_nats::jetstream::new(client);
                    if js.query_account().await.is_ok() {
                        log_debug!(log, "JetStream cluster is ready", "leader" => leader);
                        return Ok(());
                    }
                }
            }
            log_debug!(log, "JetStream cluster is not ready yet, waiting for 1 second...");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
}

/// A client of the server at `url`, with the credentials of the service
/// address `addr`, if it has any.
async fn async_connect(url: &str, addr: &str) -> Result<async_nats::Client, async_nats::ConnectError> {
    let options = async_nats::ConnectOptions::new().connection_timeout(Duration::from_secs(1));
    with_url_credentials(options, addr).connect(url).await
}

/// `argv[0]` of the watchdog process (see [`spawn_watchdog`]).
const WATCHDOG_ARG0: &str = "cabby-enats-watchdog";

/// The executable started as the watchdog, set by [`watchdog_main`]. Unset in
/// a program that is not the `cabby` executable: it then starts no watchdog.
static WATCHDOG_PROGRAM: OnceLock<PathBuf> = OnceLock::new();

/// For the `main` of the `cabby` executable, before anything else. When `args`
/// are a watchdog's (see [`spawn_watchdog`]), runs the watchdog and returns its
/// exit code. Otherwise `exe`, the running executable, becomes the program
/// later watchdogs run, and `None` is returned.
pub fn watchdog_main(args: &[OsString], exe: Option<PathBuf>) -> Option<ExitCode> {
    if args.first().is_none_or(|arg0| arg0 != WATCHDOG_ARG0) {
        if let Some(exe) = exe {
            let _ = WATCHDOG_PROGRAM.set(exe);
        }
        return None;
    }
    let Some((server, run_dir)) = watchdog_args(&args[1..]) else { return Some(ExitCode::FAILURE) };
    watchdog(std::io::stdin().lock(), server, run_dir, SHUTDOWN_TIMEOUT);
    Some(ExitCode::SUCCESS)
}

/// The watchdog's arguments after its name: the server's process group
/// (never 0 or 1, which would reach every process; [`signals::is_group`]) and
/// its run directory (named [`RUN_DIR_PREFIX`]...); `None` for anything else.
fn watchdog_args(args: &[OsString]) -> Option<(u32, &Path)> {
    let [pid, run_dir] = args else { return None };
    let server = pid.to_str()?.parse().ok().filter(|&id| signals::is_group(id))?;
    let run_dir = Path::new(run_dir);
    run_dir.file_name()?.to_str()?.starts_with(RUN_DIR_PREFIX).then_some((server, run_dir))
}

/// Starts a process that stops the server (as [`Service::shutdown`] does: SIGINT,
/// then SIGKILL if it has not exited after [`SHUTDOWN_TIMEOUT`]) when this
/// process ends without stopping it, for example when it is killed with
/// SIGKILL, and removes its run directory. Upstream's server runs
/// in-process and ends with it.
///
/// The watchdog is the `cabby` executable again, started under the name
/// [`WATCHDOG_ARG0`] ([`watchdog_main`]), so it needs no shell or other program.
/// It waits for the end of its standard input: a pipe whose other end only this
/// process holds (the standard library opens pipes close-on-exec, so other
/// children do not inherit it), and which the system closes when this process
/// exits. This process never writes to it. `None` when it cannot be started
/// (outside the `cabby` executable, or on a system without Unix signals): the
/// server then keeps running after a SIGKILL.
fn spawn_watchdog(server: u32, run_dir: &Path) -> Option<Child> {
    #[cfg(unix)]
    {
        let mut command = Command::new(WATCHDOG_PROGRAM.get()?);
        std::os::unix::process::CommandExt::arg0(&mut command, WATCHDOG_ARG0)
            .arg(server.to_string())
            .arg(run_dir)
            // It reads nothing from the environment: its work comes in
            // its arguments ([`watchdog_main`]).
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        own_process_group(&mut command);
        command.spawn().ok()
    }
    #[cfg(not(unix))]
    {
        let _ = (server, run_dir);
        None
    }
}

/// The watchdog process's work: once `input` ends, stops `server` and what it
/// started, its process group (SIGINT, then SIGKILL after `grace`), and
/// removes `run_dir` ([`remove_run_files`]). The server is not this process's
/// child, so its group is gone once no process is in it; a reused ID is seen
/// within [`PROBE_INTERVAL`] of the group's end only if the system hands out
/// every other ID meanwhile.
fn watchdog(mut input: impl Read, server: u32, run_dir: &Path, grace: Duration) {
    let _ = std::io::copy(&mut input, &mut std::io::sink());
    if !interrupt(server, grace, || !signals::exists(server)) {
        let _ = signals::send(server, signals::Signal::KILL);
    }
    remove_run_files(run_dir);
}

/// Asks the process group `group` to stop gracefully (SIGINT: JetStream is
/// flushed, lame-duck clients are told) and waits up to `grace` for `exited`.
/// `false` when it has not exited by then (or cannot be signalled), so the
/// caller kills it.
fn interrupt(group: u32, grace: Duration, mut exited: impl FnMut() -> bool) -> bool {
    if signals::send(group, signals::Signal::INT).is_ok() {
        let deadline = Instant::now() + grace;
        while Instant::now() < deadline {
            if exited() {
                return true;
            }
            std::thread::sleep(PROBE_INTERVAL);
        }
    }
    exited()
}

/// Signals to process groups by the ID of their leader (`kill(2)` with a
/// negative ID). The server leads a group of its own ([`own_process_group`]),
/// so what it starts (the server, when it is a wrapper that does not `exec`
/// it) gets the signal too. No ID is reused while its group has a member.
#[cfg(unix)]
mod signals {
    pub(super) use rustix::process::Signal;
    use rustix::process::{Pid, kill_process_group, test_kill_process_group};

    /// Whether `id` can name one process group: above 1 (`kill(2)` reads
    /// -1 as every process the caller may signal) and a valid process ID.
    pub(super) fn is_group(id: u32) -> bool {
        group(id).is_ok()
    }

    fn group(id: u32) -> std::io::Result<Pid> {
        i32::try_from(id)
            .ok()
            .filter(|&id| id > 1)
            .and_then(Pid::from_raw)
            .ok_or_else(|| std::io::ErrorKind::InvalidInput.into())
    }

    pub(super) fn send(group_id: u32, signal: Signal) -> std::io::Result<()> {
        Ok(kill_process_group(group(group_id)?, signal)?)
    }

    /// Whether the group has a member this process may signal. An exited
    /// member not yet waited for counts on Linux; on macOS the probe of a
    /// group of such members only fails (EPERM), which reads as gone.
    pub(super) fn exists(group_id: u32) -> bool {
        group(group_id).is_ok_and(|p| test_kill_process_group(p).is_ok())
    }
}

/// Without Unix signals, a process can only be killed through its [`Child`].
#[cfg(not(unix))]
mod signals {
    pub(super) struct Signal;

    impl Signal {
        pub(super) const INT: Self = Signal;
        pub(super) const KILL: Self = Signal;
    }

    pub(super) fn is_group(id: u32) -> bool {
        id > 1
    }

    pub(super) fn send(_id: u32, _signal: Signal) -> std::io::Result<()> {
        Err(std::io::ErrorKind::Unsupported.into())
    }

    pub(super) fn exists(_id: u32) -> bool {
        false
    }
}

/// Starts the child in a process group of its own, so that signals sent to
/// this process's group (Ctrl-C in a terminal) reach this process only, as
/// they reach an in-process server (upstream sets `NoSigs`): the server is
/// stopped by [`Service::shutdown`], after the components that use it.
fn own_process_group(command: &mut Command) {
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(command, 0);
    #[cfg(not(unix))]
    let _ = command;
}

/// Ends the watchdog without letting it signal the server.
fn stop_watchdog(watchdog: &mut Option<Child>) {
    if let Some(mut w) = watchdog.take() {
        let _ = w.kill();
        let _ = w.wait();
    }
}

/// Whether `child` has exited, leaving it unreaped on Unix (`waitid` with
/// `WNOWAIT`): its process ID, and so its process group's, is not handed out
/// again until it is reaped ([`Child::wait`], [`Child::try_wait`]), which
/// its caller does once the watchdog, which signals that group, is stopped.
/// One reaped already reads as exited.
fn has_exited(child: &mut Child) -> bool {
    #[cfg(unix)]
    {
        use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};
        let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
        match waitid(WaitId::Pid(Pid::from_child(child)), options) {
            Ok(status) => status.is_some(),
            // Reaped already (no such child): its status is kept.
            Err(_) => matches!(child.try_wait(), Ok(Some(_))),
        }
    }
    #[cfg(not(unix))]
    matches!(child.try_wait(), Ok(Some(_)))
}

/// How `child`, which has exited, ended, reaping it.
fn exit_status(child: &mut Child) -> String {
    child.wait().map_or_else(|e| e.to_string(), |status| status.to_string())
}

/// Stops the server and what it started, its process group
/// ([`own_process_group`]): SIGINT, then SIGKILL if the group still has a
/// member after `grace` ([`SHUTDOWN_TIMEOUT`] but in tests).
fn stop_child(child: &mut Child, grace: Duration) {
    let group = child.id();
    let mut gone = || matches!(child.try_wait(), Ok(Some(_))) && !signals::exists(group);
    if gone() {
        return;
    }
    if !interrupt(group, grace, gone) {
        let _ = signals::send(group, signals::Signal::KILL);
        let _ = child.kill();
    }
    let _ = child.wait();
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nats_server_bin_is_preferred_over_the_older_name() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| std::ffi::OsString::from(v))
        };
        let both = env(&[("CABBY_NATS_SERVER_BIN", "/a/nats-server"), ("CABBY_NATS_SERVER", "/b/nats-server")]);
        assert_eq!(configured_server_binary(both), Some(PathBuf::from("/a/nats-server")));
        let old = env(&[("CABBY_NATS_SERVER_BIN", ""), ("CABBY_NATS_SERVER", "/b/nats-server")]);
        assert_eq!(configured_server_binary(old), Some(PathBuf::from("/b/nats-server")));
        assert_eq!(configured_server_binary(env(&[])), None);
    }

    /// D-139: the `PATH` lookup finds the first `nats-server` this process
    /// may run and skips a file of that name that it can't run.
    #[test]
    fn path_lookup_finds_an_executable_nats_server() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!("cabby-path-lookup-{}-{}", std::process::id(), nanoid(6)));
        let (plain, runnable, empty) = (root.join("plain"), root.join("runnable"), root.join("empty"));
        for dir in [&plain, &runnable, &empty] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::write(plain.join("nats-server"), "").unwrap();
        std::fs::set_permissions(plain.join("nats-server"), std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::write(runnable.join("nats-server"), "").unwrap();
        std::fs::set_permissions(runnable.join("nats-server"), std::fs::Permissions::from_mode(0o755)).unwrap();

        let path = |dirs: &[&PathBuf]| std::env::join_paths(dirs).unwrap();
        let name = Path::new("nats-server");
        assert_eq!(
            find_executable(name, Some(&path(&[&empty, &plain, &runnable]))),
            Some(runnable.join("nats-server"))
        );
        assert_eq!(find_executable(name, Some(&path(&[&empty, &plain]))), None);
        assert_eq!(find_executable(name, Some(&path(&[&root.join("missing")]))), None);
        assert_eq!(find_executable(name, None), None);
        // Executable by others, not by its owner, which this process is.
        if !rustix::process::geteuid().is_root() {
            std::fs::set_permissions(plain.join("nats-server"), std::fs::Permissions::from_mode(0o611)).unwrap();
            assert_eq!(find_executable(name, Some(&path(&[&plain, &runnable]))), Some(runnable.join("nats-server")));
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn server_output_maps_to_log_levels() {
        assert_eq!(
            (Level::Info, "Starting nats-server"),
            server_log_record("[123] 2026/11/20 16:55:06.373456 [INF] Starting nats-server")
        );
        assert_eq!((Level::Debug, "x [y] z"), server_log_record("[1] 2026/11/20 16:55:06.373 [TRC] x [y] z"));
        assert_eq!((Level::Warn, "w"), server_log_record("[1] 2026/11/20 16:55:06.373 [WRN] w"));
        assert_eq!((Level::Error, "e"), server_log_record("[1] 2026/11/20 16:55:06.373 [FTL] e"));
        assert_eq!((Level::Info, "plain text"), server_log_record("plain text"));
    }

    #[test]
    fn parses_addresses() {
        assert_eq!(("127.0.0.1".to_owned(), Some(4222)), parse_host_port("nats://127.0.0.1:4222").unwrap());
        assert_eq!(("localhost".to_owned(), Some(6222)), parse_host_port("localhost:6222").unwrap());
        assert_eq!(("::1".to_owned(), Some(4222)), parse_host_port("nats://[::1]:4222").unwrap());
        assert_eq!(("h".to_owned(), None), parse_host_port("nats://user:pw@h").unwrap());
        assert!(parse_host_port("nats://h:port").is_err());
    }

    /// Deviation D-080: errors about an address leave out its user and
    /// password, also what may be part of a password (after the host's colon,
    /// without an `@`).
    #[test]
    fn deviation_d080_address_errors_leave_out_credentials() {
        for addr in ["nats://u:s3cret@[::1:4222", "nats://u:s3cret@h:42x", "nats://u:s3cret"] {
            let e = parse_host_port(addr).expect_err(addr).0;
            assert!(!e.contains("s3cret"), "{e}");
        }
        // With an `@`, a scheme NATS does not use may be part of a password (D-093).
        let e = parse_host_port("s3cr://et@h:42x").expect_err("a bad port").0;
        assert!(!e.contains("s3cr"), "{e}");
    }

    /// A listener on `127.0.0.1` that sends each client `first`, as a NATS
    /// server sends its `INFO` line; its port.
    fn answering(first: String) -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let _ = std::io::Write::write_all(&mut &client, first.as_bytes());
            }
        });
        port
    }

    /// The server is found ready on any address its host resolves to:
    /// nats-server given `localhost` listens on its IPv4 address only, which
    /// may come after `::1`. Only the first address used to be probed, and
    /// such a server failed to start. A server listening on every interface
    /// is reached on the loopback address.
    #[test]
    fn readiness_is_probed_on_every_address_of_the_host() {
        let port = answering("INFO {\"server_name\":\"enats-a1b\",\"port\":4222}\r\n".into());
        for host in ["localhost", "127.0.0.1", "0.0.0.0", ""] {
            assert_eq!(Listener::Ours, listener(host, port, "enats-a1b"), "{host:?}");
        }
    }

    /// A server listening on every interface is reached on the loopback
    /// address, however its unspecified address is written.
    #[test]
    fn unspecified_hosts_are_reached_on_the_loopback_address() {
        for (host, connect) in [
            ("", "127.0.0.1"),
            ("0.0.0.0", "127.0.0.1"),
            ("::", "::1"),
            ("0:0::0", "::1"),
            ("0:0:0:0:0:0:0:0", "::1"),
            ("::1", "::1"),
            ("10.0.0.1", "10.0.0.1"),
            ("localhost", "localhost"),
        ] {
            assert_eq!(connect, connect_host(host), "{host:?}");
        }
    }

    /// Pins D-217: a server is ready once its `INFO` line names it; a NATS
    /// server of another name, or a process that sends something else or
    /// nothing, is another process on the address.
    #[test]
    fn deviation_d217_readiness_tells_the_server_from_another_process() {
        assert_eq!(
            Listener::Foreign,
            listener("127.0.0.1", answering("INFO {\"server_name\":\"other\"}\r\n".into()), "mine")
        );
        assert_eq!(Listener::Foreign, listener("127.0.0.1", answering("HTTP/1.1 400 Bad Request\r\n".into()), "mine"));
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        assert_eq!(Listener::Foreign, listener("127.0.0.1", silent.local_addr().unwrap().port(), "mine"));
        assert_eq!(Listener::None, listener("127.0.0.1", free_port(), "mine"));
    }

    /// Pins D-217: another server of the configured name on the address (one
    /// still stopping, another copy of the configuration) is not taken for
    /// the server started, which cannot listen there: the start fails,
    /// saying the address is in use, and the run directory goes.
    #[test]
    fn deviation_d217_a_server_of_the_same_name_is_not_the_one_started() {
        let Some((bin, _turn)) = real_server() else { return };
        let port = answering("INFO {\"server_name\":\"enats-same\"}\r\n".into());
        let service = Service::new(&Config {
            name: "enats-same".into(),
            service_addr: format!("nats://s3cr3t@127.0.0.1:{port}"),
            ..Config::new()
        });
        let err = service.start_with(&bin).expect_err("the address is in use").to_string();
        assert!(err.contains(&format!("127.0.0.1:{port} is in use by another process")), "{err}");
        assert!(err.contains("address already in use"), "{err}");
        assert_eq!(0, run_files_left(port), "no run directory is left");
    }

    /// The run directories of servers of this process on `port` left in the
    /// temp dir.
    fn run_files_left(port: u16) -> usize {
        let prefix = format!("cabby-enats-{}-{port}-", std::process::id());
        std::fs::read_dir(std::env::temp_dir())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
            .count()
    }

    /// Pins D-217: a start on an address another process listens on fails
    /// with an error that says so, and with the server's own (the address in
    /// use); the configuration file the server could not use goes too.
    #[test]
    fn deviation_d217_a_start_on_an_address_in_use_says_so() {
        let Some((bin, _turn)) = real_server() else { return };
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = taken.local_addr().unwrap().port();
        let service =
            Service::new(&Config { service_addr: format!("nats://s3cr3t@127.0.0.1:{port}"), ..Config::new() });
        let err = service.start_with(&bin).expect_err("the address is in use").to_string();
        assert!(err.contains(&format!("127.0.0.1:{port} is in use by another process")), "{err}");
        assert!(err.contains("address already in use"), "{err}");
        assert_eq!(0, run_files_left(port), "no run directory is left");
        drop(taken);
    }

    /// The URL this process connects to (JetStream readiness): an IPv6 host
    /// in brackets, an empty host (every interface) through the loopback
    /// address. Before, `nats://[::1]:4222` was probed as `nats://::1:4222`,
    /// which the client refuses, and an empty host could not be probed at all.
    #[test]
    fn client_urls_join_host_and_port() {
        assert_eq!("nats://127.0.0.1:4222", client_url("127.0.0.1", 4222));
        assert_eq!("nats://[::1]:4222", client_url("::1", 4222));
        assert_eq!("nats://[fe80::1%25en0]:4222", client_url("fe80::1%25en0", 4222));
        assert_eq!("nats://localhost:4222", client_url("localhost", 4222));
        assert_eq!("nats://127.0.0.1:4222", client_url("", 4222));
        assert_eq!("nats://127.0.0.1:4222", client_url("0.0.0.0", 4222));
        assert_eq!("nats://[::1]:4222", client_url("::", 4222));
        for url in ["nats://[::1]:4222", "nats://127.0.0.1:4222"] {
            assert!(url.parse::<async_nats::ServerAddr>().is_ok(), "{url}");
        }
    }

    fn peer_config() -> Config {
        Config {
            name: "one".into(),
            cluster_addr: "nats://0.0.0.0:5222".into(),
            routes: vec!["nats://node:5222".into()],
            gateway_addr: "nats://[::]:7222".into(),
            gateways: vec!["east:nats://a:7222,nats://b:7222".into()],
            ..Config::new()
        }
    }

    #[test]
    fn peer_authorization_uses_listener_credentials_and_preserves_remote_overrides() {
        let mut c = peer_config();
        c.cluster_addr = "nats://rt%40secret@0.0.0.0:5222".into();
        c.routes.push("nats://remote:other@node2:5222".into());
        c.gateway_addr = "nats://east:gw%3Asecret@[::]:7222".into();
        c.gateways.push("west:nats://remoteToken@c:7222".into());
        c.secret_base = "appSecret".into();
        let service = Service::new(&c);
        let text = service.server_config().unwrap();
        let (cluster, gateway) = text.split_once("gateway: {").unwrap();
        assert!(cluster.contains("authorization: {\n    user: \"cabby\"\n    password: \"rt@secret\""));
        assert!(cluster.contains("nats://cabby:rt%40secret@node:5222"));
        assert!(cluster.contains("nats://remote:other@node2:5222"));
        assert!(gateway.contains("authorization: {\n    user: \"east\"\n    password: \"gw:secret\""));
        for host in ["a", "b"] {
            assert!(gateway.contains(&format!("nats://east:gw%3Asecret@{host}:7222")));
        }
        assert!(gateway.contains("nats://cabby:remoteToken@c:7222"));
        assert!(c.anonymous_warnings().is_empty());
        for log in [format!("{c:?}"), service.description()] {
            for secret in ["secret", "remote", "other", "appSecret"] {
                assert!(!log.contains(secret), "{log}");
            }
        }
    }

    #[test]
    fn first_peer_with_credentials_can_supply_the_listener_and_other_peers() {
        let mut c = peer_config();
        c.routes.push("nats://alice:route@node2:5222".into());
        c.gateways.push("west:nats://gwToken@c:7222".into());
        let text = Service::new(&c).server_config().unwrap();
        assert!(text.contains("user: \"alice\"\n    password: \"route\""));
        assert!(text.contains("nats://alice:route@node:5222"));
        assert!(text.contains("user: \"cabby\"\n    password: \"gwToken\""));
        assert!(text.contains("nats://cabby:gwToken@a:7222"));
        assert!(c.anonymous_warnings().is_empty());
    }

    #[test]
    fn derived_peer_passwords_are_stable_and_distinct() {
        for (base, client) in [("appSecret", ""), ("", "clientSecret@"), ("", "alice:clientSecret@")] {
            let mut c = peer_config();
            c.secret_base = base.into();
            c.service_addr = format!("nats://{client}127.0.0.1:4222");
            let cluster = c.cluster_auth().unwrap().unwrap().password;
            let gateway = c.gateway_auth().unwrap().unwrap().password;
            assert_ne!(cluster, gateway);
            assert_eq!(64, cluster.len());
            assert!(c.anonymous_warnings().is_empty());
            c.name = "two".into();
            let text = Service::new(&c).server_config().unwrap();
            assert!(text.contains(&format!("nats://cabby:{cluster}@node:5222")));
            assert!(text.contains(&format!("nats://cabby:{gateway}@a:7222")));
            for password in [cluster, gateway] {
                assert!(text.contains(&format!("password: \"{password}\"")));
                assert!(!Service::new(&c).description().contains(&password));
            }
            assert!(!text.contains("appSecret"));
        }
    }

    #[test]
    fn only_unauthenticated_external_peer_listeners_warn() {
        let mut c = peer_config();
        let warnings = c.anonymous_warnings();
        assert_eq!(2, warnings.len());
        assert!(warnings[0].contains("--enats_cluster"));
        assert!(warnings[1].contains("--enats_gateway"));
        c.cluster_addr = "nats://[::1]:5222".into();
        assert_eq!(vec![warnings[1]], c.anonymous_warnings());
        c.gateway_addr = "nats://localhost:7222".into();
        assert!(c.anonymous_warnings().is_empty());
        assert!(!Service::new(&c).server_config().unwrap().contains("authorization"));
    }

    #[test]
    fn invalid_peer_credentials_and_child_diagnostics_keep_secrets_out_of_errors() {
        for bad in ["@host:7222", ":badSecret@host:7222", "badSecret%zz@host:7222", "$2a$10$badSecret@host:7222"] {
            let mut c = peer_config();
            c.gateways.push(format!("west:nats://{bad}"));
            let err = Service::new(&c).server_config().unwrap_err().0;
            assert!(err.contains("--enats_gateways") && !err.contains("badSecret"), "{err}");
        }
        let tail = Mutex::new(OutputTail::default());
        drain_output(&b"route nats://user:badSecret@host:5222\n"[..], &tail, None);
        assert!(!lock(&tail).text(OUTPUT_LIMIT).contains("badSecret"));
    }

    #[test]
    fn real_server_requires_authentication_on_both_peer_ports() {
        let Some((bin, _turn)) = real_server() else { return };
        let [client, cluster, gateway] = [(); 3].map(|()| free_port());
        let service = Service::new(&Config {
            service_addr: format!("nats://127.0.0.1:{client}"),
            cluster_addr: format!("nats://token@127.0.0.1:{cluster}"),
            gateway_addr: format!("nats://user:pass@127.0.0.1:{gateway}"),
            ..Config::new()
        });
        start_or_retry(&service, &bin).expect("authenticated peer listeners");
        for port in [cluster, gateway] {
            let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut info = String::new();
            BufReader::new(stream).read_line(&mut info).unwrap();
            let info: serde_json::Value = serde_json::from_str(info.strip_prefix("INFO ").unwrap()).unwrap();
            assert_eq!(true, info["auth_required"]);
        }
        service.shutdown().unwrap();
    }

    /// IPv6 addresses in the configuration file: hosts without brackets,
    /// routes and gateway URLs as given.
    #[test]
    fn server_config_with_ipv6_addresses() {
        let config = Config {
            name: "n1".into(),
            service_addr: "nats://[::1]:4242".into(),
            cluster_addr: "nats://[::1]:4342".into(),
            cluster_name: "c1".into(),
            gateway_addr: "nats://[::1]:4442".into(),
            gateways: vec!["c2:nats://[::1]:4443,nats://[::1]:4444".into()],
            routes: vec!["nats://[::1]:4343".into()],
            ..Config::new()
        };
        let conf = Service::new(&config).server_config().unwrap();
        for line in [
            "host: \"::1\"\nport: 4242",
            "  name: \"c1\"\n  host: \"::1\"\n  port: 4342",
            "  routes: [\"nats://[::1]:4343\"]",
            "gateway: {\n  name: \"c1\"\n  host: \"::1\"\n  port: 4442",
            "{ name: \"c2\", urls: [\"nats://[::1]:4443\", \"nats://[::1]:4444\"] }",
        ] {
            assert!(conf.contains(line), "{line:?} not in:\n{conf}");
        }
    }

    #[test]
    fn server_config_mirrors_upstream_options() {
        let config = Config {
            name: "n1".into(),
            service_addr: "nats://127.0.0.1:4242".into(),
            cluster_addr: "nats://127.0.0.1:4342".into(),
            cluster_name: "c1".into(),
            gateway_addr: "nats://127.0.0.1:4442".into(),
            gateways: vec!["c2:nats://127.0.0.1:4443,nats://127.0.0.1:4444".into()],
            routes: vec!["nats://127.0.0.1:4343".into()],
            jetstream: true,
            store_dir: "/tmp/store".into(),
            max_payload: 2048,
            ..Config::new()
        };
        let conf = Service::new(&config).server_config().unwrap();
        for line in [
            "server_name: \"n1\"",
            "host: \"127.0.0.1\"\nport: 4242",
            "max_payload: 2048",
            "store_dir: \"/tmp/store\"",
            "  name: \"c1\"\n  host: \"127.0.0.1\"\n  port: 4342",
            "  routes: [\"nats://127.0.0.1:4343\"]",
            "gateway: {\n  name: \"c1\"\n  host: \"127.0.0.1\"\n  port: 4442",
            "{ name: \"c2\", urls: [\"nats://127.0.0.1:4443\", \"nats://127.0.0.1:4444\"] }",
        ] {
            assert!(conf.contains(line), "{line:?} not in:\n{conf}");
        }

        let mut no_port = Config::new();
        no_port.service_addr = "nats://127.0.0.1".into();
        assert_eq!(
            "failed to parse NATS server URL, can not fetch port",
            Service::new(&no_port).server_config().unwrap_err().0
        );
    }

    #[test]
    fn generated_server_name() {
        let service = Service::new(&Config::new());
        let name = service.server_name();
        assert!(name.starts_with("nats-127.0.0.1-4222-"), "{name}");
        assert_eq!(name, service.server_name());
    }

    /// The tests that run a real server take turns ([`real_server`]). Each
    /// picks a port with [`free_port`], which is free again until its server
    /// binds it: tests run at once could be given the same port, and one of
    /// their servers would fail to start, its address in use. (Before
    /// readiness checked the server's name, such a server was taken for
    /// ready, and its configuration file removed before it was read.)
    static REAL_SERVER_TURN: Mutex<()> = Mutex::new(());

    /// [`test_server_binary`], and the turn to run it, held until the test ends.
    fn real_server() -> Option<(PathBuf, MutexGuard<'static, ()>)> {
        let bin = test_server_binary()?;
        Some((bin, lock(&REAL_SERVER_TURN)))
    }

    /// The `nats-server` for tests that run the real server: the configured one
    /// (`CABBY_NATS_SERVER_BIN`, then `CABBY_NATS_SERVER`), else the test services
    /// binary (`target/test-services/nats-server`, built by the test kit), if it exists.
    fn test_server_binary() -> Option<PathBuf> {
        let built = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/test-services/nats-server");
        configured_server_binary(|k| std::env::var_os(k)).or(Some(built)).filter(|p| p.is_file())
    }

    /// Starts `service` with `bin`, and again when the server misses its start
    /// bound ([`SERVER_START_TIMEOUT`]), as a busy machine can make it: at most
    /// three attempts. Any other failure, or a third miss, is returned.
    fn start_or_retry(service: &Service, bin: &Path) -> Result<(), EnatsError> {
        for _ in 1..3 {
            match service.start_with(bin) {
                Err(e) if e.0.starts_with("failed to start NATS server within") => {
                    eprintln!("enats test: {e}; starting again");
                    service.shutdown()?;
                }
                started => return started,
            }
        }
        service.start_with(bin)
    }

    /// Runs the real server when [`test_server_binary`] finds one.
    #[test]
    fn starts_and_stops_nats_server() {
        let Some((bin, _turn)) = real_server() else { return };
        let port = free_port();
        let store = std::env::temp_dir().join(format!("cabby-enats-test-{port}"));
        let config = Config {
            service_addr: format!("nats://127.0.0.1:{port}"),
            jetstream: true,
            store_dir: store.display().to_string(),
            ..Config::new()
        };
        let service = Service::new(&config);
        start_or_retry(&service, &bin).expect("start");
        service.wait_jetstream_ready(10).expect("JetStream ready");
        service.shutdown().expect("shutdown");
        assert!(TcpStream::connect(("127.0.0.1", port)).is_err());
        let _ = std::fs::remove_dir_all(store);
    }

    /// A server on an IPv6 address, and one on every interface (an empty
    /// host), start and report JetStream ready. Before, the second failed to
    /// start ("failed to start NATS server within 5 seconds": the readiness
    /// probe could not resolve the empty host), and JetStream readiness was
    /// never reported for the first.
    #[test]
    fn starts_on_ipv6_and_on_every_interface() {
        let Some((bin, _turn)) = real_server() else { return };
        let v6 = free_port_on(std::net::Ipv6Addr::LOCALHOST.into()).map(|port| ("[::1]", port));
        let any = Some(("", free_port()));
        for (host, port) in [v6, any].into_iter().flatten() {
            let store = std::env::temp_dir().join(format!("cabby-enats-test-{port}"));
            let config = Config {
                service_addr: format!("nats://{host}:{port}"),
                jetstream: true,
                store_dir: store.display().to_string(),
                ..Config::new()
            };
            let service = Service::new(&config);
            start_or_retry(&service, &bin).unwrap_or_else(|e| panic!("start on {host:?}: {e}"));
            service.wait_jetstream_ready(10).unwrap_or_else(|e| panic!("JetStream ready on {host:?}: {e}"));
            service.shutdown().expect("shutdown");
            let _ = std::fs::remove_dir_all(store);
        }
    }

    /// Pins D-217: credentials in the service address go to the server's
    /// configuration, which requires them of clients; a server without
    /// them on an address other hosts may reach is told of at start-up.
    #[test]
    fn deviation_d217_credentials_in_the_service_address() {
        let conf = |addr: &str| Service::new(&Config { service_addr: addr.into(), ..Config::new() }).server_config();
        let text = conf("nats://s%40cret@0.0.0.0:4222").unwrap();
        assert!(text.contains("host: \"0.0.0.0\"\nport: 4222\nauthorization: {\n  token: \"s@cret\"\n}\n"), "{text}");
        let text = conf("nats://alice:pa%3Ass@127.0.0.1:4222").unwrap();
        assert!(text.contains("authorization: {\n  user: \"alice\"\n  password: \"pa:ss\"\n}\n"), "{text}");
        assert!(!conf("nats://127.0.0.1:4222").unwrap().contains("authorization"));
        // The ports file is the started server's concern, not the printed configuration's.
        assert!(!conf("nats://127.0.0.1:4222").unwrap().contains("ports_file_dir"));
        // The started line shows no character of them.
        for addr in ["nats://Qx7mZp9Lw@0.0.0.0:4222", "nats://alice:Qx7mZp9Lw@0.0.0.0:4222"] {
            assert_eq!("Embedded NATS server started: nats://0.0.0.0:4222", started_message(addr), "{addr}");
        }
        // Control characters as nats-server reads them (`\xXX`, not JSON's `\u0001`).
        let text = conf("nats://a%01b%22c%5Cd%09e%7F@127.0.0.1:4222").unwrap();
        assert!(text.contains(r#"token: "a\x01b\"c\\d\te\x7f""#), "{text}");

        // Credentials the server would not require, or would read as a hash,
        // stop the start, with an error that names no secret.
        for (addr, why) in [
            ("nats://@0.0.0.0:4222", "the token is empty"),
            ("nats://:Qx7mZp9@0.0.0.0:4222", "the user is empty"),
            ("nats://$2a$10$Qx7mZp9@0.0.0.0:4222", "bcrypt"),
            ("nats://alice:$2y$11$Qx7mZp9@0.0.0.0:4222", "bcrypt"),
            ("nats://$2x$04$Qx7mZp9@0.0.0.0:4222", "bcrypt"),
            ("nats://Qx7m,Zp9Lw@0.0.0.0:4222", "can't be read"),
            ("nats://alice:Qx7m,Zp9Lw@0.0.0.0:4222", "can't be read"),
            ("nats://Qx7m Zp9Lw@0.0.0.0:4222", "can't be read"),
            ("nats://alice:Qx7m Zp9Lw@0.0.0.0:4222", "can't be read"),
            // A single URL: a comma would make clients read the first one only.
            ("nats://a@Qx7mZp9Lw,more@0.0.0.0:4222", "can't be read"),
            ("nats://Qx7m%zzZp9Lw@0.0.0.0:4222", "can't be read"),
            ("nats://Qx7m\u{e9}Zp9Lw@0.0.0.0:4222", "can't be read"),
            ("nats://0.0.0.0:4222/Qx7m@Zp9Lw", "can't be read"),
            ("nats://[Qx7mZp9Lw@0.0.0.0:4222", "can't be read"),
        ] {
            let err = conf(addr).expect_err(addr).to_string();
            let named = err.contains("Qx7m") || err.contains("Zp9");
            let address = if why == "can't be read" { "(--enats_addr)" } else { "0.0.0.0:4222" };
            assert!(err.contains(why) && err.contains(address) && !named, "{addr}: {err}");
        }
        let text = conf("nats://Qx7m%2CZp9%20Lw@127.0.0.1:4222").unwrap();
        assert!(text.contains(r#"token: "Qx7m,Zp9 Lw""#), "escaped, they are read: {text}");
        for addr in ["Qx7mZp9Lw@0.0.0.0:4222", "nats://Qx7mZp9Lw@0.0.0.0:4222,nats://0.0.0.0:4223"] {
            let err = conf(addr).expect_err(addr).to_string();
            assert!(!err.contains("Qx7m") && !err.contains("Zp9"), "{addr}: {err}");
        }
        for secret in ["$2$04$abc", "$2a$1x$", "$2c$10$", "$2a$10", "x$2a$10$", "$3a$10$"] {
            assert!(!is_bcrypt_hash(secret), "{secret}");
        }
        assert!(
            conf("nats://alice:@127.0.0.1:4222").unwrap().contains("password: \"\""),
            "an empty password is required"
        );

        let open = |addr: &str| {
            Config { service_addr: addr.into(), ..Config::new() }.takes_anonymous_clients_from_other_hosts()
        };
        for addr in [
            "nats://0.0.0.0:4222",
            "nats://:4222",
            "nats://[::]:4222",
            "nats://10.0.0.5:4222",
            "nats://fly-local-6pn:4222",
        ] {
            assert!(open(addr), "{addr}");
        }
        // Credentials, or credentials that can't be read, which stop the
        // start before the warning.
        for addr in [
            "nats://127.0.0.1:4222",
            "nats://localhost:4222",
            "nats://LocalHost:4222",
            "nats://[::1]:4222",
            "nats://s3cr3t@0.0.0.0:4222",
            "nats://@0.0.0.0:4222",
            "nats://:pw@0.0.0.0:4222",
        ] {
            assert!(!open(addr), "{addr}");
        }
    }

    /// A port no one listens on now, below the ranges systems hand out for
    /// port 0 (from 32768 on Linux, 49152 on macOS): a listener a test binds
    /// to port 0 meanwhile ([`answering`]) never takes it before the server.
    /// Each port is handed out once per test run, so tests that run at once
    /// never get the same one.
    fn free_port() -> u16 {
        free_port_on(std::net::Ipv4Addr::LOCALHOST.into()).expect("the IPv4 loopback address")
    }

    /// [`free_port`] on `ip`; `None` when this machine has no such address.
    fn free_port_on(ip: std::net::IpAddr) -> Option<u16> {
        use std::hash::{BuildHasher, Hasher};
        use std::sync::atomic::{AtomicU64, Ordering};
        const FIRST: u64 = 20_000;
        const PORTS: u64 = 12_000;
        // From a random start, so that test runs at once take other ports.
        static START: OnceLock<u64> = OnceLock::new();
        static HANDED_OUT: AtomicU64 = AtomicU64::new(0);
        let start = *START.get_or_init(|| std::collections::hash_map::RandomState::new().build_hasher().finish());
        std::net::TcpListener::bind((ip, 0)).ok()?;
        loop {
            let n = start.wrapping_add(HANDED_OUT.fetch_add(1, Ordering::Relaxed));
            let port = u16::try_from(FIRST + n % PORTS).expect("below 32000");
            if std::net::TcpListener::bind((ip, port)).is_ok() {
                return Some(port);
            }
        }
    }

    /// Whether a client connecting to `url` (credentials in it, if any)
    /// gets a connection and can publish within 5 s.
    fn client_publishes(url: &str) -> bool {
        let config = crate::nats::NatsConfig { servers: url.to_owned(), ..crate::nats::NatsConfig::new() };
        cabby_core::nats::client::block_on(async move {
            let Ok(client) = cabby_core::nats::client::connect(&config, Logger::root(), |_| {}).await else {
                return false;
            };
            client.publish("cabby.d217", "{}".into()).await.is_ok()
                && tokio::time::timeout(Duration::from_secs(5), client.flush()).await.is_ok_and(|r| r.is_ok())
        })
    }

    /// Pins D-217: credentials in the service address (here a token) are
    /// required of the server's clients: a client without them is refused,
    /// one with them (Cabby's own, whose server URL is that address) is
    /// taken. Without credentials the server takes any client that reaches
    /// it, on the loopback address by default.
    #[test]
    fn deviation_d217_the_credentials_of_the_service_address_are_required() {
        let Some((bin, _turn)) = real_server() else { return };
        assert_eq!("nats://127.0.0.1:4222", Config::new().service_addr, "loopback by default");
        for (addr, anonymous_taken) in [
            ("nats://s3cr3t@127.0.0.1", false),
            // Control characters, a quote and a backslash, as the server reads them.
            ("nats://a%01b%22c%5Cd%09e@127.0.0.1", false),
            ("nats://alice:pa%01ss@127.0.0.1", false),
            ("nats://alice:@127.0.0.1", false),
            ("nats://127.0.0.1", true),
        ] {
            let port = free_port();
            let service_addr = format!("{addr}:{port}");
            let service = Service::new(&Config { service_addr: service_addr.clone(), ..Config::new() });
            start_or_retry(&service, &bin).expect("start");
            let anonymous = format!("nats://127.0.0.1:{port}");
            let taken =
                cabby_core::nats::client::block_on(async move { async_connect(&anonymous, &anonymous).await.is_ok() });
            assert_eq!(anonymous_taken, taken, "a client without credentials, {addr}");
            assert!(client_publishes(&service_addr), "a client with the address's credentials, {addr}");
            service.shutdown().expect("shutdown");
        }
        // Credentials the server would not require: no server starts.
        for addr in ["nats://@127.0.0.1", "nats://:Qx7mZp9@127.0.0.1"] {
            let port = free_port();
            let service = Service::new(&Config { service_addr: format!("{addr}:{port}"), ..Config::new() });
            let err = service.start_with(&bin).expect_err(addr).to_string();
            assert!(!err.contains("Qx7m"), "{addr}: {err}");
            assert!(lock(&service.running).is_none(), "{addr}: no server");
            assert!(TcpStream::connect(("127.0.0.1", port)).is_err(), "{addr}: nothing listens");
        }
    }

    /// Pins D-217: the wait for JetStream presents the credentials of the
    /// service address: a server with a token and JetStream reports it ready.
    #[test]
    fn deviation_d217_the_jetstream_wait_presents_the_credentials() {
        let Some((bin, _turn)) = real_server() else { return };
        let port = free_port();
        let store = std::env::temp_dir().join(format!("cabby-enats-test-{port}"));
        let config = Config {
            service_addr: format!("nats://s3cr3t@127.0.0.1:{port}"),
            jetstream: true,
            store_dir: store.display().to_string(),
            ..Config::new()
        };
        let service = Service::new(&config);
        start_or_retry(&service, &bin).expect("start");
        let ready = service.wait_jetstream_ready(5);
        service.shutdown().expect("shutdown");
        let _ = std::fs::remove_dir_all(store);
        ready.expect("JetStream ready");
    }

    /// Pins D-217: the credentials of the service address reach the server
    /// in its configuration file only, which is the owner's alone (`0600`,
    /// pinned by `config_file_and_store_dir_are_private`) and goes once the server has
    /// read it: not in the arguments of the server or of its watchdog, which
    /// other users of the machine can list.
    #[test]
    fn deviation_d217_the_credentials_stay_out_of_process_arguments() {
        let Some((bin, _turn)) = real_server() else { return };
        let service_addr = format!("nats://Qx7m%40Zp9%3ALw@127.0.0.1:{}", free_port());
        let service = Service::new(&Config { service_addr, ..Config::new() });
        start_or_retry(&service, &bin).expect("start");
        let (pids, conf) = {
            let running = lock(&service.running);
            let r = running.as_ref().expect("running");
            (
                std::iter::once(r.child.id()).chain(r.watchdog.as_ref().map(Child::id)).collect::<Vec<_>>(),
                r.dir.join(CONF_FILE),
            )
        };
        for pid in pids {
            let ps = Command::new("ps").args(["-o", "args=", "-p", &pid.to_string()]).output().expect("ps");
            let args = String::from_utf8_lossy(&ps.stdout);
            assert!(!args.trim().is_empty(), "process {pid} is listed");
            assert!(!args.contains("Qx7m") && !args.contains("Zp9"), "process {pid}: {args}");
        }
        assert!(!conf.exists(), "the configuration goes once the server has read it");
        assert!(client_publishes(&service.config.service_addr), "the server requires the token it read");
        service.shutdown().expect("shutdown");
    }

    /// Pins D-217: the errors of a client the server refuses (wrong token,
    /// wrong user and password) and of one that finds no server name no
    /// credentials, the client's or the server's.
    #[test]
    fn deviation_d217_connection_errors_name_no_credentials() {
        let Some((bin, _turn)) = real_server() else { return };
        let port = free_port();
        let service =
            Service::new(&Config { service_addr: format!("nats://Rt5vYh2n@127.0.0.1:{port}"), ..Config::new() });
        start_or_retry(&service, &bin).expect("start");
        let closed = free_port();
        for url in [
            format!("nats://Qx7m%40Zp9@127.0.0.1:{port}"),
            format!("nats://alice:Qx7m%3AZp9@127.0.0.1:{port}"),
            format!("nats://Qx7m%40Zp9@127.0.0.1:{closed}"),
        ] {
            let err = cabby_core::nats::client::block_on({
                let url = url.clone();
                async move { async_connect(&url, &url).await.err().map(|e| format!("{e} {e:?}")) }
            })
            .expect("refused");
            for piece in ["Qx7m", "Zp9", "Rt5v", "Yh2n"] {
                assert!(!err.contains(piece), "{url}: {err}");
            }
        }
        service.shutdown().expect("shutdown");
    }

    /// Pins D-217: two servers clustered with routes, each with a token in
    /// its service address (the documented settings), relay their clients'
    /// messages: the routes need no client credentials.
    #[test]
    fn deviation_d217_servers_with_tokens_cluster_over_routes() {
        let Some((bin, _turn)) = real_server() else { return };
        let [a, b, ca, cb] = [(); 4].map(|()| free_port());
        let node = |port: u16, cluster: u16, routes: Vec<String>| {
            Service::new(&Config {
                name: format!("enats-test-{port}"),
                service_addr: format!("nats://s3cr3t@127.0.0.1:{port}"),
                cluster_addr: format!("nats://127.0.0.1:{cluster}"),
                routes,
                ..Config::new()
            })
        };
        let one = node(a, ca, Vec::new());
        start_or_retry(&one, &bin).expect("start one");
        let two = node(b, cb, vec![format!("nats://127.0.0.1:{ca}")]);
        start_or_retry(&two, &bin).expect("start two");

        // Bounded as a whole: a client that never connects, or a flush that
        // never ends, fails the test, and the servers still stop.
        let relayed = cabby_core::nats::client::block_on(async move {
            use futures_util::StreamExt as _;
            let connect = |port: u16| {
                let servers = format!("nats://s3cr3t@127.0.0.1:{port}");
                async move {
                    let config = crate::nats::NatsConfig { servers, ..crate::nats::NatsConfig::new() };
                    cabby_core::nats::client::connect(&config, Logger::root(), |_| {}).await.ok()
                }
            };
            let relay = async {
                let (sender, receiver) = (connect(a).await?, connect(b).await?);
                let mut sub = receiver.subscribe("relay").await.ok()?;
                receiver.flush().await.ok()?;
                loop {
                    sender.publish("relay", "hello".into()).await.ok()?;
                    if let Ok(Some(msg)) = tokio::time::timeout(Duration::from_millis(200), sub.next()).await {
                        return Some(msg.payload == "hello");
                    }
                }
            };
            tokio::time::timeout(Duration::from_secs(30), relay).await.ok().flatten().unwrap_or(false)
        });
        assert!(relayed, "the cluster relays a message");
        two.shutdown().expect("shutdown two");
        one.shutdown().expect("shutdown one");
    }

    /// A run directory of the watchdog's own, with a file in it, to see it
    /// removed.
    fn watchdog_run_dir(name: &str) -> PathBuf {
        let dir = scratch(&format!("watchdog-{name}"));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join(CONF_FILE), "").unwrap();
        dir
    }

    /// Waits up to `within` for `child` to exit.
    fn exit_of(child: &mut Child, within: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + within;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => return Some(status),
                _ if Instant::now() >= deadline => return None,
                _ => std::thread::sleep(PROBE_INTERVAL),
            }
        }
    }

    /// When its input ends (this process's end of the pipe closes, as the
    /// system does for a killed process), the watchdog stops the server, which
    /// then frees its port, and removes the configuration file. The server's
    /// exit is reported as any other (D-044).
    #[test]
    fn the_watchdog_stops_the_server_when_its_input_ends() {
        let Some((bin, _turn)) = real_server() else { return };
        let port = free_port();
        let config = Config { service_addr: format!("nats://127.0.0.1:{port}"), ..Config::new() };
        let service = Service::new(&config);
        let (tx, rx) = std::sync::mpsc::channel();
        let tx = Mutex::new(tx);
        service.on_exit(move |e| {
            let _ = lock(&tx).send(e);
        });
        start_or_retry(&service, &bin).expect("start");
        let server = lock(&service.running).as_ref().map(|r| r.child.id()).expect("running");

        let conf = watchdog_run_dir("stops");
        let (input, end) = std::io::pipe().unwrap();
        let watching = std::thread::spawn({
            let conf = conf.clone();
            move || watchdog(input, server, &conf, SHUTDOWN_TIMEOUT)
        });
        drop(end);

        let err = rx.recv_timeout(Duration::from_secs(5)).expect("the server stopped");
        assert!(err.0.starts_with("embedded NATS server exited unexpectedly: "), "{err}");
        assert!(TcpStream::connect(("127.0.0.1", port)).is_err(), "the port is free");
        watching.join().unwrap();
        assert!(!conf.exists(), "the run directory is removed");
    }

    /// A server that does not exit on SIGINT is killed once the grace period
    /// is over. Before, the watchdog only sent SIGINT, and such a server kept
    /// running.
    #[cfg(unix)]
    #[test]
    fn the_watchdog_kills_a_server_that_ignores_sigint() {
        use std::os::unix::process::ExitStatusExt;

        let mut command = Command::new("/bin/sh");
        command.arg("-c").arg("trap '' INT; echo ready; while :; do sleep 1; done").stdout(Stdio::piped());
        own_process_group(&mut command);
        let mut server = command.spawn().unwrap();
        let mut ready = String::new();
        BufReader::new(server.stdout.take().unwrap()).read_line(&mut ready).unwrap();
        assert_eq!("ready\n", ready, "SIGINT is ignored from here");

        let conf = watchdog_run_dir("kills");
        let (input, end) = std::io::pipe().unwrap();
        let watching = std::thread::spawn({
            let (conf, pid) = (conf.clone(), server.id());
            move || watchdog(input, pid, &conf, Duration::from_millis(200))
        });
        drop(end);

        let status = exit_of(&mut server, Duration::from_secs(5));
        if status.is_none() {
            let _ = server.kill();
        }
        assert_eq!(Some(signals::Signal::KILL.as_raw()), status.and_then(|s| s.signal()), "{status:?}");
        watching.join().unwrap();
        assert!(!conf.exists(), "the run directory is removed");
    }

    /// A shutdown stops the watchdog without a signal from it. The unit tests
    /// do not run the `cabby` executable, so a stand-in takes the watchdog's
    /// place (the feature tests run the real one).
    #[cfg(unix)]
    #[test]
    fn a_shutdown_stops_the_watchdog() {
        let Some((bin, _turn)) = real_server() else { return };
        let port = free_port();
        let config = Config { service_addr: format!("nats://127.0.0.1:{port}"), ..Config::new() };
        let service = Service::new(&config);
        start_or_retry(&service, &bin).expect("start");
        let mut command = Command::new("sleep");
        own_process_group(command.arg("30"));
        let stand_in = command.spawn().expect("a stand-in watchdog");
        let watchdog = stand_in.id();
        lock(&service.running).as_mut().expect("running").watchdog = Some(stand_in);

        service.shutdown().expect("shutdown");

        assert!(!signals::exists(watchdog), "the watchdog has ended");
    }

    /// The watchdog takes only a server's process group, never 0, 1 (which
    /// `kill(2)` reads as every process) or what is no process ID, and only a
    /// server's run directory. Checked without running the watchdog or
    /// sending a signal: nothing here may hand 0 or 1 to a call that can reach
    /// `kill(2)`.
    #[cfg(unix)]
    #[test]
    fn the_watchdog_takes_only_a_servers_group_and_run_directory() {
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        let run_dir = "/nonexistent/cabby-enats-1-4222-x";
        assert_eq!(Some((4242, Path::new(run_dir))), watchdog_args(&args(&["4242", run_dir])));
        for pid in ["0", "1", "-1", "-12345", "4294967295", "2147483648", "x", ""] {
            assert_eq!(None, watchdog_args(&args(&[pid, run_dir])), "{pid}");
        }
        for dir in ["/tmp", "/tmp/c.conf", "/nonexistent/other-1-4222-x", "/nonexistent/cabby-enats-x/..", "/", ""] {
            assert_eq!(None, watchdog_args(&args(&["4242", dir])), "{dir}");
        }
        assert_eq!(None, watchdog_args(&args(&["4242"])));
        assert_eq!(None, watchdog_args(&args(&["4242", run_dir, "more"])));
        for id in [0, 1, u32::MAX, 1 << 31] {
            assert!(!signals::is_group(id), "{id}");
        }
        assert!(signals::is_group(2) && signals::is_group(i32::MAX as u32));
    }

    /// Pins D-217: a service address the server starts with has the
    /// credentials Cabby's clients present to it: the server and its
    /// clients read them alike, or the start stops (the clients would be
    /// refused). Across generated forms of users, passwords, schemes and
    /// hosts.
    #[test]
    fn deviation_d217_the_server_and_its_clients_read_the_credentials_alike() {
        let users = [
            "tok", "", "a%40b", "a%3Ab", "to^ken", "t%FFk", "t\tk", "t\nk", "al ice", "a%zz", "\u{e9}", "t%C3%A9",
            "a,b", "a/b", "a?b", "a#b", "a[b", "a%25b", "a+b", "a@b", "a%00b",
        ];
        let passwords = [None, Some(""), Some("p"), Some("p%3Aq"), Some("p:q"), Some("p@q"), Some("p%FF"), Some("p\t")];
        let schemes = ["nats://", "tls://", "//", ""];
        let hosts = ["127.0.0.1:4222", "[::1]:4222", ":4222", "localhost:4222"];
        let (mut accepted, mut refused) = (0, 0);
        for user in users {
            for password in passwords {
                for scheme in schemes {
                    for host in hosts {
                        let info = password.map_or_else(|| user.to_owned(), |p| format!("{user}:{p}"));
                        let addr = format!("{scheme}{info}@{host}");
                        match required_credentials(&addr) {
                            Ok(required) => {
                                accepted += 1;
                                assert_eq!(required, url_credentials(&addr), "{addr:?}");
                            }
                            Err(e) => {
                                refused += 1;
                                assert!(!e.0.contains(user) || user.len() < 3, "{addr:?}: {e}");
                            }
                        }
                    }
                }
            }
        }
        assert!(accepted > 100 && refused > 100, "{accepted} accepted, {refused} refused");
    }

    /// Pins D-217: the description and the gateway errors show addresses
    /// without credentials, as `Debug` output does.
    #[test]
    fn deviation_d217_the_description_and_gateway_errors_name_no_credentials() {
        let service = Service::new(&Config {
            cluster_addr: "nats://Qx7mZp9Lw@127.0.0.1:6222".into(),
            cluster_name: "c1".into(),
            routes: vec!["nats://alice:Qx7mZp9Lw@127.0.0.1:6223".into()],
            gateway_addr: "nats://Qx7mZp9Lw@127.0.0.1:7222".into(),
            gateway_advertise: "nats://Qx7mZp9Lw@gw.example:7222".into(),
            gateways: vec!["Qx7mZp9Lw@gw.example".into()],
            ..Config::new()
        });
        let description = service.description();
        assert!(description.contains("cluster: nats://127.0.0.1:6222"), "{description}");
        assert!(!description.contains("Qx7m"), "{description}");
        let err = service.server_config().expect_err("a gateway without a name").to_string();
        assert!(err.contains("gateway has unknown format") && !err.contains("Qx7m"), "{err}");
    }

    /// An exit is seen without reaping the server: its process ID, and its
    /// process group's, stays taken until the caller reaps it, once the
    /// watchdog that signals the group is stopped. A reaped server still
    /// reads as exited.
    #[cfg(unix)]
    #[test]
    fn an_exit_is_seen_without_reaping_the_server() {
        use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};

        let unreaped = |child: &Child| {
            let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
            matches!(waitid(WaitId::Pid(Pid::from_child(child)), options), Ok(Some(_)))
        };
        let mut child = Command::new("/bin/sh").arg("-c").arg("exit 3").spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !has_exited(&mut child) {
            assert!(Instant::now() < deadline, "the exit");
            std::thread::sleep(PROBE_INTERVAL);
        }
        assert!(unreaped(&child), "seen exited, not reaped");
        assert_eq!("exit status: 3", exit_status(&mut child));
        assert!(!unreaped(&child), "reaped");
        assert!(has_exited(&mut child), "a reaped child reads as exited");
    }

    /// A stop ends what a server started, even once the server (a wrapper)
    /// has exited: SIGINT to its process group, then SIGKILL to the members
    /// left after the grace period.
    #[cfg(unix)]
    #[test]
    fn a_stop_ends_the_group_of_a_wrapper_that_has_exited() {
        let mut command = Command::new("/bin/sh");
        command.arg("-c").arg("trap '' INT; sleep 30 & echo $!").stdout(Stdio::piped());
        own_process_group(&mut command);
        let mut wrapper = command.spawn().unwrap();
        let mut line = String::new();
        BufReader::new(wrapper.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let program: u32 = line.trim().parse().unwrap();
        assert!(exit_of(&mut wrapper, Duration::from_secs(5)).is_some(), "the wrapper exits");
        assert!(process_left(program, Duration::ZERO), "its program, which ignores SIGINT, stays");

        stop_child(&mut wrapper, Duration::from_millis(200));
        assert!(!process_left(program, Duration::from_secs(2)), "the program is stopped");
    }

    /// When a wrapper that ran the server in the background exits, the
    /// supervision reports the exit and stops the server it left.
    #[cfg(unix)]
    #[test]
    fn the_exit_of_a_wrapper_stops_the_server_it_left() {
        let Some((real, _turn)) = real_server() else { return };
        let body = format!(
            "'{}' \"$@\" &\nwhile ! ls \"$(dirname \"$2\")\"/*.ports >/dev/null 2>&1; do sleep 0.05; done\nsleep 1\n",
            real.display()
        );
        let (dir, bin) = fake_server("wrapper-exits", &body);
        let port = free_port();
        let service = Service::new(&Config { service_addr: format!("nats://127.0.0.1:{port}"), ..Config::new() });
        let (tx, rx) = std::sync::mpsc::channel();
        let tx = Mutex::new(tx);
        service.on_exit(move |e| {
            let _ = lock(&tx).send(e);
        });
        start_or_retry(&service, &bin).expect("the server behind the wrapper starts");

        let err = rx.recv_timeout(Duration::from_secs(15)).expect("the wrapper's exit is reported");
        assert!(err.0.starts_with("embedded NATS server exited unexpectedly: "), "{err}");
        assert!(TcpStream::connect(("127.0.0.1", port)).is_err(), "the server it left is stopped");
        assert_eq!(0, run_files_left(port), "no run directory is left");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Only a process started under the watchdog's name runs the watchdog.
    #[test]
    fn the_watchdog_runs_only_under_its_name() {
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        assert_eq!(None, watchdog_main(&args(&["cabby", "--embed_nats"]), None));
        assert_eq!(None, watchdog_main(&[], None));
        // Arguments it refuses ([`watchdog_args`]) end it at once.
        assert_eq!(Some(ExitCode::FAILURE), watchdog_main(&args(&[WATCHDOG_ARG0]), None));
    }

    /// The server's output is read to its end, also past a line that is not
    /// UTF-8 (a traced message, say), which is kept with replacement
    /// characters. Reading used to stop at such a line: the server then
    /// wrote into a closed pipe, which stopped it.
    #[test]
    fn the_server_output_is_read_past_lines_that_are_not_utf8() {
        let output: &[u8] = b"first\n<<- [PUB \xff\xfe 2]\r\nlast\n";
        let tail = Mutex::new(OutputTail::default());
        drain_output(output, &tail, Some(&Logger::default()));
        assert_eq!("first\n<<- [PUB \u{fffd}\u{fffd} 2]\nlast\n", lock(&tail).text(OUTPUT_LIMIT));
    }

    #[test]
    fn keeps_only_the_tail_of_the_server_output() {
        let mut tail = OutputTail::default();
        let line = vec![b'x'; 1000];
        for _ in 0..1000 {
            tail.push_line(&line);
        }
        tail.push_line(b"last line");
        assert!(tail.buf.len() <= OUTPUT_LIMIT);
        assert_eq!("last line\n", tail.text(100), "the tail starts at a line boundary");
    }

    /// A service whose server runs is not started again. A second start used
    /// to replace the running server's handle: that server was then neither
    /// supervised nor stopped by a shutdown.
    #[test]
    fn a_running_service_is_not_started_again() {
        let service = Service::new(&Config::new());
        let child = Command::new("sleep").arg("30").spawn().expect("sleep");
        let pid = child.id();
        let running = Running {
            child,
            watchdog: None,
            output: Arc::default(),
            dir: scratch("conf"),
            host: "127.0.0.1".into(),
            port: 1,
        };
        *lock(&service.running) = Some(running);

        let err = service.start_with(Path::new("/usr/bin/true")).expect_err("a second start");
        assert!(err.0.ends_with("it is running already"), "{err}");
        assert_eq!(Some(pid), lock(&service.running).as_ref().map(|r| r.child.id()), "the running server is kept");
        service.shutdown().expect("shutdown");
    }

    /// A server that dies after starting is reported (upstream's in-process
    /// server cannot die and leave AnyCable running; the runner exits with the
    /// error). Pins D-044.
    #[test]
    fn deviation_d044_unexpected_server_exit_is_reported() {
        let Some((bin, _turn)) = real_server() else { return };
        let port = free_port();
        let config = Config { service_addr: format!("nats://127.0.0.1:{port}"), ..Config::new() };
        let service = Service::new(&config);
        let (tx, rx) = std::sync::mpsc::channel();
        let tx = Mutex::new(tx);
        service.on_exit(move |e| {
            let _ = lock(&tx).send(e);
        });
        start_or_retry(&service, &bin).expect("start");
        let pid = lock(&service.running).as_ref().expect("running").child.id();
        let killed = Command::new("kill").arg("-9").arg(pid.to_string()).status().expect("kill");
        assert!(killed.success());
        let err = rx.recv_timeout(Duration::from_secs(5)).expect("the exit is reported");
        assert!(err.0.starts_with("embedded NATS server exited unexpectedly: "), "{err}");
        assert!(lock(&service.running).is_none());
        assert_eq!(0, run_files_left(port), "the run directory is removed");
        service.shutdown().expect("shutdown after the exit is a no-op");
    }

    #[cfg(unix)]
    fn scratch(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!("cabby-enats-{tag}-{}-{}", std::process::id(), nanoid(8)))
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).expect("metadata").permissions().mode() & 0o777
    }

    #[cfg(unix)]
    fn my_uid() -> u32 {
        let (dir, owner) = create_run_dir(1).expect("a run directory");
        remove_run_files(&dir);
        owner
    }

    #[cfg(unix)]
    #[test]
    fn config_file_and_store_dir_are_private() {
        use std::os::unix::fs::MetadataExt;

        let (run, owner) = create_run_dir(4222).expect("a run directory");
        assert_eq!(0o700, mode(&run));
        assert_eq!(owner, std::fs::metadata(&run).unwrap().uid());
        let path = run.join(CONF_FILE);
        create_private_file(&path, |f| std::io::Write::write_all(f, b"port: 4222\n")).expect("write private config");
        assert_eq!(0o600, mode(&path));
        assert_eq!("port: 4222\n", std::fs::read_to_string(&path).expect("read"));
        // Never through a path that is there already, a symlink included.
        assert_eq!(std::io::ErrorKind::AlreadyExists, create_new_dir(&run).expect_err("an existing directory").kind());
        let link = scratch("run-link");
        std::os::unix::fs::symlink(&run, &link).unwrap();
        assert_eq!(std::io::ErrorKind::AlreadyExists, create_new_dir(&link).expect_err("a symlink").kind());
        let _ = std::fs::remove_file(&link);
        remove_run_files(&run);
        assert!(!run.exists());

        let dir = scratch("dir").join("store");
        std::fs::create_dir(dir.parent().unwrap()).unwrap();
        create_private_dir(&dir, owner).expect("create private dir");
        assert_eq!(0o700, mode(&dir));

        // An existing directory of this user is made private.
        std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        create_private_dir(&dir, owner).expect("an existing directory");
        assert_eq!(0o700, mode(&dir));
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_config_write_removes_the_file_and_names_it() {
        let path = scratch("failed-write");
        let err = create_private_file(&path, |_| Err(std::io::Error::other("disk full"))).expect_err("the fill fails");
        assert!(!path.exists(), "the file is removed");
        assert_eq!(format!("{}: disk full", path.display()), err.to_string());

        // An existing path is never reused.
        std::fs::write(&path, "x").unwrap();
        let err = create_private_file(&path, |_| Ok(())).expect_err("the path exists");
        assert!(err.to_string().starts_with(&format!("{}: ", path.display())), "{err}");
        assert_eq!("x", std::fs::read_to_string(&path).unwrap());
        let _ = std::fs::remove_file(&path);
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_store_dir_is_refused_and_its_target_left_alone() {
        use std::os::unix::fs::PermissionsExt;

        let base = scratch("symlink");
        let target = base.join("target");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = base.join("store");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let err = create_private_dir(&link, my_uid()).expect_err("a symlink");
        assert!(err.to_string().contains("not a directory"), "{err}");
        assert_eq!(0o755, mode(&target), "the target keeps its mode");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn a_store_dir_owned_by_another_user_is_refused() {
        let dir = scratch("owner");
        std::fs::create_dir_all(&dir).unwrap();
        let other = my_uid().wrapping_add(1);

        let err = create_private_dir(&dir, other).expect_err("owned by someone else");

        let text = err.to_string();
        assert!(text.starts_with(&format!("{}: owned by uid ", dir.display())), "{text}");
        assert!(
            text.ends_with(&format!("not by this user (uid {other}); remove it or set --enats_store_dir")),
            "{text}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn store_dir_errors_name_the_directory() {
        let base = scratch("named");
        std::fs::create_dir_all(&base).unwrap();
        let file = base.join("a-file");
        std::fs::write(&file, "x").unwrap();
        let dir = file.join("store");

        let err = create_private_dir(&dir, my_uid()).expect_err("a file is in the way");

        assert!(err.to_string().starts_with(&format!("{}: ", dir.display())), "{err}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn the_shared_parent_of_the_store_dir_is_checked() {
        use std::os::unix::fs::PermissionsExt;

        let me = my_uid();
        let parent = scratch("parent");
        std::fs::create_dir_all(&parent).unwrap();
        let set_mode = |mode: u32| std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(mode)).unwrap();

        set_mode(0o700);
        check_shared_parent(&parent, me).expect("private and ours");
        set_mode(0o755);
        check_shared_parent(&parent, me).expect("ours, writable only by us");
        set_mode(0o1777);
        check_shared_parent(&parent, me).expect("sticky, like /tmp");

        set_mode(0o775);
        let err = check_shared_parent(&parent, me).expect_err("group-writable");
        assert_eq!(
            format!(
                "{}: writable by other users and not sticky (mode 775); remove it or set --enats_store_dir",
                parent.display()
            ),
            err.to_string()
        );
        set_mode(0o777);
        assert!(check_shared_parent(&parent, me).is_err(), "world-writable");

        set_mode(0o700);
        let other = me.wrapping_add(1);
        let err = check_shared_parent(&parent, other).expect_err("owned by someone else");
        assert!(err.to_string().starts_with(&format!("{}: owned by uid {me}, ", parent.display())), "{err}");

        let link = scratch("parent-link");
        std::os::unix::fs::symlink(&parent, &link).unwrap();
        let err = check_shared_parent(&link, me).expect_err("a symlink");
        assert!(err.to_string().contains("not a directory"), "{err}");
        let _ = std::fs::remove_file(&link);
        let _ = std::fs::remove_dir_all(&parent);
    }
    /// The default store dir's parent is checked before anything is made in
    /// it: a symlinked `nats-data` is refused, and nothing is created where
    /// it points.
    #[cfg(unix)]
    #[test]
    fn a_symlinked_shared_parent_is_refused_before_the_store_dir_is_made() {
        let base = scratch("parent-first");
        let target = base.join("elsewhere");
        std::fs::create_dir_all(&target).unwrap();
        let parent = base.join("nats-data");
        std::os::unix::fs::symlink(&target, &parent).unwrap();

        let err = create_default_store(&parent, "server", my_uid()).expect_err("a symlinked parent");

        assert!(err.to_string().contains("not a directory"), "{err}");
        assert!(!target.join("server").exists(), "nothing is made through the symlink");
        let _ = std::fs::remove_dir_all(&base);
    }

    /// The default store dir is made in its parent, which is made when
    /// missing; a server name that is not a plain directory name is refused
    /// and nothing is made, so the store dir never leaves `nats-data`.
    #[cfg(unix)]
    #[test]
    fn the_default_store_dir_stays_in_its_parent() {
        let base = scratch("store-name");
        std::fs::create_dir_all(&base).unwrap();
        let parent = base.join("nats-data");
        let me = my_uid();

        for name in ["../escaped", "a/b", "/abs", ".", "..", "", "name/"] {
            let err = create_default_store(&parent, name, me).expect_err(name);
            assert!(err.to_string().contains("set --enats_store_dir"), "{name}: {err}");
        }
        assert!(std::fs::read_dir(&base).unwrap().next().is_none(), "nothing is made");

        let store = create_default_store(&parent, "nats-1", me).expect("a plain name");
        assert_eq!(parent.join("nats-1"), store);
        assert_eq!((0o700, 0o700), (mode(&parent), mode(&store)));
        let _ = std::fs::remove_dir_all(&base);
    }
    /// A server that does not start leaves nothing behind: the service is
    /// not running and its config file is gone. Before, both stayed until
    /// the service was dropped.
    #[cfg(unix)]
    #[test]
    fn a_server_that_does_not_start_leaves_nothing_behind() {
        let port = free_port();
        let config = Config { service_addr: format!("nats://127.0.0.1:{port}"), ..Config::new() };
        let service = Service::new(&config);
        let prefix = format!("cabby-enats-{}-{port}-", std::process::id());
        let ours = |p: &PathBuf| p.file_name().is_some_and(|n| n.to_string_lossy().starts_with(&prefix));
        let configs = || {
            std::fs::read_dir(std::env::temp_dir())
                .unwrap()
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(ours)
                .count()
        };

        // `sh -c <config file>` exits at once: the file is not executable.
        let err = service.start_with(Path::new("/bin/sh")).expect_err("not a NATS server");

        assert!(err.0.starts_with("failed to start NATS server: exited with "), "{err}");
        assert!(lock(&service.running).is_none(), "nothing runs");
        assert_eq!(0, configs(), "the config file is removed");
    }

    /// The line of a [`fake_server`] that writes its ports file next to its
    /// configuration (`-c <file>`), as nats-server does once it listens.
    #[cfg(unix)]
    const WRITES_PORTS_FILE: &str = ": > \"$(dirname \"$2\")/nats-server_$$.ports\"\n";

    /// A stand-in for `nats-server`: a shell script running `body`, in a new
    /// scratch directory; returns the directory and the script.
    #[cfg(unix)]
    fn fake_server(tag: &str, body: &str) -> (PathBuf, PathBuf) {
        use std::os::unix::fs::PermissionsExt;

        let dir = scratch(tag);
        std::fs::create_dir_all(&dir).unwrap();
        let bin = dir.join("nats-server");
        std::fs::write(&bin, format!("#!/bin/sh\n{body}")).unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        (dir, bin)
    }

    /// Whether a process with ID `pid` is left, within `within`.
    #[cfg(unix)]
    fn process_left(pid: u32, within: Duration) -> bool {
        let alive = || {
            i32::try_from(pid)
                .ok()
                .and_then(rustix::process::Pid::from_raw)
                .is_some_and(|p| rustix::process::test_kill_process(p).is_ok())
        };
        let deadline = Instant::now() + within;
        while alive() {
            if Instant::now() >= deadline {
                return true;
            }
            std::thread::sleep(PROBE_INTERVAL);
        }
        false
    }

    /// A ports file is not enough: a server whose address answers with
    /// another name is not ready, and the start fails once the time is up,
    /// saying the address is in use.
    #[cfg(unix)]
    #[test]
    fn a_ports_file_without_the_servers_answer_is_not_ready() {
        let port = answering("INFO {\"server_name\":\"someone-else\"}\r\n".into());
        let (dir, bin) = fake_server("ports-only", &format!("{WRITES_PORTS_FILE}exec sleep 30\n"));
        let service = Service::new(&Config {
            name: "enats-ports-only".into(),
            service_addr: format!("nats://127.0.0.1:{port}"),
            ..Config::new()
        });
        let err = service.start_with(&bin).expect_err("not ready").to_string();
        assert!(err.contains("within 5 seconds"), "{err}");
        assert!(err.contains(&format!("127.0.0.1:{port} is in use by another process")), "{err}");
        assert!(!err.contains("no ports file"), "{err}");
        assert_eq!(0, run_files_left(port), "no run directory is left");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A start that times out because no server started with the
    /// configuration says so, and stops what it started: a wrapper that runs
    /// its program without `exec` and that program, in its process group.
    #[cfg(unix)]
    #[test]
    fn a_start_that_times_out_stops_what_it_started() {
        let pid_file = scratch("timeout-pid");
        let (dir, bin) =
            fake_server("timeout", &format!("/bin/sh -c 'echo $$ > {}; exec sleep 30'\n", pid_file.display()));
        let port = free_port();
        let service = Service::new(&Config { service_addr: format!("nats://127.0.0.1:{port}"), ..Config::new() });
        let err = service.start_with(&bin).expect_err("no server starts").to_string();
        assert!(err.contains("within 5 seconds: it wrote no ports file"), "{err}");
        let program: u32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
        assert!(!process_left(program, Duration::from_secs(2)), "the wrapper's program is stopped");
        assert_eq!(0, run_files_left(port), "no run directory is left");
        let _ = std::fs::remove_file(&pid_file);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A wrapper that runs nats-server as its child, without `exec`: the
    /// server's ports file in the run directory makes it ready, and a
    /// shutdown stops the server with the wrapper.
    #[cfg(unix)]
    #[test]
    fn a_wrapper_that_runs_the_server_as_its_child() {
        let Some((real, _turn)) = real_server() else { return };
        let (dir, bin) = fake_server("wrapper", &format!("'{}' \"$@\"\n", real.display()));
        let port = free_port();
        let service = Service::new(&Config { service_addr: format!("nats://127.0.0.1:{port}"), ..Config::new() });
        start_or_retry(&service, &bin).expect("the server behind the wrapper starts");
        let wrapper = lock(&service.running).as_ref().map(|r| r.child.id()).expect("running");
        assert!(TcpStream::connect(("127.0.0.1", port)).is_ok(), "the server listens");

        service.shutdown().expect("shutdown");
        assert!(!signals::exists(wrapper), "nothing is left of the wrapper's process group");
        assert!(TcpStream::connect(("127.0.0.1", port)).is_err(), "the port is free");
        assert_eq!(0, run_files_left(port), "no run directory is left");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Two starts of one service at once run one server: the other start is
    /// told that it runs already. Before, both could start a server, and the
    /// service kept only one of them.
    #[cfg(unix)]
    #[test]
    fn concurrent_starts_run_one_server() {
        // The fake server is ready at once: the test answers for it.
        let port = answering("INFO {\"server_name\":\"enats-concurrent\"}\r\n".into());
        let (dir, bin) = fake_server("concurrent-starts", &format!("{WRITES_PORTS_FILE}exec sleep 10\n"));
        let service = Service::new(&Config {
            name: "enats-concurrent".into(),
            service_addr: format!("nats://127.0.0.1:{port}"),
            ..Config::new()
        });

        for _ in 0..10 {
            let both = std::sync::Barrier::new(2);
            let results: Vec<Result<(), EnatsError>> = std::thread::scope(|s| {
                let starts: Vec<_> = (0..2)
                    .map(|_| {
                        s.spawn(|| {
                            both.wait();
                            service.start_with(&bin)
                        })
                    })
                    .collect();
                starts.into_iter().map(|start| start.join().expect("no panic")).collect()
            });
            service.shutdown().expect("shutdown");
            let refused: Vec<_> = results.into_iter().filter_map(Result::err).collect();
            assert_eq!(vec![EnatsError("failed to start NATS server, cause: it is running already".into())], refused);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
