//! Redis connection configuration and the Redis Streams consumer (upstream
//! package `redis`).
//!
//! Connections use the `redis` crate (see [`connect`]); the pub/sub
//! subscription engine with liveness checks (deviation D-003) is in
//! [`subscription`].

use std::sync::Arc;
use std::time::Duration;

use cabby_core::toml_config::toml_quote;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

pub(crate) mod connect;
pub(crate) mod publisher;
#[cfg(test)]
pub(crate) mod sentinel_tests;
mod streamer;
pub(crate) mod subscription;
pub(crate) mod url;

pub use streamer::{StreamHandler, Streamer, StreamerOptions};

/// `redis_dropped_total`: messages from Redis pub/sub dropped because the
/// node was not keeping up (D-229).
pub const METRIC_DROPPED: &str = "redis_dropped_total";

/// Counts in [`METRIC_DROPPED`] the messages a Redis pub/sub connection (the
/// subscriber's or the `redis` broadcast adapter's) dropped; counts nothing
/// without metrics.
#[derive(Clone, Default)]
pub(crate) struct DroppedMessages(Option<Arc<crate::metrics::Counter>>);

impl DroppedMessages {
    /// Registers [`METRIC_DROPPED`] on `metrics`, unless it is there already.
    pub(crate) fn register(metrics: Arc<dyn crate::metrics::Instrumenter>) -> Self {
        if metrics.counter_handle(METRIC_DROPPED).is_none() {
            metrics.register_counter(
                METRIC_DROPPED,
                "The total number of messages received from Redis pub/sub dropped because the node was not keeping up",
            );
        }
        Self(metrics.counter_handle(METRIC_DROPPED))
    }

    pub(crate) fn count(&self) {
        if let Some(c) = &self.0 {
            c.inc();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisError(pub String);

impl std::fmt::Display for RedisError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RedisError {}

/// rueidis `DefaultTCPKeepAlive`.
const DEFAULT_TCP_KEEPALIVE: Duration = Duration::from_secs(1);

/// Redis adapter configuration (upstream `redis.RedisConfig`).
///
/// `Default` is Go's zero value (`RedisConfig{}`) except for `tls_verify`,
/// which is on (D-138): an adapter's own Redis section in a configuration file
/// is decoded over it. Upstream defaults come from [`RedisConfig::new`]. The
/// resolved host list is derived state, filled in by
/// [`RedisConfig::to_client_options`] as upstream does.
#[derive(Clone, PartialEq, Eq)]
pub struct RedisConfig {
    /// Instance URL, sentinel master name, or comma-separated cluster URLs.
    pub url: String,
    /// Comma-separated sentinel addresses.
    pub sentinels: String,
    /// Seconds.
    pub sentinel_discovery_interval: i64,
    /// Seconds.
    pub keepalive_ping_interval: i64,
    /// Verify the server's certificate on TLS connections. On by default in
    /// Cabby (D-138), off in AnyCable.
    pub tls_verify: bool,
    pub tls_ca_cert_path: String,
    pub tls_client_cert_path: String,
    pub tls_client_key_path: String,
    /// Use TLS for the connections to the Sentinel nodes too, with the
    /// `tls_*` settings (Cabby only, D-115). A TLS scheme on the master or first
    /// Sentinel URL enables TLS for data nodes only.
    pub sentinel_tls: bool,
    pub max_reconnect_attempts: i64,
    pub disable_cache: bool,
    hosts: Vec<String>,
    /// For each of `hosts`: whether it comes from a URL that may hold part of a
    /// password (D-093).
    hidden_hosts: Vec<bool>,
    sentinel_master: String,
}

cabby_core::redacted_debug!(
    RedisConfig,
    show [
        sentinel_discovery_interval, keepalive_ping_interval, tls_verify, tls_ca_cert_path,
        tls_client_cert_path, tls_client_key_path, sentinel_tls, max_reconnect_attempts, disable_cache,
        hidden_hosts
    ],
    hide [url, sentinels, hosts, sentinel_master]
);

/// Client options derived from a [`RedisConfig`] (the fields upstream tests read
/// from `rueidis.ClientOption`).
#[derive(Clone, PartialEq, Eq, Default)]
pub struct ClientOptions {
    pub init_address: Vec<String>,
    pub select_db: i64,
    pub username: String,
    pub password: String,
    pub keep_alive: Duration,
    pub dial_timeout: Duration,
    pub shuffle_init: bool,
    /// `None`: plain TCP (upstream `TLSConfig == nil`).
    pub tls: Option<TlsOptions>,
    pub sentinel: SentinelOptions,
}

cabby_core::redacted_debug!(ClientOptions,
    show [select_db, keep_alive, dial_timeout, shuffle_init, tls, sentinel],
    hide [password, username, init_address]
);

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TlsOptions {
    pub insecure_skip_verify: bool,
    /// Number of loaded client certificates (mutual TLS).
    pub certificates: usize,
    /// Whether a custom root CA pool is configured.
    pub root_cas: bool,
}

#[derive(Clone, PartialEq, Eq, Default)]
pub struct SentinelOptions {
    pub master_set: String,
    pub username: String,
    pub password: String,
}

cabby_core::redacted_debug!(SentinelOptions, show [], hide [password, username, master_set]);

cabby_core::toml_section!(RedisConfig, "redis.RedisConfig" {
    "url" => url,
    "sentinels" => sentinels,
    "sentinel_discovery_interval" => sentinel_discovery_interval,
    "keepalive_ping_interval" => keepalive_ping_interval,
    "tls_verify" => tls_verify,
    "tls_ca_cert_path" => tls_ca_cert_path,
    "tls_client_cert_path" => tls_client_cert_path,
    "tls_client_key_path" => tls_client_key_path,
    "sentinel_tls" => sentinel_tls,
    "max_reconnect_attempts" => max_reconnect_attempts,
    "disable_cache" => disable_cache,
});

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            sentinels: String::new(),
            sentinel_discovery_interval: 0,
            keepalive_ping_interval: 0,
            // Cabby verifies certificates unless told not to (D-138).
            tls_verify: true,
            tls_ca_cert_path: String::new(),
            tls_client_cert_path: String::new(),
            tls_client_key_path: String::new(),
            sentinel_tls: false,
            max_reconnect_attempts: 0,
            disable_cache: false,
            hosts: Vec::new(),
            hidden_hosts: Vec::new(),
            sentinel_master: String::new(),
        }
    }
}

impl RedisConfig {
    /// Upstream `redis.NewRedisConfig()` (defaults), with certificate
    /// verification on (D-138; off in AnyCable).
    pub fn new() -> Self {
        Self {
            url: "redis://localhost:6379".to_owned(),
            keepalive_ping_interval: 30,
            sentinel_discovery_interval: 30,
            tls_verify: true,
            max_reconnect_attempts: 5,
            disable_cache: false,
            ..Default::default()
        }
    }

    pub fn is_cluster(&self) -> bool {
        self.hosts.len() > 1 && !self.is_sentinel()
    }

    pub fn is_sentinel(&self) -> bool {
        !self.sentinels.is_empty() || !self.sentinel_master.is_empty()
    }

    /// Whether connections (to Redis, or to the Sentinel nodes with
    /// [`Self::sentinel_tls`]) use TLS without verifying the server's certificate.
    /// With URLs that cannot be used: when `tls_verify` is off and some URL
    /// asks for TLS.
    pub fn tls_verification_skipped(&self) -> bool {
        let insecure = |tls: &Option<connect::TlsSpec>| tls.as_ref().is_some_and(|t| t.insecure);
        match self.tls_settings() {
            Ok(spec) => {
                insecure(&spec.tls)
                    || matches!(&spec.topology, connect::Topology::Sentinel { tls, .. } if insecure(tls))
            }
            Err(_) => !self.tls_verify && self.tls_requested(),
        }
    }

    /// Which URL supplies TLS settings for the data nodes (D-115, D-223).
    pub(crate) fn tls_from_redis_url(&self) -> bool {
        self.sentinels.is_empty()
            || url::parse(&self.url).is_ok_and(|u| matches!(u.scheme.as_str(), "rediss" | "valkeys"))
    }

    /// Whether some URL asks for TLS but connections to Redis do not use it.
    pub fn tls_request_unused(&self) -> bool {
        self.tls_requested() && self.tls_used() == Some(false)
    }

    /// Whether connections to Redis (the master, with sentinels) use TLS while
    /// the connections to the Sentinel nodes do not, because
    /// [`Self::sentinel_tls`] is off (D-115). False when the URLs cannot be used.
    pub fn sentinel_tls_off_for_tls_master(&self) -> bool {
        self.tls_settings().is_ok_and(|spec| {
            spec.tls.is_some() && matches!(spec.topology, connect::Topology::Sentinel { tls: None, .. })
        })
    }

    /// Whether connections to Redis (the master, with sentinels) use TLS;
    /// `None` when the URLs cannot be used.
    fn tls_used(&self) -> Option<bool> {
        self.tls_settings().ok().map(|spec| spec.tls.is_some())
    }

    /// [`Self::connect_spec`] without the CA and client certificate files:
    /// they decide neither whether connections use TLS nor whether they
    /// verify the server, so the TLS warnings follow the URLs and
    /// `tls_verify` also when a file cannot be read (the start then fails).
    fn tls_settings(&self) -> Result<connect::ConnectSpec, RedisError> {
        let (tls_ca_cert_path, tls_client_cert_path, tls_client_key_path) = Default::default();
        let mut without_files =
            RedisConfig { tls_ca_cert_path, tls_client_cert_path, tls_client_key_path, ..self.clone() };
        without_files.resolve().map(|(_, spec)| spec)
    }

    /// Whether the scheme of some URL (of Redis or a sentinel) asks for TLS.
    fn tls_requested(&self) -> bool {
        [&self.url, &self.sentinels].iter().flat_map(|urls| urls.split(',')).any(|raw| {
            url::parse(&ensure_redis_scheme(raw)).is_ok_and(|u| matches!(u.scheme.as_str(), "rediss" | "valkeys"))
        })
    }

    pub fn hostnames(&self) -> Vec<String> {
        self.hosts.clone()
    }

    /// Whether the `i`-th host comes from a URL that may hold part of a password (D-093).
    fn host_hidden(&self, i: usize) -> bool {
        self.hidden_hosts.get(i).copied().unwrap_or(false)
    }

    /// [`Self::hostnames`] for logs: a host from a URL that may hold part of a
    /// password is shown as `***` (D-093).
    pub(crate) fn logged_hostnames(&self) -> Vec<String> {
        let hide = |(i, h): (usize, &String)| if self.host_hidden(i) { "***".to_owned() } else { h.clone() };
        self.hosts.iter().enumerate().map(hide).collect()
    }

    /// [`Self::hostname`] for logs, as [`Self::logged_hostnames`] (D-093).
    pub(crate) fn logged_hostname(&self) -> String {
        if self.is_sentinel() || !self.host_hidden(0) { self.hostname() } else { "***".to_owned() }
    }

    /// The sentinel master, or the first host (upstream panics without hosts;
    /// this returns `""`).
    pub fn hostname(&self) -> String {
        if self.is_sentinel() { self.sentinel_master.clone() } else { self.hosts.first().cloned().unwrap_or_default() }
    }

    pub fn tls_client_cert_available(&self) -> bool {
        !self.tls_client_cert_path.is_empty() && !self.tls_client_key_path.is_empty()
    }

    /// Upstream `ToRueidisOptions`; also records the resolved hosts.
    pub fn to_client_options(&mut self) -> Result<ClientOptions, RedisError> {
        self.resolve().map(|(options, _)| options)
    }

    /// What connections for this configuration are opened with (resolves a
    /// copy, so the configuration itself is not changed).
    pub(crate) fn connect_spec(&self) -> Result<connect::ConnectSpec, RedisError> {
        self.clone().resolve().map(|(_, spec)| spec)
    }

    fn resolve(&mut self) -> Result<(ClientOptions, connect::ConnectSpec), RedisError> {
        // Not `is_sentinel()`: an implicit sentinel URL (`?master_set=`) sets
        // `sentinel_master`, and must parse the same way every time (D-082).
        let (mut options, parsed) =
            if self.sentinels.is_empty() { parse_redis_url(&self.url)? } else { self.parse_sentinels()? };

        self.hosts = options.init_address.clone();
        self.hidden_hosts = parsed.hidden.clone();
        self.sentinel_master = options.sentinel.master_set.clone();

        options.keep_alive = Duration::from_secs(self.keepalive_ping_interval.max(0) as u64);
        options.shuffle_init = self.is_cluster();

        // Only sentinel_tls enables TLS to Sentinel nodes (D-115).
        let sentinel = self.is_sentinel();
        let sentinel_tls = sentinel && self.sentinel_tls;
        let tls_spec =
            if options.tls.is_some() || sentinel_tls { Some(self.tls_spec(parsed.skip_verify)?) } else { None };
        if let (Some(tls), Some(spec)) = (options.tls.as_mut(), tls_spec.as_ref()) {
            tls.insecure_skip_verify = spec.insecure;
            tls.root_cas = spec.root_pem.is_some();
            tls.certificates = usize::from(spec.client.is_some());
        }
        let master_tls = if options.tls.is_some() { tls_spec.clone() } else { None };
        let sentinel_tls = if sentinel_tls { tls_spec } else { None };

        let addrs = options
            .init_address
            .iter()
            .enumerate()
            .map(|(i, a)| connect::Addr::parse_shown(a, parsed.unix, !self.host_hidden(i)))
            .collect::<Result<Vec<_>, _>>()
            .map_err(RedisError)?;
        let topology = if sentinel {
            connect::Topology::Sentinel {
                sentinels: addrs,
                master: options.sentinel.master_set.clone(),
                username: options.sentinel.username.clone(),
                password: options.sentinel.password.clone(),
                tls: sentinel_tls,
            }
        } else if addrs.len() > 1 {
            connect::Topology::Cluster(addrs)
        } else {
            let addr = addrs.into_iter().next().ok_or_else(|| RedisError("no Redis address".to_owned()))?;
            connect::Topology::Single(addr)
        };
        // rueidis: `Dialer.KeepAlive` (1 s when unset) paces the PINGs on idle
        // connections, and `ConnWriteTimeout` (the URL's `write_timeout`, by
        // default ten keep-alive periods) bounds how long replies may take.
        let keepalive = match self.keepalive_ping_interval {
            0 => Some(DEFAULT_TCP_KEEPALIVE),
            n if n < 0 => None,
            n => Some(Duration::from_secs(n as u64)),
        };
        let write_timeout = if parsed.write_timeout.is_zero() {
            keepalive.unwrap_or(DEFAULT_TCP_KEEPALIVE).max(DEFAULT_TCP_KEEPALIVE).saturating_mul(10)
        } else {
            parsed.write_timeout
        };
        let spec = connect::ConnectSpec {
            topology,
            keepalive,
            write_timeout,
            username: options.username.clone(),
            password: options.password.clone(),
            db: options.select_db,
            tls: master_tls,
            dial_timeout: (!options.dial_timeout.is_zero()).then_some(options.dial_timeout),
            client_name: parsed.client_name,
            reports: connect::NodeReports::default(),
        };
        Ok((options, spec))
    }

    /// The TLS settings of connections that use TLS: verification (off with
    /// `tls_verify = false` or the deciding URL's `skip_verify`, D-223), the
    /// CA and the client certificate (upstream fills `TLSConfig` with them).
    fn tls_spec(&self, skip_verify: bool) -> Result<connect::TlsSpec, RedisError> {
        let mut spec = connect::TlsSpec { insecure: !self.tls_verify || skip_verify, ..Default::default() };

        // Load CA certificate for server verification if configured
        if !self.tls_ca_cert_path.is_empty() {
            let pem = std::fs::read(&self.tls_ca_cert_path).map_err(|e| {
                RedisError(format!(
                    "failed to read Redis CA certificate: {}",
                    go_path_error("open", &self.tls_ca_cert_path, &e)
                ))
            })?;
            if !CertificateDer::pem_slice_iter(&pem).any(|c| c.is_ok()) {
                return Err(RedisError("failed to parse Redis CA certificate".to_owned()));
            }
            spec.root_pem = Some(pem);
        }

        // Load client certificate for mutual TLS if configured
        if self.tls_client_cert_available() {
            let pair = load_key_pair(&self.tls_client_cert_path, &self.tls_client_key_path)
                .map_err(|e| RedisError(format!("failed to load Redis client certificate: {e}")))?;
            spec.client = Some(pair);
        }
        Ok(spec)
    }

    /// Upstream `parseSentinels`.
    fn parse_sentinels(&self) -> Result<(ClientOptions, url::ParsedRedisUrl), RedisError> {
        let sentinel_master = url::parse(&self.url).map_err(RedisError)?;

        let (mut options, mut parsed) = parse_redis_url(&self.sentinels)?;

        options.sentinel.master_set = sentinel_master.host;
        // A master name without a scheme (`mymaster`, `mymaster:6380`) has no
        // host for Go's URL parser, and upstream then does not use Sentinel;
        // Cabby reads the host with `redis://` added, as for the master's
        // credentials and database below (D-116).
        if options.sentinel.master_set.is_empty()
            && !self.url.contains("://")
            && let Ok(u) = url::parse(&ensure_redis_scheme(&self.url))
        {
            options.sentinel.master_set = u.host;
        }
        if options.sentinel.master_set.is_empty() {
            return Err(RedisError(
                "no Redis Sentinel master name: give it as the host of --redis_url (redis://<name>)".to_owned(),
            ));
        }

        // Move sentinel creds to sentinel-specific fields
        options.sentinel.username = std::mem::take(&mut options.username);
        options.sentinel.password = std::mem::take(&mut options.password);

        // An explicit TLS master URL takes precedence. Keep the first
        // Sentinel URL's TLS settings for deployments using that form.
        let (master, master_url) = match parse_redis_url(&self.url) {
            Ok(master) => master,
            Err(e) if self.tls_from_redis_url() => return Err(e),
            // Keep accepting names that are not data-node URLs (D-116).
            Err(_) => return Ok((options, parsed)),
        };
        if master.tls.is_some() {
            options.tls = master.tls;
            parsed.skip_verify = master_url.skip_verify;
        }
        options.username = master.username;
        options.password = master.password;
        if redis_url_has_db(&self.url) {
            options.select_db = master.select_db;
        }

        Ok((options, parsed))
    }

    pub fn to_toml(&self) -> String {
        fn optional(out: &mut String, key: &str, value: &str, placeholder: &str) {
            if value.is_empty() {
                out.push_str(&format!("# {key} = \"{placeholder}\"\n"));
            } else {
                out.push_str(&format!("{key} = {}\n", toml_quote(value)));
            }
        }

        let mut out = String::new();
        out.push_str("# Redis instance URL or master name in case of sentinels usage\n");
        out.push_str("# or list of URLs if cluster usage\n");
        out.push_str(&format!("url = {}\n", toml_quote(&self.url)));
        out.push_str("# Sentinel addresses (comma-separated list)\n");
        out.push_str(&format!("sentinels = {}\n", toml_quote(&self.sentinels)));
        out.push_str("# Sentinel discovery interval (seconds)\n");
        out.push_str(&format!("sentinel_discovery_interval = {}\n", self.sentinel_discovery_interval));
        out.push_str("# Keepalive ping interval (seconds)\n");
        out.push_str(&format!("keepalive_ping_interval = {}\n", self.keepalive_ping_interval));
        out.push_str("# Enable TLS Verify\n");
        // On by default (D-138): `false` is written as such, so that it loads back.
        out.push_str(if self.tls_verify { "tls_verify = true\n" } else { "tls_verify = false\n" });
        out.push_str("# Path to CA certificate file to verify Redis server\n");
        optional(&mut out, "tls_ca_cert_path", &self.tls_ca_cert_path, "/path/to/ca.pem");
        out.push_str("# Path to client TLS certificate file for mutual TLS\n");
        optional(&mut out, "tls_client_cert_path", &self.tls_client_cert_path, "/path/to/cert.pem");
        out.push_str("# Path to client TLS private key file for mutual TLS\n");
        optional(&mut out, "tls_client_key_path", &self.tls_client_key_path, "/path/to/key.pem");
        out.push_str("# Use TLS for the Sentinel connections too, with the TLS settings above (Cabby only)\n");
        out.push_str(if self.sentinel_tls { "sentinel_tls = true\n" } else { "# sentinel_tls = true\n" });
        out.push_str("# Max number of reconnect attempts\n");
        out.push_str(&format!("max_reconnect_attempts = {}\n", self.max_reconnect_attempts));
        out.push_str("# Disable client-side caching\n");
        out.push_str(if self.disable_cache { "disable_cache = true\n" } else { "# disable_cache = true\n" });
        out.push('\n');
        out
    }

    /// Decodes TOML into `self`, keeping fields the document omits (upstream
    /// `toml.Decode(str, &config)`).
    pub fn decode_toml(&mut self, toml: &str) -> Result<(), RedisError> {
        cabby_core::toml_config::decode(self, toml).map_err(|e| RedisError(e.0))?;
        Ok(())
    }
}

/// Upstream `parseRedisURL`: comma-separated URLs, init addresses merged into
/// the first URL's options.
fn parse_redis_url(raw: &str) -> Result<(ClientOptions, url::ParsedRedisUrl), RedisError> {
    let mut first: Option<url::ParsedRedisUrl> = None;
    for (addr, shown) in cabby_core::utils::url_list(raw, &url::SCHEMES) {
        let current =
            url::parse_rueidis_listed(chomp_trailing_slash_hostname(&ensure_redis_scheme(addr)), shown.as_ref())
                .map_err(RedisError)?;
        match first.as_mut() {
            None => first = Some(current),
            Some(f) => {
                f.init_address.extend(current.init_address);
                f.hidden.extend(current.hidden);
            }
        }
    }
    let parsed = first.unwrap_or_default();
    let options = ClientOptions {
        init_address: parsed.init_address.clone(),
        select_db: parsed.select_db,
        username: parsed.username.clone(),
        password: parsed.password.clone(),
        dial_timeout: parsed.dial_timeout,
        tls: parsed.tls.then(|| TlsOptions { insecure_skip_verify: parsed.skip_verify, ..Default::default() }),
        sentinel: SentinelOptions { master_set: parsed.master_set.clone(), ..Default::default() },
        ..Default::default()
    };
    Ok((options, parsed))
}

/// Upstream `redisURLHasDB`.
fn redis_url_has_db(raw: &str) -> bool {
    let first = raw.split(',').next().unwrap_or("");
    match url::parse(chomp_trailing_slash_hostname(&ensure_redis_scheme(first))) {
        Ok(u) => !u.path.is_empty() && u.path != "/",
        Err(_) => false,
    }
}

/// Upstream `chompTrailingSlashHostname`.
fn chomp_trailing_slash_hostname(url: &str) -> &str {
    url.strip_suffix('/').unwrap_or(url)
}

/// Upstream `ensureRedisScheme`.
fn ensure_redis_scheme(url: &str) -> String {
    if url.contains("://") { url.to_owned() } else { format!("redis://{url}") }
}

/// Go's `*fs.PathError` text for common failures (`open <path>: no such file or directory`).
fn go_path_error(op: &str, path: &str, err: &std::io::Error) -> String {
    let reason = match err.kind() {
        std::io::ErrorKind::NotFound => "no such file or directory".to_owned(),
        std::io::ErrorKind::PermissionDenied => "permission denied".to_owned(),
        std::io::ErrorKind::IsADirectory => "is a directory".to_owned(),
        _ => err.to_string(),
    };
    format!("{op} {path}: {reason}")
}

/// Upstream `tls.LoadX509KeyPair` (file reading and PEM checks); returns the
/// PEM certificate and key.
fn load_key_pair(cert_path: &str, key_path: &str) -> Result<(Vec<u8>, Vec<u8>), String> {
    let cert = std::fs::read(cert_path).map_err(|e| go_path_error("open", cert_path, &e))?;
    let key = std::fs::read(key_path).map_err(|e| go_path_error("open", key_path, &e))?;
    if !CertificateDer::pem_slice_iter(&cert).any(|c| c.is_ok()) {
        return Err("tls: failed to find any PEM data in certificate input".to_owned());
    }
    if PrivateKeyDer::from_pem_slice(&key).is_err() {
        return Err("tls: failed to find any PEM data in key input".to_owned());
    }
    Ok((cert, key))
}

/// Upstream pub/sub start-up log line: `<prefix> (sentinels): [hosts]`,
/// `<prefix> (cluster): [hosts]` or `<prefix>: host`.
/// Hosts from a URL that may hold part of a password are shown as `***` (D-093).
pub(crate) fn pubsub_start_message(prefix: &str, config: &RedisConfig) -> String {
    let hosts = format!("[{}]", config.logged_hostnames().join(" "));
    if config.is_sentinel() {
        format!("{prefix} (sentinels): {hosts}")
    } else if config.is_cluster() {
        format!("{prefix} (cluster): {hosts}")
    } else {
        format!("{prefix}: {}", config.logged_hostname())
    }
}

/// An adapter's Redis settings, or upstream defaults when none are set
/// (upstream dereferences a nil pointer there).
pub(crate) fn or_defaults(config: Option<&RedisConfig>) -> RedisConfig {
    match config {
        Some(c) => c.clone(),
        None => RedisConfig::new(),
    }
}

/// The Redis pub/sub channel of a stream or of the internal channel
/// (`[redis_pubsub] channel_prefix`): `<prefix>:<name>`, or the bare name
/// without a prefix, as upstream names them.
///
/// A prefix has no `{` or `}`, so a stream's own Redis Cluster hash tag
/// still decides its channel's slot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ChannelPrefix(String);

impl ChannelPrefix {
    pub(crate) fn new(prefix: &str) -> Self {
        if prefix.is_empty() { Self::default() } else { Self(format!("{prefix}:")) }
    }

    /// The channel of `name`.
    pub(crate) fn channel<'a>(&self, name: &'a str) -> std::borrow::Cow<'a, str> {
        if self.0.is_empty() { name.into() } else { format!("{}{name}", self.0).into() }
    }

    /// The name whose channel is `channel`, if there is one.
    pub(crate) fn name_of<'a>(&self, channel: &'a str) -> Option<&'a str> {
        channel.strip_prefix(&self.0)
    }

    /// The name whose channel is `channel`.
    pub(crate) fn name<'a>(&self, channel: &'a str) -> &'a str {
        channel.strip_prefix(&self.0).unwrap_or(channel)
    }
}

/// Writes a log record with `context` (and further attributes).
pub(crate) fn log(level: cabby_core::logger::Level, context: &str, msg: &str, attrs: &[(&str, String)]) {
    use cabby_core::logger::{Attr, LogValue};
    let mut all = Vec::with_capacity(attrs.len() + 1);
    all.push(Attr::new("context", LogValue::String(context.to_owned())));
    all.extend(attrs.iter().map(|(k, v)| Attr::new(k, LogValue::String(v.clone()))));
    crate::metrics::log(level, msg, &all);
}

#[cfg(test)]
mod tls_warning_tests {
    use super::RedisConfig;
    use super::connect::{TlsSpec, Topology};

    /// A configuration with verification off, which the D-081 warnings are
    /// about (D-138: it is on by default).
    fn config(url: &str, sentinels: &str) -> RedisConfig {
        RedisConfig { url: url.to_owned(), sentinels: sentinels.to_owned(), tls_verify: false, ..RedisConfig::new() }
    }

    /// Pins D-138: connections to Redis over TLS verify the server's
    /// certificate by default, with the defaults (`RedisConfig::new`) and with
    /// an adapter's own section in a configuration file (decoded over
    /// `RedisConfig::default`): one server, a cluster, a Sentinel master and,
    /// with `sentinel_tls`, the Sentinel nodes. Nothing is reported as
    /// unverified.
    #[test]
    fn deviation_d138_tls_is_verified_by_default() {
        assert!(RedisConfig::new().tls_verify);
        assert!(RedisConfig::default().tls_verify);
        for base in [RedisConfig::new(), RedisConfig::default()] {
            for (url, sentinels) in [
                ("rediss://h:6380", ""),
                ("valkeys://h", ""),
                ("rediss://a:7000,rediss://b:7001", ""),
                ("redis://mymaster", "rediss://s1:26379"),
                ("rediss://mymaster", "redis://s1:26379"),
                ("rediss://s1:26379?master_set=mymaster", ""),
            ] {
                let mut c = RedisConfig { url: url.to_owned(), sentinels: sentinels.to_owned(), ..base.clone() };
                let spec = c.connect_spec().unwrap();
                assert_eq!(Some(false), spec.tls.as_ref().map(|t| t.insecure), "{url} {sentinels}");
                assert!(!c.tls_verification_skipped(), "{url} {sentinels}");
                let options = c.to_client_options().unwrap();
                assert_eq!(Some(false), options.tls.map(|t| t.insecure_skip_verify), "{url} {sentinels}");
            }
        }
        let c = RedisConfig {
            url: "redis://mymaster".to_owned(),
            sentinels: "redis://s1:26379".to_owned(),
            sentinel_tls: true,
            ..RedisConfig::new()
        };
        let spec = c.connect_spec().unwrap();
        assert!(matches!(spec.topology, Topology::Sentinel { tls: Some(TlsSpec { insecure: false, .. }), .. }));
        assert!(!c.tls_verification_skipped());
    }

    /// Pins D-081: the warnings follow the TLS setting connections have.
    #[test]
    fn deviation_d081_tls_warnings_follow_the_parsed_urls() {
        for (url, sentinels, skipped, unused) in [
            ("redis://h", "", false, false),
            ("h:6379", "", false, false),
            ("rediss://h", "", true, false),
            ("valkeys://h", "", true, false),
            ("REDISS://h", "", true, false),
            ("valkey://h", "", false, false),
            ("rediss://h,redis://i", "", true, false),
            ("redis://h,rediss://i", "", false, true),
            ("redis://master", "rediss://s", true, false),
            ("redis://master", "VALKEYS://s", true, false),
            ("rediss://master", "rediss://s", true, false),
            ("rediss://master", "s:26379", true, false),
            ("Valkeys://master", "redis://s", true, false),
            ("redis://master", "s:26379,rediss://t", false, true),
            ("redis://u:p@h/1?x=rediss://", "", false, false),
        ] {
            let mut c = config(url, sentinels);
            assert_eq!(skipped, c.tls_verification_skipped(), "{url} {sentinels}");
            assert_eq!(unused, c.tls_request_unused(), "{url} {sentinels}");
            c.tls_verify = true;
            assert!(!c.tls_verification_skipped(), "{url} {sentinels}");
            assert_eq!(unused, c.tls_request_unused(), "{url} {sentinels}");
        }

        // Settings that cannot be used: the URLs decide.
        let mut c = config("rediss://h", "");
        c.tls_ca_cert_path = "/nonexistent/ca.pem".to_owned();
        assert!(c.tls_verification_skipped() && !c.tls_request_unused());
    }

    /// With certificate files that cannot be read (the start fails), the
    /// TLS warnings and the D-115 note follow the URLs, `sentinel_tls` and
    /// `tls_verify`: `skip_verify` in the deciding URL counts too. Before,
    /// verification followed `tls_verify` only, and TLS was reported neither
    /// unused nor off for the Sentinel nodes.
    #[test]
    fn unreadable_certificate_files_leave_the_tls_warnings_as_the_urls_set_them() {
        // A certificate file that cannot be read, and how a configuration gets it.
        type Unreadable = (&'static str, fn(&mut RedisConfig));
        let unreadable: [Unreadable; 2] = [
            ("CA", |c| c.tls_ca_cert_path = "/nonexistent/ca.pem".to_owned()),
            ("client certificate", |c| {
                c.tls_client_cert_path = "/nonexistent/client.pem".to_owned();
                c.tls_client_key_path = "/nonexistent/client.key".to_owned();
            }),
        ];
        // (url, sentinels, sentinel_tls, tls_verify) → (skipped, unused, D-115 note)
        for (url, sentinels, sentinel_tls, tls_verify, expected) in [
            ("rediss://h:6380?skip_verify=true", "", false, true, (true, false, false)),
            ("redis://mymaster", "rediss://s1:26379?skip_verify=true", false, true, (true, false, true)),
            ("redis://mymaster", "rediss://s1:26379?skip_verify=true", true, true, (true, false, false)),
            // `skip_verify` in a URL whose scheme asks for no TLS is not read (D-223).
            ("redis://mymaster", "redis://s1:26379?skip_verify=true", true, true, (false, false, false)),
            ("redis://mymaster", "redis://s1:26379", true, false, (true, false, false)),
            ("rediss://a:7000,rediss://b:7001?skip_verify=true", "", false, true, (false, false, false)),
            ("rediss://h:6380?skip_verify=false", "", false, true, (false, false, false)),
            ("rediss://h:6380", "", false, false, (true, false, false)),
            ("redis://h:6379?skip_verify=true", "", false, false, (false, false, false)),
            ("redis://h,rediss://i", "", false, true, (false, true, false)),
            ("redis://mymaster", "s1:26379,rediss://s2", true, true, (false, true, false)),
        ] {
            for (file, make_unreadable) in unreadable {
                let what = format!("{url} {sentinels} sentinel_tls={sentinel_tls} tls_verify={tls_verify} {file}");
                let mut c = RedisConfig { sentinel_tls, tls_verify, ..config(url, sentinels) };
                make_unreadable(&mut c);
                let uses_tls = c
                    .tls_settings()
                    .is_ok_and(|s| s.tls.is_some() || matches!(s.topology, Topology::Sentinel { tls: Some(_), .. }));
                assert_eq!(uses_tls, c.connect_spec().is_err(), "{what}: TLS settings that cannot be used");
                let got = (c.tls_verification_skipped(), c.tls_request_unused(), c.sentinel_tls_off_for_tls_master());
                assert_eq!(expected, got, "{what}");
            }
        }
    }

    /// Pins D-223: `skip_verify` in the URL whose scheme turns TLS on (the
    /// first of `--redis_url`, or of `--redis_sentinels`) turns verification
    /// off for the connections that use TLS, whatever `tls_verify` says; it
    /// is reported as unverified TLS. A `skip_verify` that is false, or in a
    /// URL that does not decide, changes nothing.
    #[test]
    fn deviation_d223_skip_verify_in_the_url_turns_verification_off() {
        for (url, sentinels, sentinel_tls, skipped) in [
            ("rediss://h:6380?skip_verify=true", "", false, true),
            ("rediss://h:6380?skip_verify", "", false, true),
            ("rediss://h:6380?skip_verify=false", "", false, false),
            ("rediss://a:7000?skip_verify=true,rediss://b:7001", "", false, true),
            ("rediss://a:7000,rediss://b:7001?skip_verify=true", "", false, false),
            ("redis://mymaster", "rediss://s1:26379?skip_verify=true", false, true),
            ("redis://mymaster", "rediss://s1:26379?skip_verify=true", true, true),
            ("rediss://s1:26379?master_set=mymaster&skip_verify=true", "", false, true),
            ("redis://h:6379?skip_verify=true", "", false, false),
        ] {
            let what = format!("{url} {sentinels} sentinel_tls={sentinel_tls}");
            let mut c = RedisConfig {
                url: url.to_owned(),
                sentinels: sentinels.to_owned(),
                sentinel_tls,
                ..RedisConfig::new()
            };
            assert!(c.tls_verify, "on by default");
            let spec = c.connect_spec().unwrap();
            let sentinel_nodes = match &spec.topology {
                Topology::Sentinel { tls, .. } => tls.as_ref().map(|t| t.insecure),
                _ => None,
            };
            let insecure = Some(skipped);
            if spec.tls.is_some() {
                assert_eq!(insecure, spec.tls.as_ref().map(|t| t.insecure), "{what}");
                let options = c.to_client_options().unwrap();
                assert_eq!(insecure, options.tls.map(|t| t.insecure_skip_verify), "{what}");
            }
            if sentinel_tls {
                assert_eq!(insecure, sentinel_nodes, "{what}");
            }
            assert_eq!(skipped, c.tls_verification_skipped(), "{what}");
        }
    }
}

#[cfg(test)]
mod keepalive_tests {
    use std::time::Duration;

    use super::RedisConfig;

    /// Replies wait ten keep-alive periods by default, and at most as long as
    /// a `Duration` can be: a keep-alive period too long for ten of them
    /// used to stop the server with an overflow.
    #[test]
    fn replies_wait_ten_keepalive_periods_at_most_as_long_as_a_duration_can_be() {
        let spec = |keepalive| {
            let c = RedisConfig { keepalive_ping_interval: keepalive, ..RedisConfig::new() };
            c.connect_spec().expect("a valid configuration").write_timeout
        };
        assert_eq!(Duration::from_secs(300), spec(30));
        assert_eq!(Duration::MAX, spec(i64::MAX));
    }
}

#[cfg(test)]
mod channel_prefix_tests {
    use redis::cluster_routing::Slot;

    use super::ChannelPrefix;

    /// Without a prefix a channel is the name itself, as in 0.5 and upstream,
    /// so servers of either version share pub/sub.
    #[test]
    fn without_a_prefix_the_channel_is_the_name() {
        let none = ChannelPrefix::new("");
        for name in ["chat_42", "__anycable_internal__", "", "a:b", "{tag}x"] {
            assert_eq!(name, none.channel(name));
            assert_eq!(name, none.name(name));
        }
        assert!(matches!(none.channel("chat_42"), std::borrow::Cow::Borrowed(_)), "no copy without a prefix");
    }

    #[test]
    fn a_prefix_and_a_colon_come_before_the_name() {
        let staging = ChannelPrefix::new("staging");
        assert_eq!("staging:chat_42", staging.channel("chat_42"));
        assert_eq!("staging:__anycable_internal__", staging.channel("__anycable_internal__"));
        assert_eq!("chat_42", staging.name("staging:chat_42"));
        assert_eq!("other:chat_42", staging.name("other:chat_42"), "not under the prefix: as it is");
    }

    /// Redis Cluster: a stream name with a hash tag keeps its channel's slot
    /// under a prefix (a prefix has no braces); other channels hash as a whole.
    #[test]
    fn a_streams_hash_tag_keeps_its_channels_slot() {
        let p = ChannelPrefix::new("app:prod");
        let tagged = "room{42}";
        assert_eq!(Slot::for_key(tagged.as_bytes()), Slot::for_key(p.channel(tagged).as_bytes()));
        assert_eq!(Slot::for_key(b"{42}"), Slot::for_key(p.channel(tagged).as_bytes()));
        assert_eq!(Slot::for_key(b"app:prod:chat_42"), Slot::for_key(p.channel("chat_42").as_bytes()));
    }
}
