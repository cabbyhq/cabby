//! NATS client configuration (upstream package `nats`).
//!
//! Lives in `cabby-core` because the NATS broker uses it; `cabby-server`
//! re-exports it as `cabby_server::nats` for the NATS pub/sub, broadcaster and
//! embedded server.

use crate::logger::{LogValue, LogValuer};
use crate::utils::Shown;

pub mod client;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NatsError(pub String);

impl std::fmt::Display for NatsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NatsError {}

/// Upstream `nats.NATSConfig`. `Default` is [`NatsConfig::new`], not Go's
/// zero value: an adapter's own NATS section in a configuration file is
/// decoded over it, so a setting the section leaves out has its default
/// (no limit on reconnect attempts, D-151).
#[derive(Clone, PartialEq, Eq)]
pub struct NatsConfig {
    /// Comma-separated server URLs.
    pub servers: String,
    pub dont_randomize_servers: bool,
    /// Reconnect attempts in a row before a client gives up for good (the
    /// server then exits); negative: no limit (the default).
    pub max_reconnect_attempts: i64,
}

/// A server URL for logs: credentials and query values masked (upstream
/// `FilteredURL`). Callers pass a URL that may hold part of a password as
/// `crate::utils::url_list` shows it (D-093).
pub(crate) fn logged_server_url(server: &str) -> String {
    // A scheme alone (how such a URL is shown) is not a URL the filter keeps as is.
    if server.ends_with("://") {
        return server.to_owned();
    }
    match crate::logger::filtered_url(server).log_value() {
        LogValue::String(s) => s,
        other => other.to_string(),
    }
}

/// The schemes of NATS server URLs (nats.go).
pub const SERVER_SCHEMES: [&str; 4] = ["nats", "tls", "ws", "wss"];

/// The URLs of a comma-separated server list, trimmed, each with how texts
/// show it when it may hold part of a password (D-093): as
/// [`crate::utils::url_list`] shows it, or from its last `@` when it has an
/// `@` and no NATS scheme (the URL filter would read the user name, or part of
/// a password, as one) or an `@` after its authority (nats.go reads nothing
/// there, so it may end a password with a `/`, `?` or `#` in it).
pub(crate) fn listed_servers(servers: &str) -> Vec<(&str, Option<Shown>)> {
    use crate::utils::{at_after_authority, listed_scheme_len, redact_refused_listed_url};
    crate::utils::url_list(servers, &SERVER_SCHEMES)
        .into_iter()
        .map(|(server, shown)| {
            let server = server.trim();
            let at_ends_password = server.contains('@')
                && (listed_scheme_len(server, &SERVER_SCHEMES).is_none() || at_after_authority(server));
            let shown = shown
                .or_else(|| at_ends_password.then(|| Shown::Rest(redact_refused_listed_url(server, &SERVER_SCHEMES))));
            (server, shown)
        })
        .collect()
}

/// A server URL of a list for logs ([`listed_servers`]).
pub(crate) fn logged_server(server: &str, shown: Option<&Shown>) -> String {
    shown_server(server, shown, logged_server_url)
}

/// A server URL of a list ([`listed_servers`]) as `url` shows one that holds
/// no part of a password.
fn shown_server(server: &str, shown: Option<&Shown>, url: impl Fn(&str) -> String) -> String {
    match shown {
        Some(shown @ Shown::Scheme(_)) => shown.text().into_owned(),
        Some(Shown::Rest(rest)) => url(rest),
        None => url(server),
    }
}

/// The comma-separated server list with each URL as `url` shows it
/// ([`shown_server`]), joined with `, `.
fn shown_servers(servers: &str, url: impl Fn(&str) -> String) -> String {
    listed_servers(servers)
        .iter()
        .map(|(s, shown)| shown_server(s, shown.as_ref(), &url))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The comma-separated server list without credentials, whatever the log
/// filter: for `Debug` output (D-217).
pub fn servers_without_credentials(servers: &str) -> String {
    shown_servers(servers, |s| crate::utils::redact_refused_listed_url(s, &SERVER_SCHEMES))
}

/// The host (IPv6 without brackets) and port of each server of the
/// comma-separated list as the client reads it (the default server for an
/// empty list, the loopback address for a server without a host), without
/// scheme or credentials; `None` for one that does not parse.
pub fn server_endpoints(servers: &str) -> Vec<Option<(String, u16)>> {
    client::configured_servers(servers)
        .into_iter()
        .map(|(server, _)| client::server_addr(server).ok().map(|a| (a.host().to_owned(), a.port())))
        .collect()
}

/// The NATS client's default server URL (nats.go `DefaultURL`).
pub const DEFAULT_URL: &str = "nats://127.0.0.1:4222";

/// How the NATS broker names the JetStream stream that holds a stream's
/// history, and that stream's subject: this prefix, then the stream's name.
pub const HISTORY_STREAM_PREFIX: &str = "_ac_";

crate::toml_section!(NatsConfig, "nats.NATSConfig" {
    "servers" => servers,
    "dont_randomize_servers" => dont_randomize_servers,
    "max_reconnect_attempts" => max_reconnect_attempts,
});

impl Default for NatsConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// The servers without credentials (D-217).
impl std::fmt::Debug for NatsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { servers, dont_randomize_servers, max_reconnect_attempts } = self;
        f.debug_struct("NatsConfig")
            .field("servers", &servers_without_credentials(servers))
            .field("dont_randomize_servers", dont_randomize_servers)
            .field("max_reconnect_attempts", max_reconnect_attempts)
            .finish()
    }
}

impl NatsConfig {
    /// Upstream `nats.NewNATSConfig()`.
    pub fn new() -> Self {
        // Upstream's default is 5 (D-151).
        Self { servers: DEFAULT_URL.to_owned(), dont_randomize_servers: false, max_reconnect_attempts: -1 }
    }

    /// Server list with credentials masked, for logs. A URL that may hold part
    /// of a password is shown as in error texts first (D-093).
    pub fn filtered_servers(&self) -> String {
        shown_servers(&self.servers, logged_server_url)
    }

    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# NATS server URLs (comma-separated)\n");
        out.push_str(&format!("servers = {}\n", crate::toml_config::toml_quote(&self.servers)));
        out.push_str("# Don't randomize servers during connection\n");
        out.push_str(if self.dont_randomize_servers {
            "dont_randomize_servers = true\n"
        } else {
            "# dont_randomize_servers = true\n"
        });
        out.push_str("# Max number of reconnect attempts\n");
        out.push_str(&format!("max_reconnect_attempts = {}\n", self.max_reconnect_attempts));
        out.push('\n');
        out
    }

    /// Decodes TOML into `self`, keeping fields the document omits.
    pub fn decode_toml(&mut self, toml: &str) -> Result<(), NatsError> {
        crate::toml_config::decode(self, toml).map_err(|e| NatsError(e.0))?;
        Ok(())
    }
}
