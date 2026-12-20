//! The built-in live debug console (D-248), off by default: a page with the
//! node's counters, its active streams and their presence, the events passing
//! through it, and a form that sends test events.
//!
//! With `--debug_console` off nothing here exists at runtime: no route or
//! listener, and no [`DebugTape`] for the node to record into.

mod auth;
mod http;
mod tape;
#[cfg(test)]
mod tests;

pub(crate) use http::{Console, Facts};
pub(crate) use tape::{Cursor, Followed, NewEvent, session_protocol};
pub use tape::{DebugEvent, DebugTape, Kind, PAYLOAD_PREVIEW_BYTES, Protocol};

use cabby_core::toml_config::toml_quote;

/// The most events the tape may hold (`--debug_console_max_events`).
pub const MAX_EVENTS_LIMIT: usize = 10_000;

/// Settings in `[debug_console]`, checked at startup when enabled.
#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    pub enabled: bool,
    /// The host of the console's own listener (with port 0: not used).
    pub host: String,
    /// The port of the console's own listener; 0 mounts it on the main server.
    pub port: u16,
    pub path: String,
    /// The sign-in secret. It has no fallback.
    pub secret: String,
    /// How many recent events are kept.
    pub max_events: usize,
    /// Comma-separated `Host` values to accept, each a host or `host:port`.
    pub allowed_hosts: String,
}

cabby_core::redacted_debug!(Config,
    show [enabled, host, port, path, max_events, allowed_hosts],
    hide [secret]
);

impl Default for Config {
    fn default() -> Self {
        Self {
            enabled: false,
            host: "127.0.0.1".into(),
            port: 8091,
            path: "/_debug".into(),
            secret: String::new(),
            max_events: 500,
            allowed_hosts: String::new(),
        }
    }
}

cabby_core::toml_section!(Config, "debug_console.Config" {
    "enabled" => enabled,
    "host" => host,
    "port" => port,
    "path" => path,
    "secret" => secret,
    "max_events" => max_events,
    "allowed_hosts" => allowed_hosts,
});

impl Config {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        // `none` turns other secrets off; the console always has one.
        if self.secret.trim().is_empty() || self.secret == cabby_core::streams::KEY_OFF {
            return Err("--debug_console requires --debug_console_secret: the console has no mode without sign-in, \
                        and does not use --secret"
                .into());
        }
        if self.port != 0 && self.host.is_empty() {
            return Err("--debug_console_host must not be empty (0.0.0.0 listens on every interface)".into());
        }
        let segment = |s: &str| {
            !matches!(s, "" | "." | "..")
                && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
        };
        if !self.path.strip_prefix('/').is_some_and(|rest| rest.split('/').all(segment)) {
            return Err("--debug_console_path must start with / and name a path such as /_debug: letters, digits, \
                        -, ., _ and ~ between slashes, without a trailing slash"
                .into());
        }
        if !(1..=MAX_EVENTS_LIMIT).contains(&self.max_events) {
            return Err(format!("--debug_console_max_events must be between 1 and {MAX_EVENTS_LIMIT}"));
        }
        auth::parse_hosts(&self.allowed_hosts).map(drop)
    }

    /// The host the console is reached on: its own, or the main server's.
    pub(crate) fn listen_host<'a>(&'a self, server_host: &'a str) -> &'a str {
        if self.port == 0 { server_host } else { &self.host }
    }

    /// The startup warning for a console that other machines can reach
    /// without TLS.
    pub(crate) fn exposure_warning(&self, server_host: &str, tls: bool) -> Option<String> {
        let host = self.listen_host(server_host);
        if !self.enabled || tls || auth::is_loopback(host) {
            return None;
        }
        let host = if host.is_empty() { "all interfaces" } else { host };
        Some(format!(
            "The debug console listens on {host} without TLS: its secret and the events it shows cross the network \
             unencrypted. Set --debug_console_host=127.0.0.1 with a --debug_console_port of its own, or configure TLS \
             (--ssl_cert and --ssl_key)"
        ))
    }

    pub(crate) fn to_toml(&self) -> String {
        let secret = if self.secret.is_empty() {
            "# secret = \"\"\n".to_owned()
        } else {
            format!("secret = {}\n", toml_quote(&self.secret))
        };
        format!(
            "# Built-in debug console (off by default)\nenabled = {}\n# Console listener host\nhost = {}\n\
             # Console listener port (0 = use main server port)\nport = {}\n# Console base path\npath = {}\n\
             # Sign-in secret (required when enabled)\n{secret}\
             # Number of recent events kept in memory (1 to {MAX_EVENTS_LIMIT})\nmax_events = {}\n\
             # Accepted Host header values, comma-separated (for a reverse proxy)\nallowed_hosts = {}\n\n",
            self.enabled,
            toml_quote(&self.host),
            self.port,
            toml_quote(&self.path),
            self.max_events,
            toml_quote(&self.allowed_hosts),
        )
    }
}
