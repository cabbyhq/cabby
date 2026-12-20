//! HTTP server (upstream package `server`): the hyper-based server shared by the
//! WebSocket, health, broadcast, API and metrics endpoints ([`HttpServer`],
//! [`for_port`]), request inspection ([`RequestInfo`], [`fetch_uid`], the headers
//! extractor), origin matching ([`AllowedOrigins`]) and CORS headers.

use cabby_core::toml_config::toml_quote;

mod http_server;
mod mounts;
mod origins;
mod request;
mod response_writer;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) use http_server::{STALL_WRITE_TIMEOUTS, UpgradedSocket, address, check_tls};
#[cfg(test)]
pub(crate) use http_server::{STREAM_SEND_BUFFER, TestConn};
pub use mounts::{api_handler, metrics_handler};
pub(crate) use origins::OriginMatch;
pub use origins::{AllowedOrigins, EntryProblem, InvalidEntry};

pub use cabby_core::logger::TomlError;
pub(crate) use http_server::write_stall;
pub use http_server::{
    AcceptHold, BODY_READ_TIMEOUT, Body, BodyError, BoxError, ConnInfo, Handler, HttpServer, Request, Response,
    ResponseFuture, ServerDefaults, ServerError, client_closed, conn_info, current_defaults, empty, error_response,
    for_host_port, for_port, full, not_found, read_body, read_body_within, runtime_handle, set_defaults,
    status_response,
};
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) use request::without_restore_credential;
pub use request::{
    CORS_ALLOW_HEADERS, CORS_ALLOW_METHODS, Cors, DefaultHeadersExtractor, HEALTH_MESSAGE, HeadersExtractor,
    HttpRequest, HttpResponse, NotUtf8, REMOTE_ADDR_HEADER, RequestError, RequestInfo, SharedHeadersExtractor,
    fetch_request_id, fetch_uid, health_handler, query_param, query_param_utf8, write_cors_headers,
    write_cors_headers_with,
};
pub(crate) use request::{cors_allow_headers, logged_protocols, percent_decode, query_get};
#[cfg(test)]
pub(crate) use response_writer::channel_response_with_limits;
pub use response_writer::{
    ChannelResponseWriter, MAX_BUFFERED, ResponseWriter, SharedResponseWriter, StopWaits, WRITE_TIMEOUT,
    WritableHandler, channel_response, channel_response_for, lock_writer, shared_writer,
};

/// The startup record of an HTTP endpoint that may require authorization:
/// `<announce> (authorization required|no authorization[, CORS enabled])`,
/// as upstream writes it. With authorization it is logged at info level, as
/// upstream logs it; without, at warn level, followed by `open`: what anyone
/// who can reach the endpoint can do, and how to require authorization.
pub(crate) fn endpoint_record(
    announce: &str,
    authorized: bool,
    cors: bool,
    open: &str,
) -> (cabby_core::logger::Level, String) {
    use cabby_core::logger::Level;
    let cors = if cors { ", CORS enabled" } else { "" };
    if authorized {
        (Level::Info, format!("{announce} (authorization required{cors})"))
    } else {
        (Level::Warn, format!("{announce} (no authorization{cors}): {open}"))
    }
}

/// The health endpoint as a server handler (upstream `http.HandlerFunc(HealthHandler)`).
/// The handler sets no content type; Go's server sniffs the body, which gives
/// `text/plain; charset=utf-8`.
pub fn health_endpoint() -> impl Handler {
    health_endpoint_until(tokio_util::sync::CancellationToken::new())
}

/// The body of the health endpoint's `503` once the server is stopping.
pub const STOPPING_MESSAGE: &str = "Shutting down";

/// [`health_endpoint`] until `stopping` is cancelled, then `503 Service
/// Unavailable` with [`STOPPING_MESSAGE`]: the runner cancels it when a
/// shutdown starts, so load balancers stop sending clients while the server
/// still serves the ones it has.
pub fn health_endpoint_until(stopping: tokio_util::sync::CancellationToken) -> impl Handler {
    move |_req: Request| {
        let stopping = stopping.is_cancelled();
        async move {
            if stopping {
                return error_response(503, STOPPING_MESSAGE);
            }
            let mut resp = ::http::Response::new(full(HEALTH_MESSAGE));
            resp.headers_mut().insert(
                ::http::header::CONTENT_TYPE,
                ::http::HeaderValue::from_static(response_writer::sniff_content_type(HEALTH_MESSAGE)),
            );
            resp
        }
    }
}

// --- Configuration ------------------------------------------------------------

/// TLS certificate settings (upstream `server.SSLConfig`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SslConfig {
    pub cert_path: String,
    pub key_path: String,
}

cabby_core::toml_section!(SslConfig, "server.SSLConfig" {
    "cert_path" => cert_path,
    "key_path" => key_path,
});

impl SslConfig {
    /// Upstream `NewSSLConfig`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether both the certificate and the key are configured.
    pub fn available(&self) -> bool {
        !self.cert_path.is_empty() && !self.key_path.is_empty()
    }
}

/// The default idle timeout of keep-alive connections, in seconds: longer
/// than load balancers keep idle connections to their backends (60 s for AWS
/// ALB and nginx, 600 s for Google Cloud), so a connection is closed by the
/// load balancer rather than while it sends a new request on it.
pub const DEFAULT_IDLE_TIMEOUT_SECS: i64 = 620;

/// HTTP server settings (upstream `server.Config`, TOML table `[server]`).
/// `Default` is Go's zero value for the upstream settings and the default
/// for the Cabby-only ones, which Go's value does not have: a `[server]`
/// table decoded over it keeps `idle_timeout` at 620 when the table leaves
/// it out (as `--print-config` does at that value).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub host: String,
    pub port: i64,
    pub allowed_origins: String,
    pub max_conn: i64,
    /// How long an HTTP keep-alive connection may wait for its next request,
    /// in seconds, on every listener but the dedicated metrics server; 0: no
    /// limit (Cabby only).
    pub idle_timeout: i64,
    /// How long the socket of a live SSE or Durable Streams stream may take
    /// no bytes while data waits before the stream is closed as a slow
    /// client, in seconds; 0 (the default): no limit (Cabby only, D-202).
    pub stream_stall_timeout: i64,
    pub health_path: String,
    pub ssl: SslConfig,
    /// Use a valid `X-Request-ID` as the session id (Cabby only, D-137). Off
    /// by default: the server generates every session id.
    pub request_id_as_session_id: bool,
}

cabby_core::toml_section!(Config, "server.Config" {
    "host" => host,
    "port" => port,
    "allowed_origins" => allowed_origins,
    "max_conn" => max_conn,
    "idle_timeout" => idle_timeout,
    "stream_stall_timeout" => stream_stall_timeout,
    "health_path" => health_path,
    "ssl" => ssl,
    "request_id_as_session_id" => request_id_as_session_id,
});

impl Default for Config {
    fn default() -> Self {
        Self {
            host: String::new(),
            port: 0,
            allowed_origins: String::new(),
            max_conn: 0,
            idle_timeout: DEFAULT_IDLE_TIMEOUT_SECS,
            stream_stall_timeout: 0,
            health_path: String::new(),
            ssl: SslConfig::default(),
            request_id_as_session_id: false,
        }
    }
}

impl Config {
    /// Defaults (upstream `server.NewConfig`).
    pub fn new() -> Self {
        Self {
            host: "localhost".to_owned(),
            port: 8080,
            health_path: "/health".to_owned(),
            ssl: SslConfig::new(),
            ..Default::default()
        }
    }

    /// Renders the annotated TOML section (upstream `Config.ToToml`).
    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# Host address to bind to\n");
        out.push_str(&format!("host = {}\n", toml_quote(&self.host)));
        out.push_str("# Port to listen on\n");
        out.push_str(&format!("port = {}\n", self.port));
        out.push_str("# Allowed origins (a comma-separated list)\n");
        out.push_str(&format!("allowed_origins = {}\n", toml_quote(&self.allowed_origins)));
        out.push_str("# Maximum number of allowed concurrent connections\n");
        if self.max_conn == 0 {
            out.push_str("# max_conn = 1000\n");
        } else {
            out.push_str(&format!("max_conn = {}\n", self.max_conn));
        }
        // Cabby only: commented out at its default.
        out.push_str(
            "# Close an HTTP keep-alive connection idle this long between requests, in seconds; 0: never (Cabby only)\n",
        );
        if self.idle_timeout == DEFAULT_IDLE_TIMEOUT_SECS {
            out.push_str(&format!("# idle_timeout = {DEFAULT_IDLE_TIMEOUT_SECS}\n"));
        } else {
            out.push_str(&format!("idle_timeout = {}\n", self.idle_timeout));
        }
        // Cabby only (D-202): commented out at its default.
        out.push_str(
            "# Close an SSE or Durable Streams stream whose client takes no bytes this long while data waits, in seconds; 0: never (Cabby only)\n",
        );
        if self.stream_stall_timeout == 0 {
            out.push_str("# stream_stall_timeout = 0\n");
        } else {
            out.push_str(&format!("stream_stall_timeout = {}\n", self.stream_stall_timeout));
        }
        out.push_str("# Health check endpoint path\n");
        out.push_str(&format!("health_path = {}\n", toml_quote(&self.health_path)));
        // Cabby only (D-137): commented out when off.
        out.push_str("# Use a valid X-Request-ID header as the session id (Cabby only)\n");
        out.push_str(if self.request_id_as_session_id {
            "request_id_as_session_id = true\n"
        } else {
            "# request_id_as_session_id = true\n"
        });
        out.push_str("# SSL configuration\n");
        if self.ssl.cert_path.is_empty() {
            out.push_str("# ssl.cert_path =\n");
        } else {
            out.push_str(&format!("ssl.cert_path = {}\n", toml_quote(&self.ssl.cert_path)));
        }
        if self.ssl.key_path.is_empty() {
            out.push_str("# ssl.key_path =\n");
        } else {
            out.push_str(&format!("ssl.key_path = {}\n", toml_quote(&self.ssl.key_path)));
        }
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`).
    pub fn decode_toml(&mut self, toml: &str) -> Result<(), TomlError> {
        cabby_core::toml_config::decode(self, toml).map_err(|e| TomlError(e.0))?;
        Ok(())
    }
}
