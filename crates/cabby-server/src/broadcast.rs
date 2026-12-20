//! Broadcasters: HTTP endpoint, Redis Streams, legacy Redis pub/sub and legacy
//! NATS (upstream package `broadcast`; interfaces in `cabby_core::broadcast`).
//!
//! Status: implemented: HTTP, Redis Streams (redisx), legacy Redis and legacy NATS broadcasters.

use arc_swap::ArcSwap;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cabby_core::broadcast::{BroadcastError, Broadcaster, Handler};
use cabby_core::logger::{Attr, Level, LogValue, Logger};
use cabby_core::toml_config::{self, TomlSection, toml_quote};
use cabby_core::utils::MessageVerifier;
use cabby_core::{log_at, log_debug, log_info};

use crate::server::{self as http_server, HttpServer};

use crate::nats::NatsConfig;
use crate::redis::RedisConfig as RedisClientConfig;

/// Upstream `broadcast.HTTPConfig`. `Default` is Go's zero value.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct HttpConfig {
    pub port: i64,
    /// Address to listen on (empty: [`HttpConfig::listen_host`] picks it).
    pub host: String,
    pub path: String,
    /// Bearer token required on requests (empty: none).
    pub secret: String,
    /// Application secret the token is derived from when `secret` is empty
    /// (not a TOML field).
    pub secret_base: String,
    pub add_cors_headers: bool,
    /// Comma-separated CORS hosts.
    pub cors_hosts: String,
    /// Bytes; 0 disables the limit.
    pub max_body_size: i64,
}

cabby_core::redacted_debug!(HttpConfig,
    show [port, host, path, add_cors_headers, cors_hosts, max_body_size],
    hide [secret, secret_base]
);

/// Where an endpoint without a secret listens unless told otherwise (D-211).
pub const LOOPBACK_HOST: &str = "127.0.0.1";

/// Upstream `defaultHTTPPath`.
pub const DEFAULT_HTTP_PATH: &str = "/_broadcast";
/// Upstream `defaultMaxBodySize` (1 MB).
pub const DEFAULT_MAX_BODY_SIZE: i64 = 1_048_576;

fn decode(target: &mut impl TomlSection, toml: &str) -> Result<(), BroadcastError> {
    toml_config::decode(target, toml).map_err(|e| BroadcastError(e.0))?;
    Ok(())
}

cabby_core::toml_section!(HttpConfig, "broadcast.HTTPConfig" {
    "port" => port,
    "host" => host,
    "path" => path,
    "secret" => secret,
    "SecretBase" => secret_base,
    "cors_headers" => add_cors_headers,
    "cors_hosts" => cors_hosts,
    "max_body_size" => max_body_size,
});

impl HttpConfig {
    /// Upstream `broadcast.NewHTTPConfig()`.
    pub fn new() -> Self {
        Self { path: DEFAULT_HTTP_PATH.to_owned(), max_body_size: DEFAULT_MAX_BODY_SIZE, ..Default::default() }
    }

    pub fn is_secured(&self) -> bool {
        !self.secret.is_empty() || !self.secret_base.is_empty()
    }

    /// The startup record of the endpoint at `url`: whether broadcasts need
    /// authorization and whether CORS is enabled.
    pub(crate) fn startup_record(&self, url: &str) -> (Level, String) {
        crate::server::endpoint_record(
            &format!("Accept broadcast requests at {url}"),
            self.is_secured(),
            self.add_cors_headers,
            OPEN_BROADCAST_ENDPOINT,
        )
    }

    /// The address the endpoint listens on: `host` when set, else the main
    /// server's `server_host` with a secret, else the loopback address only
    /// (D-211).
    pub fn listen_host<'a>(&'a self, server_host: &'a str) -> &'a str {
        if !self.host.is_empty() {
            &self.host
        } else if self.is_secured() {
            server_host
        } else {
            LOOPBACK_HOST
        }
    }

    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# HTTP server port (can be the same as the main server port)\n");
        out.push_str(&format!("port = {}\n", self.port));
        out.push_str("# HTTP server host; empty: the main server host with a secret, else 127.0.0.1 (Cabby only)\n");
        if self.host.is_empty() {
            out.push_str("# host = \"\"\n");
        } else {
            out.push_str(&format!("host = {}\n", toml_quote(&self.host)));
        }
        out.push_str("# HTTP endpoint path for broadcasts\n");
        out.push_str(&format!("path = {}\n", toml_quote(&self.path)));
        out.push_str("# Secret token to authenticate broadcasting requests\n");
        if self.secret.is_empty() {
            out.push_str("# secret = \"\"\n");
        } else {
            out.push_str(&format!("secret = {}\n", toml_quote(&self.secret)));
        }
        out.push_str("# Enable CORS headers (allowed origins are used as allowed hosts)\n");
        out.push_str(if self.add_cors_headers { "cors_headers = true\n" } else { "# cors_headers = false\n" });
        out.push_str("# Maximum allowed size of the request body (in bytes)\n");
        out.push_str(&format!("max_body_size = {}\n", self.max_body_size));
        out.push('\n');
        out
    }

    pub fn decode_toml(&mut self, toml: &str) -> Result<(), BroadcastError> {
        decode(self, toml)
    }
}

/// An HTTP request as seen by the broadcast handler.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HttpRequest {
    pub method: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Upstream `broadcastKeyPhrase`: the secret is derived by signing it.
const BROADCAST_KEY_PHRASE: &str = "broadcast-cable";

impl HttpRequest {
    /// First value of a header (Go `r.Header.Get`), matching names case-insensitively.
    pub fn header(&self, name: &str) -> &str {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map_or("", |(_, v)| v.as_str())
    }
}

/// A broadcast endpoint response: status and headers (CORS).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: http::HeaderMap,
}

impl HttpResponse {
    fn status(status: u16, headers: http::HeaderMap) -> Self {
        Self { status, headers }
    }
}

/// What `Prepare` derives from the configuration.
#[derive(Default)]
struct Prepared {
    /// `Bearer <secret>`, or empty when requests are not authenticated.
    auth_header: String,
    max_body_size: Option<u64>,
    /// `Some(origins)` when CORS is enabled.
    cors_hosts: Option<http_server::AllowedOrigins>,
}

cabby_core::redacted_debug!(Prepared, show[cors_hosts, max_body_size], hide[auth_header]);

impl Prepared {
    /// Derives the authorization token (from `secret_base` when there is no
    /// secret, stored as the secret) and the CORS settings; true when the
    /// secret was generated now.
    fn derive(conf: &mut HttpConfig) -> (Self, bool) {
        let generated = conf.secret.is_empty() && !conf.secret_base.is_empty();
        if generated {
            conf.secret = MessageVerifier::new(&conf.secret_base).sign(BROADCAST_KEY_PHRASE.as_bytes());
        }
        let auth_header = if conf.secret.is_empty() { String::new() } else { format!("Bearer {}", conf.secret) };
        let cors_hosts = conf.add_cors_headers.then(|| http_server::AllowedOrigins::new(&conf.cors_hosts));
        let max_body_size = u64::try_from(conf.max_body_size).ok().filter(|m| *m > 0);
        (Prepared { auth_header, cors_hosts, max_body_size }, generated)
    }
}

/// What the startup record of the endpoint says when it requires no
/// authorization.
const OPEN_BROADCAST_ENDPOINT: &str = "anyone who can reach it can broadcast to any stream and disconnect \
clients; set --broadcast_key or --secret to require authorization";

/// The startup record of an endpoint without a secret that listens on the
/// loopback address (D-211).
const LOOPBACK_ONLY: &str = "The HTTP broadcast endpoint has no secret, so it accepts requests from this \
host only; set --broadcast_key or --secret, or --http_broadcast_host to listen on other addresses";

/// Whether `server`, the one the endpoint was mounted on, listens on
/// [`LOOPBACK_HOST`] only.
fn listens_on_loopback(server: &HttpServer) -> bool {
    server.address().split_once("://").is_some_and(|(_, addr)| addr.starts_with(&format!("{LOOPBACK_HOST}:")))
}

fn log(level: Level, msg: &str, attrs: &[Attr]) {
    if !crate::metrics::log_enabled(level) {
        return;
    }
    let mut all = Vec::with_capacity(attrs.len() + 2);
    all.push(Attr::new("context", LogValue::String("broadcast".into())));
    all.push(Attr::new("provider", LogValue::String("http".into())));
    all.extend_from_slice(attrs);
    crate::metrics::log(level, msg, &all);
}

struct HttpInner {
    node: Arc<dyn Handler>,
    conf: Mutex<HttpConfig>,
    prepared: ArcSwap<Prepared>,
    /// How long reading a request body may take
    /// ([`http_server::BODY_READ_TIMEOUT`]; shorter in tests).
    body_timeout: std::time::Duration,
}

/// HTTP broadcast endpoint (upstream `broadcast.HTTPBroadcaster`): accepts
/// `POST <path>` on its port (the main server's when the ports match), optionally
/// authenticated with `Authorization: Bearer <secret>`.
pub struct HttpBroadcaster {
    inner: Arc<HttpInner>,
    server: Mutex<Option<Arc<HttpServer>>>,
}

impl HttpBroadcaster {
    /// The endpoint for `config`: it requires the authorization the
    /// configuration asks for from the start, also when served without
    /// [`HttpBroadcaster::prepare`].
    pub fn new(node: Arc<dyn Handler>, config: &HttpConfig) -> Self {
        let (prepared, _) = Prepared::derive(&mut config.clone());
        Self {
            inner: Arc::new(HttpInner {
                node,
                conf: Mutex::new(config.clone()),
                prepared: ArcSwap::from_pointee(prepared),
                body_timeout: http_server::BODY_READ_TIMEOUT,
            }),
            server: Mutex::new(None),
        }
    }

    /// Derives the authorization token and CORS settings (upstream `Prepare`),
    /// and logs a token generated from the application secret.
    pub fn prepare(&self) -> Result<(), BroadcastError> {
        let mut conf = self.inner.conf.lock().unwrap_or_else(|e| e.into_inner());
        let (prepared, generated) = Prepared::derive(&mut conf);
        if generated {
            log(Level::Info, "auto-generated authorization secret from the application secret", &[]);
        }
        self.inner.prepared.store(Arc::new(prepared));
        Ok(())
    }

    /// Serves one request and returns the response status (upstream `Handler`).
    pub fn handle(&self, request: &HttpRequest) -> u16 {
        self.handle_full(request).status
    }

    /// [`HttpBroadcaster::handle`] with the response headers.
    pub fn handle_full(&self, request: &HttpRequest) -> HttpResponse {
        let inner = &self.inner;
        match inner.check(&request.method, |name| request.header(name).as_bytes()) {
            Err(resp) => resp,
            Ok((headers, max)) => {
                if let Some(max) = max.filter(|max| request.body.len() as u64 > *max) {
                    log(Level::Debug, "request body is too large", &[Attr::new("limit", LogValue::Uint(max))]);
                    return HttpResponse::status(413, headers);
                }
                HttpResponse::status(inner.deliver(&request.body), headers)
            }
        }
    }

    /// The endpoint as a server handler (reads the body only after the method
    /// and authorization checks, at most `max_body_size` bytes, as upstream, and
    /// within [`http_server::BODY_READ_TIMEOUT`]: a later body is answered as a
    /// failed read, D-119).
    pub fn http_handler(&self) -> impl http_server::Handler + use<> {
        let inner = Arc::clone(&self.inner);
        move |req: http_server::Request| {
            let inner = Arc::clone(&inner);
            async move {
                let (parts, body) = req.into_parts();
                // Go compares header values as raw bytes (non-ASCII keys work).
                let header = |name: &str| parts.headers.get(name).map_or(&b""[..], http::HeaderValue::as_bytes);
                let resp = match inner.check(parts.method.as_str(), header) {
                    Err(resp) => resp,
                    Ok((headers, max)) => {
                        match http_server::read_body_within(body, max, inner.body_timeout).await {
                            Ok(body) => HttpResponse::status(inner.deliver(&body), headers),
                            Err(http_server::BodyError::TooLarge(limit)) => {
                                log(
                                    Level::Debug,
                                    "request body is too large",
                                    &[Attr::new("limit", LogValue::Uint(limit))],
                                );
                                HttpResponse::status(413, headers)
                            }
                            Err(http_server::BodyError::Read(_)) => {
                                log(Level::Error, "failed to read request body", &[]);
                                // Go closes a connection whose request body failed.
                                let mut headers = headers;
                                headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
                                HttpResponse::status(422, headers)
                            }
                        }
                    }
                };
                let mut out = http_server::status_response(resp.status);
                *out.headers_mut() = resp.headers;
                out
            }
        }
    }
}

impl HttpInner {
    /// CORS, preflight, method and authorization checks: `Ok((headers, limit))` to go on
    /// with the body, or the final response.
    fn check<'a>(
        &self,
        method: &str,
        header: impl Fn(&str) -> &'a [u8],
    ) -> Result<(http::HeaderMap, Option<u64>), HttpResponse> {
        let prepared = self.prepared.load();
        let mut headers = http::HeaderMap::new();
        if let Some(hosts) = &prepared.cors_hosts {
            http_server::write_cors_headers(&mut headers, &String::from_utf8_lossy(header("Origin")), hosts);
            if method == "OPTIONS" {
                return Err(HttpResponse::status(200, headers));
            }
        }
        if method != "POST" {
            log(Level::Debug, "invalid request method", &[Attr::new("method", LogValue::String(method.to_owned()))]);
            return Err(HttpResponse::status(422, headers));
        }
        if !prepared.auth_header.is_empty()
            && !cabby_core::utils::constant_time_eq(header("Authorization"), prepared.auth_header.as_bytes())
        {
            return Err(HttpResponse::status(401, headers));
        }
        Ok((headers, prepared.max_body_size))
    }

    /// Hands the payload to the node: 201; 501 when it fails; 503 when a
    /// remote disconnect it carries was delivered but could not be kept
    /// across restarts (D-084).
    fn deliver(&self, body: &[u8]) -> u16 {
        self.node.handle_acknowledged(body).map_or_else(|e| e.status(), |()| 201)
    }
}

impl Broadcaster for HttpBroadcaster {
    /// Mounts the endpoint on the server for the configured port and starts it
    /// if needed (upstream `Start`). Bind errors are returned; `done` is unused
    /// since a listening server does not stop on its own.
    fn start(&self, _done: Sender<BroadcastError>) -> Result<(), BroadcastError> {
        let conf = self.inner.conf.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let (port, path, secured) = (conf.port, conf.path.clone(), conf.is_secured());
        let host = conf.listen_host(&http_server::current_defaults().host).to_owned();
        self.prepare()?;
        let (server, own) = http_server::for_host_port(&host, &port.to_string()).map_err(|e| BroadcastError(e.0))?;
        server.setup_handler(&path, self.http_handler());

        let (level, msg) = conf.startup_record(&format!("{}{path}", server.address()));
        log(level, &msg, &[]);
        // Only on a server of its own: on a shared one the host is the other
        // endpoint's, which --http_broadcast_host does not change.
        if own && !secured && listens_on_loopback(&server) {
            log(Level::Info, LOOPBACK_ONLY, &[]);
        }

        if let Err(e) = server.start_and_announce("broadcasting HTTP server") {
            server.shutdown();
            server.release_handlers();
            return Err(BroadcastError(format!("broadcasting HTTP server at {} stopped: {e}", server.address())));
        }
        *self.server.lock().unwrap_or_else(|e| e.into_inner()) = Some(server);
        Ok(())
    }

    /// Shuts the server down (upstream `Shutdown`).
    fn shutdown(&self) -> Result<(), BroadcastError> {
        if let Some(server) = self.server.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
            server.shutdown();
        }
        Ok(())
    }

    fn is_fanout(&self) -> bool {
        false
    }
}

/// Upstream `broadcast.RedisConfig` (Redis Streams). `Default` is Go's zero value.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedisConfig {
    pub stream: String,
    pub group: String,
    pub stream_read_block_milliseconds: i64,
    pub redis: Option<RedisClientConfig>,
}

cabby_core::toml_section!(RedisConfig, "broadcast.RedisConfig" {
    "stream" => stream,
    "group" => group,
    "stream_read_block_milliseconds" => stream_read_block_milliseconds,
    "redis" => redis,
});

impl RedisConfig {
    /// Upstream `broadcast.NewRedisConfig()`.
    pub fn new() -> Self {
        Self {
            stream: "__anycable__".to_owned(),
            group: "bx".to_owned(),
            stream_read_block_milliseconds: 2000,
            redis: None,
        }
    }

    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# Redis stream name for broadcasts\n");
        out.push_str(&format!("stream = {}\n", toml_quote(&self.stream)));
        out.push_str("# Stream consumer group name\n");
        out.push_str(&format!("group = {}\n", toml_quote(&self.group)));
        out.push_str("# Streams read wait time in milliseconds\n");
        out.push_str(&format!("stream_read_block_milliseconds = {}\n", self.stream_read_block_milliseconds));
        out.push('\n');
        out
    }

    pub fn decode_toml(&mut self, toml: &str) -> Result<(), BroadcastError> {
        decode(self, toml)
    }
}

/// Redis Streams broadcaster (upstream `broadcast.RedisBroadcaster`): every
/// node reads the stream in one consumer group, so each broadcast is handled
/// by one node.
pub struct RedisBroadcaster {
    stream: String,
    redis: RedisClientConfig,
    streamer: crate::redis::Streamer,
    log: Logger,
}

impl RedisBroadcaster {
    pub fn new(node: Arc<dyn Handler>, config: &RedisConfig) -> Self {
        let name = cabby_core::utils::nanoid(6);
        let redis = crate::redis::or_defaults(config.redis.as_ref());
        // Upstream: `l.With("context", "broadcast").With("provider", "redisx").With("consumer", name)`.
        let log = Logger::default().with("context", "broadcast").with("provider", "redisx").with("consumer", &name);
        let handler_log = log.clone();
        let handler: crate::redis::StreamHandler = Arc::new(move |message| match message.get("payload") {
            Some(payload) => {
                log_debug!(handler_log, "received broadcast");
                node.handle_broadcast(payload.as_bytes()).map_err(|e| crate::redis::RedisError(e.0))
            }
            None => Err(crate::redis::RedisError("missing payload field".to_owned())),
        });
        let streamer = crate::redis::Streamer::with_log(
            &config.stream,
            &config.group,
            &redis,
            crate::redis::StreamerOptions {
                block_ms: Some(config.stream_read_block_milliseconds),
                consumer_name: Some(name.clone()),
                handler: Some(handler),
            },
            log.clone(),
        );
        Self { stream: config.stream.clone(), redis, streamer, log }
    }
}

impl Broadcaster for RedisBroadcaster {
    fn start(&self, _done: Sender<BroadcastError>) -> Result<(), BroadcastError> {
        self.streamer
            .start()
            .map_err(|e| BroadcastError(format!("failed to initialize Redis stream, cause: {}", e.0)))?;

        let mut redis = self.redis.clone();
        let _ = redis.to_client_options();
        // Hosts from a URL that may hold part of a password are shown as `***` (D-093).
        let hosts = format!("[{}]", redis.logged_hostnames().join(" "));
        let msg = if redis.is_sentinel() {
            format!("Starting Redis broadcaster at {hosts} (sentinels)")
        } else if redis.is_cluster() {
            format!("Starting Redis broadcaster at {hosts} (cluster)")
        } else {
            format!("Starting Redis broadcaster at {}", redis.logged_hostname())
        };
        log_info!(self.log, &msg, "stream" => &self.stream);
        Ok(())
    }

    fn shutdown(&self) -> Result<(), BroadcastError> {
        self.streamer.shutdown().map_err(|e| BroadcastError(e.0))
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), BroadcastError> {
        self.streamer.shutdown_within(remaining).map_err(|e| BroadcastError(e.0))
    }

    fn is_fanout(&self) -> bool {
        false
    }
}

/// The channel the legacy Redis broadcaster, and the subject the legacy NATS
/// broadcaster, read by default (`--redis_channel`, `--nats_channel`).
pub const LEGACY_CHANNEL: &str = "__anycable__";

/// Upstream `broadcast.LegacyRedisConfig`. `Default` is Go's zero value.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LegacyRedisConfig {
    pub channel: String,
    pub redis: Option<RedisClientConfig>,
}

cabby_core::toml_section!(LegacyRedisConfig, "broadcast.LegacyRedisConfig" {
    "channel" => channel,
    "redis" => redis,
});

impl LegacyRedisConfig {
    /// Upstream `broadcast.NewLegacyRedisConfig()`.
    pub fn new() -> Self {
        Self { channel: LEGACY_CHANNEL.to_owned(), redis: None }
    }

    pub fn to_toml(&self) -> String {
        format!("channel = {}\n\n", toml_quote(&self.channel))
    }

    pub fn decode_toml(&mut self, toml: &str) -> Result<(), BroadcastError> {
        decode(self, toml)
    }
}

/// Legacy Redis pub/sub broadcaster (upstream `broadcast.LegacyRedisBroadcaster`):
/// every node subscribes to the channel. The subscription is kept alive like
/// the pub/sub subscriber's (deviation D-003).
pub struct LegacyRedisBroadcaster {
    node: Arc<dyn Handler>,
    redis: RedisClientConfig,
    subscriptions: crate::redis::subscription::Subscriptions,
    started: std::sync::atomic::AtomicBool,
    dropped: crate::redis::DroppedMessages,
    log: Logger,
}

/// Hands pub/sub payloads to the node (upstream `OnMessage` hook).
struct PubSubSink {
    node: Arc<dyn Handler>,
    log: Logger,
    dropped: crate::redis::DroppedMessages,
}

impl crate::redis::subscription::Sink for PubSubSink {
    fn message(&self, _channel: &str, payload: &[u8]) {
        log_debug!(self.log, "received pubsub message");
        self.node.handle_pubsub(payload);
    }

    fn dropped(&self) {
        self.dropped.count();
    }
}

impl LegacyRedisBroadcaster {
    pub fn new(node: Arc<dyn Handler>, config: &LegacyRedisConfig) -> Self {
        let redis = crate::redis::or_defaults(config.redis.as_ref());
        let log = Logger::default().with("context", "broadcast").with("provider", "redis");
        let subscriptions = crate::redis::subscription::Subscriptions::new(crate::redis::subscription::Settings {
            log: log.clone(),
            primary: config.channel.clone(),
            max_reconnect_attempts: redis.max_reconnect_attempts,
            connected_msg: "subscribed to Redis channel",
            reconnected_msg: "reconnected to Redis channel",
            exhausted_error: "Redis reconnect attempts exceeded",
            subscribe_failed: "failed to subscribe to Redis channel",
            lost: &[
                (cabby_core::logger::Level::Error, "Redis subscription error"),
                (cabby_core::logger::Level::Warn, "Redis connection failed"),
            ],
            // Broadcasts arrive on one fixed channel: nobody waits for it.
            activations: None,
            prefix: Default::default(),
            // Broadcasts are not stored: there is nothing to read back.
            catch_up: None,
        });
        subscriptions.subscribe(&config.channel);
        Self {
            node,
            redis,
            subscriptions,
            started: std::sync::atomic::AtomicBool::new(false),
            dropped: Default::default(),
            log,
        }
    }

    /// Counts the broadcasts dropped because the node was not keeping up in
    /// `redis_dropped_total` on `metrics` (D-229).
    #[must_use]
    pub fn with_metrics(self, metrics: Arc<dyn crate::metrics::Instrumenter>) -> Self {
        Self { dropped: crate::redis::DroppedMessages::register(metrics), ..self }
    }
}

impl Broadcaster for LegacyRedisBroadcaster {
    fn start(&self, done: Sender<BroadcastError>) -> Result<(), BroadcastError> {
        let mut redis = self.redis.clone();
        redis.to_client_options().map_err(|e| BroadcastError(e.0))?;
        let spec = redis.connect_spec().map_err(|e| BroadcastError(e.0))?;

        let msg = crate::redis::pubsub_start_message("Starting Redis pub/sub", &redis);
        // Upstream logs the single-instance line at debug level.
        let level = if redis.is_sentinel() || redis.is_cluster() {
            cabby_core::logger::Level::Info
        } else {
            cabby_core::logger::Level::Debug
        };
        log_at!(self.log, level, &msg);

        self.started.store(true, std::sync::atomic::Ordering::SeqCst);
        self.subscriptions.start(
            spec,
            Arc::new(PubSubSink { node: Arc::clone(&self.node), log: self.log.clone(), dropped: self.dropped.clone() }),
            Box::new(move |err| {
                let _ = done.send(BroadcastError(err));
            }),
        );
        Ok(())
    }

    fn shutdown(&self) -> Result<(), BroadcastError> {
        self.shutdown_within(Duration::MAX)
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), BroadcastError> {
        if !self.started.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        log_debug!(self.log, "shutting down Redis pub/sub");
        self.subscriptions.shutdown(remaining.min(Duration::from_secs(2)));
        Ok(())
    }

    fn is_fanout(&self) -> bool {
        true
    }
}

/// Upstream `broadcast.LegacyNATSConfig`. `Default` is Go's zero value.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LegacyNatsConfig {
    pub channel: String,
    pub nats: Option<NatsConfig>,
}

cabby_core::toml_section!(LegacyNatsConfig, "broadcast.LegacyNATSConfig" {
    "channel" => channel,
    "nats" => nats,
});

impl LegacyNatsConfig {
    /// Upstream `broadcast.NewLegacyNATSConfig()`.
    pub fn new() -> Self {
        Self { channel: LEGACY_CHANNEL.to_owned(), nats: None }
    }

    pub fn to_toml(&self) -> String {
        format!("channel = {}\n\n", toml_quote(&self.channel))
    }

    pub fn decode_toml(&mut self, toml: &str) -> Result<(), BroadcastError> {
        decode(self, toml)
    }
}

/// Legacy NATS broadcaster (upstream `broadcast.LegacyNATSBroadcaster`):
/// every message on the channel subject is a fan-out broadcast.
pub struct LegacyNatsBroadcaster {
    node: Arc<dyn Handler>,
    config: LegacyNatsConfig,
    conn: std::sync::Mutex<Option<cabby_core::nats::client::Connection>>,
    log: Logger,
}

impl LegacyNatsBroadcaster {
    /// Upstream `NewLegacyNATSBroadcaster(node, config)`.
    pub fn new(node: Arc<dyn Handler>, config: &LegacyNatsConfig) -> Self {
        Self {
            node,
            config: config.clone(),
            conn: std::sync::Mutex::new(None),
            log: Logger::default().with("context", "broadcast").with("provider", "nats"),
        }
    }
}

impl Broadcaster for LegacyNatsBroadcaster {
    fn start(&self, done: Sender<BroadcastError>) -> Result<(), BroadcastError> {
        let nats = self.config.nats.clone().ok_or_else(|| BroadcastError("NATS configuration is missing".into()))?;
        let node = self.node.clone();
        let log = self.log.clone();
        let on_message = move |msg: cabby_core::nats::client::Incoming| {
            log_debug!(log, "received pubsub message");
            node.handle_pubsub(&msg.payload)
        };
        // Out of reconnect attempts: fatal, as for the NATS pub/sub.
        let gave_up = move |e: cabby_core::nats::NatsError| {
            let _ = done.send(BroadcastError(e.0));
        };
        let conn = cabby_core::nats::client::Connection::open(
            &nats,
            "cabby-nats-broadcast",
            self.log.clone(),
            on_message,
            gave_up,
        )
        .map_err(|e| BroadcastError(e.0))?;
        if let Err(e) = conn.subscribe_sync(&self.config.channel) {
            conn.close();
            return Err(BroadcastError(e.0));
        }
        log_info!(self.log, "subscribing for broadcasts", "channel" => &self.config.channel);
        *self.conn.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(conn);
        Ok(())
    }

    fn shutdown(&self) -> Result<(), BroadcastError> {
        self.shutdown_within(Duration::MAX)
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), BroadcastError> {
        let conn = self.conn.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some(c) = conn {
            c.close_within(remaining);
        }
        Ok(())
    }

    fn is_fanout(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::tests::support::{request, start};
    use cabby_core::broadcast::Undelivered;

    #[derive(Default)]
    struct Recorder(Mutex<Vec<Vec<u8>>>);

    impl Handler for Recorder {
        fn handle_broadcast(&self, json: &[u8]) -> Result<(), BroadcastError> {
            self.0.lock().unwrap().push(json.to_vec());
            Ok(())
        }

        fn handle_pubsub(&self, _json: &[u8]) {}
    }

    /// Pins D-211: without a secret the endpoint listens on the loopback
    /// address unless a host is set; with one, on the main server's host.
    #[test]
    fn deviation_d211_the_endpoint_without_a_secret_listens_on_loopback() {
        let open = HttpConfig::new();
        assert_eq!(LOOPBACK_HOST, open.listen_host("0.0.0.0"));
        let secured = HttpConfig { secret: "s".into(), ..HttpConfig::new() };
        assert_eq!("0.0.0.0", secured.listen_host("0.0.0.0"));
        let based = HttpConfig { secret_base: "s".into(), ..HttpConfig::new() };
        assert_eq!("0.0.0.0", based.listen_host("0.0.0.0"));
        for conf in [&open, &secured] {
            let set = HttpConfig { host: "10.0.0.5".into(), ..conf.clone() };
            assert_eq!("10.0.0.5", set.listen_host("0.0.0.0"));
        }

        // Port 0: no other test asks the registry for it.
        let broadcaster = HttpBroadcaster::new(Arc::new(Recorder::default()) as Arc<dyn Handler>, &open);
        broadcaster.start(std::sync::mpsc::channel().0).unwrap();
        let server = broadcaster.server.lock().unwrap().clone().expect("started");
        assert_eq!("http://127.0.0.1:0", server.address());
        assert!(listens_on_loopback(&server));
        broadcaster.shutdown().unwrap();
    }

    /// Pins D-084: a broadcast whose remote disconnect the broker could not
    /// keep is answered 503 (delivered, but not kept across
    /// restarts); one the node fails to handle, 501.
    #[test]
    fn deviation_d084_a_remote_disconnect_that_was_not_kept_is_answered_503() {
        struct Answers;
        impl Handler for Answers {
            fn handle_broadcast(&self, _: &[u8]) -> Result<(), BroadcastError> {
                unreachable!("broadcasts over HTTP are acknowledged")
            }
            fn handle_acknowledged(&self, json: &[u8]) -> Result<(), Undelivered> {
                match json {
                    b"kept" => Ok(()),
                    b"not kept" => Err(Undelivered::NotKept("no answer".into())),
                    _ => Err(Undelivered::Failed("invalid".into())),
                }
            }
            fn handle_pubsub(&self, _: &[u8]) {}
        }
        let broadcaster = HttpBroadcaster::new(Arc::new(Answers) as Arc<dyn Handler>, &HttpConfig::new());
        broadcaster.prepare().unwrap();
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler(DEFAULT_HTTP_PATH, broadcaster.http_handler());
        let addr = start(&server);
        let post = |body: &[u8]| request(addr, &format!("POST /_broadcast HTTP/1.1\r\nHost: {addr}"), body).status;
        assert_eq!(201, post(b"kept"));
        assert_eq!(503, post(b"not kept"));
        assert_eq!(501, post(b"garbage"));
        server.shutdown();
    }

    /// Pins D-186 on the HTTP broadcast endpoint (`--http_broadcast_cors`).
    #[test]
    fn deviation_d186_cors_credentials_only_for_listed_origins() {
        crate::server::tests::support::assert_cors_credentials_only_for_listed_origins(DEFAULT_HTTP_PATH, |hosts| {
            let mut config = HttpConfig::new();
            config.add_cors_headers = true;
            config.cors_hosts = hosts.to_owned();
            let broadcaster = HttpBroadcaster::new(Arc::new(Recorder::default()) as Arc<dyn Handler>, &config);
            broadcaster.prepare().unwrap();
            let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
            server.setup_handler(DEFAULT_HTTP_PATH, broadcaster.http_handler());
            (start(&server), crate::server::tests::support::ServerGuard(server))
        });
    }

    #[test]
    fn serves_broadcasts_over_http() {
        let recorder = Arc::new(Recorder::default());
        let mut config = HttpConfig::new();
        config.secret = "s3cr3t".into();
        config.add_cors_headers = true;
        config.max_body_size = 32;
        let broadcaster = HttpBroadcaster::new(Arc::clone(&recorder) as Arc<dyn Handler>, &config);
        broadcaster.prepare().unwrap();

        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler(DEFAULT_HTTP_PATH, broadcaster.http_handler());
        let addr = start(&server);
        let post = |headers: &str, body: &[u8]| {
            request(addr, &format!("POST /_broadcast HTTP/1.1\r\nHost: {addr}{headers}"), body)
        };

        let ok = post("\r\nAuthorization: Bearer s3cr3t", b"{\"stream\":\"a\"}");
        assert_eq!(201, ok.status);
        assert_eq!(Some("*"), ok.header("access-control-allow-origin"));
        assert_eq!(vec![b"{\"stream\":\"a\"}".to_vec()], *recorder.0.lock().unwrap());

        assert_eq!(401, post("\r\nAuthorization: Bearer wrong", b"{}").status);
        assert_eq!(413, post("\r\nAuthorization: Bearer s3cr3t", &[b'x'; 64]).status);
        // The method is checked before the body is read.
        let get = request(addr, &format!("GET /_broadcast HTTP/1.1\r\nHost: {addr}"), &[b'x'; 64]);
        assert_eq!(422, get.status);
        let preflight = request(addr, &format!("OPTIONS /_broadcast HTTP/1.1\r\nHost: {addr}"), b"");
        assert_eq!(200, preflight.status);
        assert_eq!(Some("POST, OPTIONS"), preflight.header("access-control-allow-methods"));
        assert_eq!(1, recorder.0.lock().unwrap().len());
        server.shutdown();
    }

    /// A broadcaster served without `prepare` (a library caller mounting
    /// its handler) requires the authorization its configuration asks for,
    /// a secret or one derived from the application secret.
    #[test]
    fn an_unprepared_endpoint_requires_its_authorization() {
        for (secret, secret_base) in [("s3cr3t", ""), ("", "app-secret")] {
            let recorder = Arc::new(Recorder::default());
            let mut config = HttpConfig::new();
            config.secret = secret.into();
            config.secret_base = secret_base.into();
            let broadcaster = HttpBroadcaster::new(Arc::clone(&recorder) as Arc<dyn Handler>, &config);
            let request = |authorization: &str| HttpRequest {
                method: "POST".into(),
                headers: vec![("Authorization".into(), authorization.into())],
                body: b"{\"stream\":\"a\"}".to_vec(),
            };
            assert_eq!(401, broadcaster.handle(&request("")), "{secret:?} {secret_base:?}");
            let token = if secret.is_empty() {
                MessageVerifier::new(secret_base).sign(BROADCAST_KEY_PHRASE.as_bytes())
            } else {
                secret.to_owned()
            };
            assert_eq!(201, broadcaster.handle(&request(&format!("Bearer {token}"))));
            assert_eq!(1, recorder.0.lock().unwrap().len());
        }
    }

    /// The startup record says whether broadcasts need authorization: at info
    /// level when they do; at warn level when they don't, with what anyone who
    /// can reach the endpoint can do and the settings that require
    /// authorization.
    #[test]
    fn an_endpoint_without_authorization_is_announced_as_a_warning() {
        let announcement = |secret: &str, secret_base: &str, cors: bool| {
            let mut config = HttpConfig::new();
            config.secret = secret.into();
            config.secret_base = secret_base.into();
            config.add_cors_headers = cors;
            config.startup_record("http://0.0.0.0:8090/_broadcast")
        };
        assert_eq!(
            (
                Level::Warn,
                "Accept broadcast requests at http://0.0.0.0:8090/_broadcast (no authorization): anyone who can \
reach it can broadcast to any stream and disconnect clients; set --broadcast_key or --secret to require authorization"
                    .to_owned()
            ),
            announcement("", "", false)
        );
        assert_eq!(
            (
                Level::Warn,
                "Accept broadcast requests at http://0.0.0.0:8090/_broadcast (no authorization, CORS enabled): \
anyone who can reach it can broadcast to any stream and disconnect clients; set --broadcast_key or --secret to \
require authorization"
                    .to_owned()
            ),
            announcement("", "", true)
        );
        for (secret, secret_base) in [("s3cr3t", ""), ("", "app-secret")] {
            assert_eq!(
                (
                    Level::Info,
                    "Accept broadcast requests at http://0.0.0.0:8090/_broadcast (authorization required)".to_owned()
                ),
                announcement(secret, secret_base, false),
                "{secret:?} {secret_base:?}"
            );
        }
    }

    /// M6 (independent review): Go compares the `Authorization` header as raw
    /// bytes, so a correct non-ASCII key is accepted (Go 201). Before, a
    /// non-ASCII value was dropped and the request answered 401.
    #[test]
    fn accepts_a_non_ascii_key() {
        let recorder = Arc::new(Recorder::default());
        let mut config = HttpConfig::new();
        config.secret = "pässwörd".into();
        let broadcaster = HttpBroadcaster::new(Arc::clone(&recorder) as Arc<dyn Handler>, &config);
        broadcaster.prepare().unwrap();
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler(DEFAULT_HTTP_PATH, broadcaster.http_handler());
        let addr = start(&server);
        let post = |auth: &str| {
            request(addr, &format!("POST /_broadcast HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {auth}"), b"{}")
        };
        assert_eq!(201, post("Bearer pässwörd").status);
        assert_eq!(401, post("Bearer pässwörX").status);
        assert_eq!(1, recorder.0.lock().unwrap().len());
        server.shutdown();
    }

    /// D-150 on the broadcast endpoint's server.
    #[test]
    fn deviation_d150_a_large_head_closes_the_connection() {
        let (server, addr, _) = served(crate::server::BODY_READ_TIMEOUT);
        let prefix = "POST /_broadcast HTTP/1.1\r\nHost: x\r\nContent-Length: 0";
        crate::server::tests::support::assert_closes_after_a_large_head(addr, prefix, 401);
        server.shutdown();
    }

    /// TCP keep-alive on the broadcast endpoint's server's accepted sockets.
    #[test]
    fn the_broadcast_server_sets_tcp_keep_alive() {
        let (server, _, _) = served(crate::server::BODY_READ_TIMEOUT);
        crate::server::tests::support::assert_accepted_sockets_keep_alive(&server);
        server.shutdown();
    }

    /// A broadcaster on a server bound to port 0 whose body reads may take
    /// `body_timeout`.
    fn served(body_timeout: std::time::Duration) -> (Arc<HttpServer>, std::net::SocketAddr, Arc<Recorder>) {
        let recorder = Arc::new(Recorder::default());
        let mut config = HttpConfig::new();
        config.secret = "s3cr3t".into();
        let mut broadcaster = HttpBroadcaster::new(Arc::clone(&recorder) as Arc<dyn Handler>, &config);
        Arc::get_mut(&mut broadcaster.inner).expect("not shared yet").body_timeout = body_timeout;
        broadcaster.prepare().unwrap();
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler(DEFAULT_HTTP_PATH, broadcaster.http_handler());
        let addr = start(&server);
        (server, addr, recorder)
    }

    /// Pins D-119 for HTTP broadcasts: a body that stops arriving is answered
    /// 422 when the body timeout passes, as Go answers a failed body read (and
    /// the connection closes); nothing is broadcast.
    #[test]
    fn deviation_d119_a_stalled_body_is_answered_at_the_deadline() {
        use crate::server::tests::support::{SHORT_BODY_TIMEOUT, assert_answered_at_the_deadline, stalled_body};
        let (server, addr, recorder) = served(SHORT_BODY_TIMEOUT);
        let head = format!("POST /_broadcast HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer s3cr3t");
        let (resp, elapsed) = stalled_body(addr, &head, 100, b"{\"str");
        assert_answered_at_the_deadline(&resp, elapsed, 422);
        assert!(recorder.0.lock().unwrap().is_empty());
        server.shutdown();
    }

    /// D-119: a body that arrives in parts, all within the body timeout, is
    /// broadcast as before.
    #[test]
    fn deviation_d119_a_slow_body_within_the_deadline_is_broadcast() {
        use crate::server::tests::support::slow_body;
        let (server, addr, recorder) = served(std::time::Duration::from_millis(900));
        let head = format!("POST /_broadcast HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer s3cr3t");
        let body = b"{\"stream\":\"a\",\"data\":\"1\"}";
        let resp = slow_body(addr, &head, body, std::time::Duration::from_millis(150));
        assert_eq!(201, resp.status);
        assert!(resp.body.is_empty());
        assert_eq!(vec![body.to_vec()], *recorder.0.lock().unwrap());
        server.shutdown();
    }

    #[test]
    fn derives_the_secret_from_the_application_secret() {
        let mut config = HttpConfig::new();
        config.secret_base = "qwerty".into();
        let broadcaster = HttpBroadcaster::new(Arc::new(Recorder::default()), &config);
        broadcaster.prepare().unwrap();
        let auth = "Bearer 42923a28b760e667fc92f7c6123bb07a282822b329dd2ef48e7aee7830d98485";
        let req = |headers: Vec<(String, String)>| HttpRequest { method: "POST".into(), headers, body: b"{}".to_vec() };
        assert_eq!(201, broadcaster.handle(&req(vec![("authorization".into(), auth.into())])));
        assert_eq!(401, broadcaster.handle(&req(vec![])));
        assert!(!broadcaster.is_fanout());
    }
}
