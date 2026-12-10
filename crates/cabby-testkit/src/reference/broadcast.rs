//! Facade for upstream package `broadcast`.
//!
//! [`MockHandler`] stands in for upstream's `mocks.Handler`: every
//! `HandleBroadcast`/`HandlePubSub` call is recorded with its argument and
//! returns `nil`. On the Go backend handler and broadcasters live in the bridge
//! (`bridge/broadcast.go`). The Rust HTTP broadcaster's requests go through
//! the handler production mounts (`HttpBroadcaster::http_handler`) on Cabby's
//! HTTP server, over a loopback connection.

use std::sync::mpsc::channel;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use cabby_core::broadcast::{self as rs, BroadcastError};
use cabby_server::broadcast::{
    HttpBroadcaster, HttpConfig, LegacyNatsConfig, LegacyRedisBroadcaster, LegacyRedisConfig, RedisBroadcaster,
    RedisConfig,
};
use cabby_server::server::HttpServer;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::msg_shapes::{
    GoNatsConfig, GoRedisConfig, go_config_decode_toml, go_config_new, go_config_to_toml, go_nats, go_redis, go_unit,
};
use crate::{Backend, backend, bridge};

/// A recorded handler call.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct HandlerCall {
    /// `HandleBroadcast` or `HandlePubSub`.
    #[serde(rename = "Kind")]
    pub kind: String,
    #[serde(rename = "Payload")]
    pub payload: String,
}

struct RustHandler {
    calls: Mutex<Vec<HandlerCall>>,
    ready: Condvar,
    /// `HandleBroadcast` fails for payloads containing the text, the given
    /// number of times (`None`: always). Rust arm only.
    failures: Mutex<Vec<(String, Option<usize>)>>,
    /// `HandleBroadcast` fails until then (Rust arm only).
    fail_until: Mutex<Option<std::time::Instant>>,
    /// How long each `HandleBroadcast` takes (Rust arm only).
    delay: Mutex<Duration>,
    inflight: std::sync::atomic::AtomicUsize,
    max_inflight: std::sync::atomic::AtomicUsize,
}

impl RustHandler {
    fn record(&self, kind: &str, json: &[u8]) {
        let payload = String::from_utf8_lossy(json).into_owned();
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).push(HandlerCall { kind: kind.into(), payload });
        self.ready.notify_all();
    }
}

impl rs::Handler for RustHandler {
    fn handle_broadcast(&self, json: &[u8]) -> Result<(), BroadcastError> {
        use std::sync::atomic::Ordering::SeqCst;
        let now = self.inflight.fetch_add(1, SeqCst) + 1;
        self.max_inflight.fetch_max(now, SeqCst);
        let delay = *self.delay.lock().unwrap_or_else(|e| e.into_inner());
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        self.inflight.fetch_sub(1, SeqCst);
        let outage =
            self.fail_until.lock().unwrap_or_else(|e| e.into_inner()).is_some_and(|u| std::time::Instant::now() < u);
        if outage {
            self.record("HandleBroadcastFailed", json);
            return Err(BroadcastError("broker unavailable".into()));
        }
        let text = String::from_utf8_lossy(json);
        let fail = {
            let mut failures = self.failures.lock().unwrap_or_else(|e| e.into_inner());
            failures.iter_mut().any(|(needle, times)| {
                let hit = text.contains(needle.as_str()) && times.is_none_or(|n| n > 0);
                if hit && let Some(n) = times {
                    *n -= 1;
                }
                hit
            })
        };
        if fail {
            self.record("HandleBroadcastFailed", json);
            return Err(BroadcastError("handler failed".into()));
        }
        self.record("HandleBroadcast", json);
        Ok(())
    }

    fn handle_pubsub(&self, json: &[u8]) {
        self.record("HandlePubSub", json);
    }
}

enum HandlerImpl {
    Rust(Arc<RustHandler>),
    Go(i64),
}

pub struct MockHandler {
    inner: HandlerImpl,
}

impl MockHandler {
    pub fn new() -> Self {
        match backend() {
            Backend::Rust => Self {
                inner: HandlerImpl::Rust(Arc::new(RustHandler {
                    calls: Mutex::new(Vec::new()),
                    ready: Condvar::new(),
                    failures: Mutex::new(Vec::new()),
                    fail_until: Mutex::new(None),
                    delay: Mutex::new(Duration::ZERO),
                    inflight: std::sync::atomic::AtomicUsize::new(0),
                    max_inflight: std::sync::atomic::AtomicUsize::new(0),
                })),
            },
            Backend::Go => Self { inner: HandlerImpl::Go(bridge::call("broadcast.NewHandler", json!({}))) },
        }
    }

    fn rust(&self) -> Arc<dyn rs::Handler> {
        let HandlerImpl::Rust(h) = &self.inner else { unreachable!() };
        Arc::clone(h) as Arc<dyn rs::Handler>
    }

    fn go(&self) -> i64 {
        let HandlerImpl::Go(id) = &self.inner else { unreachable!() };
        *id
    }

    /// Makes `HandleBroadcast` fail (recorded as `HandleBroadcastFailed`) for
    /// payloads containing `needle`, `times` times (`None`: always). Cabby's
    /// own broadcaster tests only (Rust arm).
    pub fn fail_broadcasts_containing(&self, needle: &str, times: Option<usize>) {
        let HandlerImpl::Rust(h) = &self.inner else { unimplemented!("not_observable: Rust arm only") };
        h.failures.lock().unwrap_or_else(|e| e.into_inner()).push((needle.to_owned(), times));
    }

    /// Makes every `HandleBroadcast` fail for `d` from now (a broker outage).
    /// Rust arm only.
    pub fn fail_broadcasts_for(&self, d: Duration) {
        let HandlerImpl::Rust(h) = &self.inner else { unimplemented!("not_observable: Rust arm only") };
        *h.fail_until.lock().unwrap_or_else(|e| e.into_inner()) = Some(std::time::Instant::now() + d);
    }

    /// Makes each `HandleBroadcast` take `d`. Rust arm only.
    pub fn delay_broadcasts(&self, d: Duration) {
        let HandlerImpl::Rust(h) = &self.inner else { unimplemented!("not_observable: Rust arm only") };
        *h.delay.lock().unwrap_or_else(|e| e.into_inner()) = d;
    }

    /// The most `HandleBroadcast` calls that ran at the same time. Rust arm only.
    pub fn max_concurrent_broadcasts(&self) -> usize {
        let HandlerImpl::Rust(h) = &self.inner else { unimplemented!("not_observable: Rust arm only") };
        h.max_inflight.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Calls recorded since the last `calls`/`drain`.
    pub fn calls(&self) -> Vec<HandlerCall> {
        match &self.inner {
            HandlerImpl::Rust(h) => std::mem::take(&mut *h.calls.lock().unwrap_or_else(|e| e.into_inner())),
            HandlerImpl::Go(id) => bridge::call("broadcast.HandlerCalls", json!({"Handler": id})),
        }
    }

    /// Upstream `drainBroadcasts`: collects calls until none arrived for `idle`.
    pub fn drain(&self, idle: Duration) -> Vec<HandlerCall> {
        match &self.inner {
            HandlerImpl::Rust(h) => {
                let mut out = Vec::new();
                let mut g = h.calls.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    out.append(&mut g);
                    let (ng, res) =
                        h.ready.wait_timeout_while(g, idle, |c| c.is_empty()).unwrap_or_else(|e| e.into_inner());
                    g = ng;
                    if res.timed_out() && g.is_empty() {
                        return out;
                    }
                }
            }
            HandlerImpl::Go(id) => {
                bridge::call("broadcast.HandlerDrain", json!({"Handler": id, "IdleMs": idle.as_millis() as u64}))
            }
        }
    }
}

impl Default for MockHandler {
    fn default() -> Self {
        Self::new()
    }
}

/// The Rust HTTP broadcaster and the loopback server its endpoint is mounted
/// on (started by the first request).
struct HttpFacade {
    broadcaster: HttpBroadcaster,
    path: String,
    server: OnceLock<Arc<HttpServer>>,
}

impl HttpFacade {
    /// Serves one request through the mounted endpoint, as a client of the
    /// server (`HttpBroadcaster::start` mounts the same handler at the
    /// configured path).
    fn serve(&self, method: &str, headers: &[(&str, &str)], body: &str) -> u16 {
        let server = self.server.get_or_init(|| {
            let server = HttpServer::new("127.0.0.1", "0", None, 0).expect("HTTP server");
            server.setup_handler(&self.path, self.broadcaster.http_handler());
            server.start().expect("HTTP server starts");
            server
        });
        let addr = server.local_addr().expect("bound address");
        crate::raw_http::request(addr, method, &self.path, headers, Some(body.as_bytes())).expect("HTTP request").status
    }
}

impl Drop for HttpFacade {
    fn drop(&mut self) {
        if let Some(server) = self.server.get() {
            server.shutdown();
        }
    }
}

enum BroadcasterImpl {
    Http(Box<HttpFacade>),
    Rust(Box<dyn rs::Broadcaster>),
    Go(i64),
}

/// A `broadcast.Broadcaster`.
pub struct Broadcaster {
    inner: BroadcasterImpl,
}

fn go_new(op: &str, handler: &MockHandler, config: Value) -> Broadcaster {
    Broadcaster { inner: BroadcasterImpl::Go(bridge::call(op, json!({"Handler": handler.go(), "Config": config}))) }
}

impl Broadcaster {
    /// Upstream `NewHTTPBroadcaster(handler, &config, ...)`.
    pub fn http(handler: &MockHandler, config: &HttpConfig) -> Self {
        match backend() {
            Backend::Rust => Self {
                inner: BroadcasterImpl::Http(Box::new(HttpFacade {
                    broadcaster: HttpBroadcaster::new(handler.rust(), config),
                    path: if config.path.is_empty() { "/".to_owned() } else { config.path.clone() },
                    server: OnceLock::new(),
                })),
            },
            Backend::Go => go_new("broadcast.NewHTTPBroadcaster", handler, json!(GoHttpConfig::from(config))),
        }
    }

    /// Upstream `NewRedisBroadcaster(handler, &config, ...)` (Redis Streams).
    pub fn redis(handler: &MockHandler, config: &RedisConfig) -> Self {
        match backend() {
            Backend::Rust => {
                Self { inner: BroadcasterImpl::Rust(Box::new(RedisBroadcaster::new(handler.rust(), config))) }
            }
            Backend::Go => go_new("broadcast.NewRedisBroadcaster", handler, json!(GoRedisStreamConfig::from(config))),
        }
    }

    /// Upstream `NewLegacyRedisBroadcaster(handler, &config, ...)`.
    pub fn legacy_redis(handler: &MockHandler, config: &LegacyRedisConfig) -> Self {
        match backend() {
            Backend::Rust => {
                Self { inner: BroadcasterImpl::Rust(Box::new(LegacyRedisBroadcaster::new(handler.rust(), config))) }
            }
            Backend::Go => {
                go_new("broadcast.NewLegacyRedisBroadcaster", handler, json!(GoLegacyRedisConfig::from(config)))
            }
        }
    }

    /// The Postgres broadcaster (a Cabby addition, D-070: not observable on Go).
    pub fn postgres(
        handler: &MockHandler,
        config: &cabby_server::postgres::PostgresConfig,
        metrics: cabby_server::postgres::Metrics,
    ) -> Result<Self, String> {
        crate::postgres::rust_only();
        Self::postgres_with_timing(handler, config, metrics, Default::default())
    }

    /// [`Broadcaster::postgres`] with the claimer's waits and limits replaced
    /// (`PostgresBroadcaster::with_timing`).
    pub fn postgres_with_timing(
        handler: &MockHandler,
        config: &cabby_server::postgres::PostgresConfig,
        metrics: cabby_server::postgres::Metrics,
        timing: cabby_server::postgres::broadcast::ClaimTiming,
    ) -> Result<Self, String> {
        crate::postgres::rust_only();
        cabby_server::postgres::PostgresBroadcaster::new(handler.rust(), config, metrics)
            .map(|b| Self { inner: BroadcasterImpl::Rust(Box::new(b.with_timing(timing))) })
            .map_err(|e| e.0)
    }

    /// `IsFanout()`.
    pub fn is_fanout(&self) -> bool {
        self.rust().is_fanout()
    }

    fn rust(&self) -> &dyn rs::Broadcaster {
        match &self.inner {
            BroadcasterImpl::Http(h) => &h.broadcaster,
            BroadcasterImpl::Rust(b) => b.as_ref(),
            BroadcasterImpl::Go(_) => unreachable!(),
        }
    }

    /// `Start(done)`; later errors on `done` are not observed by upstream tests.
    pub fn start(&self) -> Result<(), String> {
        match &self.inner {
            BroadcasterImpl::Go(id) => go_unit("broadcast.Start", json!({"Broadcaster": id})),
            _ => {
                let (tx, _rx) = channel();
                self.rust().start(tx).map_err(|e| e.0)
            }
        }
    }

    pub fn shutdown(&self) -> Result<(), String> {
        match &self.inner {
            BroadcasterImpl::Go(id) => go_unit("broadcast.Shutdown", json!({"Broadcaster": id})),
            _ => self.rust().shutdown().map_err(|e| e.0),
        }
    }

    /// HTTP broadcaster only: upstream `Prepare()`.
    pub fn prepare(&self) -> Result<(), String> {
        match &self.inner {
            BroadcasterImpl::Http(h) => h.broadcaster.prepare().map_err(|e| e.0),
            BroadcasterImpl::Go(id) => go_unit("broadcast.HTTPPrepare", json!({"Broadcaster": id})),
            BroadcasterImpl::Rust(_) => panic!("prepare() is only defined for the HTTP broadcaster"),
        }
    }

    /// HTTP broadcaster only: serves one request through `Handler` (upstream
    /// `httptest.NewRecorder()` + `http.HandlerFunc(b.Handler).ServeHTTP`) and
    /// returns the status code. Rust: a request to the mounted endpoint.
    pub fn serve(&self, method: &str, headers: &[(&str, &str)], body: &str) -> u16 {
        match &self.inner {
            BroadcasterImpl::Http(h) => h.serve(method, headers, body),
            BroadcasterImpl::Go(id) => bridge::call(
                "broadcast.HTTPServe",
                json!({"Broadcaster": id, "Method": method, "Headers": headers, "Body": body}),
            ),
            BroadcasterImpl::Rust(_) => panic!("serve() is only defined for the HTTP broadcaster"),
        }
    }
}

// ------------------------------------------------------------- configs ---

#[derive(Serialize, Deserialize)]
struct GoHttpConfig {
    #[serde(rename = "Port")]
    port: i64,
    #[serde(rename = "Path")]
    path: String,
    #[serde(rename = "Secret")]
    secret: String,
    #[serde(rename = "SecretBase")]
    secret_base: String,
    #[serde(rename = "AddCORSHeaders")]
    add_cors_headers: bool,
    #[serde(rename = "CORSHosts")]
    cors_hosts: String,
    #[serde(rename = "MaxBodySize")]
    max_body_size: i64,
}

impl From<&HttpConfig> for GoHttpConfig {
    fn from(c: &HttpConfig) -> Self {
        Self {
            port: c.port,
            path: c.path.clone(),
            secret: c.secret.clone(),
            secret_base: c.secret_base.clone(),
            add_cors_headers: c.add_cors_headers,
            cors_hosts: c.cors_hosts.clone(),
            max_body_size: c.max_body_size,
        }
    }
}

impl From<GoHttpConfig> for HttpConfig {
    fn from(g: GoHttpConfig) -> Self {
        HttpConfig {
            port: g.port,
            // Cabby only (D-211): Go has no such setting.
            host: String::new(),
            path: g.path,
            secret: g.secret,
            secret_base: g.secret_base,
            add_cors_headers: g.add_cors_headers,
            cors_hosts: g.cors_hosts,
            max_body_size: g.max_body_size,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct GoRedisStreamConfig {
    #[serde(rename = "Stream")]
    stream: String,
    #[serde(rename = "Group")]
    group: String,
    #[serde(rename = "StreamReadBlockMilliseconds")]
    stream_read_block_milliseconds: i64,
    #[serde(rename = "Redis")]
    redis: Option<GoRedisConfig>,
}

impl From<&RedisConfig> for GoRedisStreamConfig {
    fn from(c: &RedisConfig) -> Self {
        Self {
            stream: c.stream.clone(),
            group: c.group.clone(),
            stream_read_block_milliseconds: c.stream_read_block_milliseconds,
            redis: go_redis(&c.redis),
        }
    }
}

impl From<GoRedisStreamConfig> for RedisConfig {
    fn from(g: GoRedisStreamConfig) -> Self {
        RedisConfig {
            stream: g.stream,
            group: g.group,
            stream_read_block_milliseconds: g.stream_read_block_milliseconds,
            redis: g.redis.map(Into::into),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct GoLegacyRedisConfig {
    #[serde(rename = "Channel")]
    channel: String,
    #[serde(rename = "Redis")]
    redis: Option<GoRedisConfig>,
}

impl From<&LegacyRedisConfig> for GoLegacyRedisConfig {
    fn from(c: &LegacyRedisConfig) -> Self {
        Self { channel: c.channel.clone(), redis: go_redis(&c.redis) }
    }
}

impl From<GoLegacyRedisConfig> for LegacyRedisConfig {
    fn from(g: GoLegacyRedisConfig) -> Self {
        LegacyRedisConfig { channel: g.channel, redis: g.redis.map(Into::into) }
    }
}

#[derive(Serialize, Deserialize)]
struct GoLegacyNatsConfig {
    #[serde(rename = "Channel")]
    channel: String,
    #[serde(rename = "NATS")]
    nats: Option<GoNatsConfig>,
}

impl From<&LegacyNatsConfig> for GoLegacyNatsConfig {
    fn from(c: &LegacyNatsConfig) -> Self {
        Self { channel: c.channel.clone(), nats: go_nats(&c.nats) }
    }
}

impl From<GoLegacyNatsConfig> for LegacyNatsConfig {
    fn from(g: GoLegacyNatsConfig) -> Self {
        LegacyNatsConfig { channel: g.channel, nats: g.nats.map(Into::into) }
    }
}

/// `new_x_config()`, `x_config_to_toml(&c)` and `x_config_decode_toml(c, toml)`
/// (= `toml.Decode(toml, &c)`) for one config type.
macro_rules! config_facade {
    ($new:ident, $to_toml:ident, $decode:ident, $ty:ty, $go:ty, $prefix:literal) => {
        pub fn $new() -> $ty {
            match backend() {
                Backend::Rust => <$ty>::new(),
                Backend::Go => go_config_new::<$go>($prefix).into(),
            }
        }

        pub fn $to_toml(c: &$ty) -> String {
            match backend() {
                Backend::Rust => c.to_toml(),
                Backend::Go => go_config_to_toml($prefix, &<$go>::from(c)),
            }
        }

        pub fn $decode(mut c: $ty, toml: &str) -> Result<$ty, String> {
            match backend() {
                Backend::Rust => c.decode_toml(toml).map(|()| c).map_err(|e| e.0),
                Backend::Go => go_config_decode_toml($prefix, &<$go>::from(&c), toml).map(Into::into),
            }
        }
    };
}

config_facade!(
    new_http_config,
    http_config_to_toml,
    http_config_decode_toml,
    HttpConfig,
    GoHttpConfig,
    "broadcast.HTTPConfig"
);
config_facade!(
    new_redis_config,
    redis_config_to_toml,
    redis_config_decode_toml,
    RedisConfig,
    GoRedisStreamConfig,
    "broadcast.RedisConfig"
);
config_facade!(
    new_legacy_redis_config,
    legacy_redis_config_to_toml,
    legacy_redis_config_decode_toml,
    LegacyRedisConfig,
    GoLegacyRedisConfig,
    "broadcast.LegacyRedisConfig"
);
config_facade!(
    new_legacy_nats_config,
    legacy_nats_config_to_toml,
    legacy_nats_config_decode_toml,
    LegacyNatsConfig,
    GoLegacyNatsConfig,
    "broadcast.LegacyNATSConfig"
);
