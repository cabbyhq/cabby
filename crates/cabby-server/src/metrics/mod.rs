//! Server metrics (upstream package `metrics`): counters and gauges, interval
//! rotation, log/StatsD writers and the Prometheus endpoint.
//!
//! The registry is copy-on-write: registering a metric publishes a new name map
//! (rare, at startup), while lookups by name on the hot path read the current
//! map without taking a lock ([`arc_swap`]). Counters and gauges are plain
//! atomics.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::Duration;

use arc_swap::ArcSwap;
use cabby_core::common::StringMap;
use cabby_core::logger::{Attr, Level, LogValue};
use cabby_core::utils::go_duration;
use tokio_util::sync::CancellationToken;

mod config;
mod counter;
mod custom_printer;
mod gauge;
mod printer;
mod prometheus;
mod statsd;

pub use config::{Config, StatsdConfig};
pub use counter::{Counter, LabeledCounter};
pub use custom_printer::RubyPrinter;
pub use gauge::Gauge;
pub use printer::BasePrinter;
#[cfg(test)]
pub(crate) use printer::written_warnings;
pub use printer::{LogFormat, discard_logs, format_tint, init_logger, install_logger, log_enabled, set_log_attrs};
pub(crate) use printer::{log, log_settings};
pub use statsd::StatsdWriter;

/// Default rotation interval (seconds).
pub const DEFAULT_ROTATE_INTERVAL: u64 = 15;
/// The connection cap of a dedicated metrics server when `server.max_conn` is
/// 0 (D-067).
pub const DEDICATED_MAX_CONN: usize = 1024;
/// How long a dedicated metrics server keeps an idle keep-alive connection
/// open (D-067).
pub const DEDICATED_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Prefix of every Prometheus metric name (the default metrics namespace).
pub const PROMETHEUS_NAMESPACE: &str = "anycable_go";
/// The other metrics namespace, `--metrics_namespace=cabby` (D-133).
pub const CABBY_NAMESPACE: &str = "cabby";
/// The main HTTP server's default bind host (upstream `server.Host`).
pub const DEFAULT_SERVER_HOST: &str = "localhost";

/// Error reported by metrics writers and the metrics server.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct MetricsError(pub String);

/// A periodic metrics writer (upstream `IntervalWriter`). [`Metrics::run`]
/// calls `run` once on a thread of its own, then `write` every interval on the
/// metrics task, which runs on the server's runtime: `write` must not block.
pub trait IntervalWriter: Send + Sync {
    /// Called once before the rotation loop with the interval in seconds.
    fn run(&self, interval: u64) -> Result<(), MetricsError>;
    fn stop(&self);
    fn write(&self, metrics: &Metrics) -> Result<(), MetricsError>;
}

/// What a writer's `run` starts and its `stop` ends (the handle of the
/// writer's thread). Both take one lock, so a `stop` that comes before or while
/// `run` starts the writer is not lost: once stopped, nothing starts.
/// [`Metrics::shutdown`] stops the writers while [`Metrics::run`] may still be
/// starting them, each on a thread of its own.
#[derive(Debug)]
pub(crate) struct Lifecycle<T>(Mutex<Stage<T>>);

#[derive(Debug)]
enum Stage<T> {
    Idle,
    Running(T),
    Stopped,
}

impl<T> Default for Lifecycle<T> {
    fn default() -> Self {
        Self(Mutex::new(Stage::Idle))
    }
}

impl<T> Lifecycle<T> {
    /// Running `value` already (tests build writers around a channel).
    #[cfg(test)]
    pub(crate) fn running(value: T) -> Self {
        Self(Mutex::new(Stage::Running(value)))
    }

    fn lock(&self) -> MutexGuard<'_, Stage<T>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Calls `start` and keeps what it returns as running, unless the writer
    /// was stopped: then `start` is not called, and this returns `Ok(false)`.
    pub(crate) fn start(&self, start: impl FnOnce() -> Result<T, MetricsError>) -> Result<bool, MetricsError> {
        let mut stage = self.lock();
        if matches!(*stage, Stage::Stopped) {
            return Ok(false);
        }
        *stage = Stage::Running(start()?);
        Ok(true)
    }

    /// Stops for good and returns what was running.
    pub(crate) fn stop(&self) -> Option<T> {
        match std::mem::replace(&mut *self.lock(), Stage::Stopped) {
            Stage::Running(value) => Some(value),
            Stage::Idle | Stage::Stopped => None,
        }
    }

    /// `f` of what is running, under the lock; `None` unless running.
    pub(crate) fn with<R>(&self, f: impl FnOnce(&T) -> R) -> Option<R> {
        match &*self.lock() {
            Stage::Running(value) => Some(f(value)),
            Stage::Idle | Stage::Stopped => None,
        }
    }
}

/// What the rest of the server reports to (upstream `Instrumenter`).
pub trait Instrumenter: Send + Sync {
    fn counter_increment(&self, name: &str);
    fn counter_add(&self, name: &str, value: u64);
    fn gauge_increment(&self, name: &str);
    fn gauge_decrement(&self, name: &str);
    fn gauge_set(&self, name: &str, value: u64);
    fn register_counter(&self, name: &str, desc: &str);
    fn register_gauge(&self, name: &str, desc: &str);
    /// Registers a counter with the label `label` and one series for each of
    /// `values`, all at 0; no other series is ever added.
    fn register_labeled_counter(&self, name: &str, desc: &str, label: &'static str, values: &'static [&'static str]);
    /// Adds one to the series `value` of the labeled counter `name`; a value
    /// that was not registered is ignored.
    fn labeled_counter_increment(&self, name: &str, value: &str);
    /// Direct handle to a registered counter for lookup-free hot-path updates.
    fn counter_handle(&self, _name: &str) -> Option<Arc<Counter>> {
        None
    }
}

/// Discards everything (upstream `NoopMetrics`).
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopMetrics;

impl Instrumenter for NoopMetrics {
    fn counter_increment(&self, _name: &str) {}
    fn counter_add(&self, _name: &str, _value: u64) {}
    fn gauge_increment(&self, _name: &str) {}
    fn gauge_decrement(&self, _name: &str) {}
    fn gauge_set(&self, _name: &str, _value: u64) {}
    fn register_counter(&self, _name: &str, _desc: &str) {}
    fn register_gauge(&self, _name: &str, _desc: &str) {}
    fn register_labeled_counter(&self, _: &str, _: &str, _: &'static str, _: &'static [&'static str]) {}
    fn labeled_counter_increment(&self, _name: &str, _value: &str) {}
}

/// A counter that a path running on every message updates: looked up in its
/// [`Instrumenter`] once, or by name each time when that has no
/// [handle](Instrumenter::counter_handle) for it.
#[derive(Clone)]
pub(crate) enum CounterHandle {
    Direct(Arc<Counter>),
    Named(Arc<dyn Instrumenter>, &'static str),
}

impl CounterHandle {
    /// The counter `name`, registered already, of `metrics`.
    pub(crate) fn new(metrics: &Arc<dyn Instrumenter>, name: &'static str) -> Self {
        metrics.counter_handle(name).map_or_else(|| Self::Named(Arc::clone(metrics), name), Self::Direct)
    }

    #[inline]
    pub(crate) fn inc(&self) {
        match self {
            Self::Direct(counter) => counter.count(1),
            Self::Named(metrics, name) => metrics.counter_increment(name),
        }
    }

    #[inline]
    pub(crate) fn add(&self, n: u64) {
        match self {
            Self::Direct(counter) => counter.count(n),
            Self::Named(metrics, name) => metrics.counter_add(name, n),
        }
    }
}

/// Upstream `NewCustomPrinter`: the mruby log formatter.
fn new_custom_printer(path: &str) -> Result<Arc<dyn IntervalWriter>, MetricsError> {
    Ok(Arc::new(RubyPrinter::new(path)?))
}

/// Where the Prometheus endpoint is served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpEndpoint {
    /// Request path (`metrics.http_path`).
    pub path: String,
    pub port: i64,
    /// `Some(host)`: a dedicated server bound to `host:port`, run by
    /// [`Metrics::run`]. `None`: mounted on the main server for `port`
    /// (upstream `server.ForPort`), which the server owner does with
    /// [`Metrics::prometheus_handler`].
    pub dedicated_host: Option<String>,
}

impl HttpEndpoint {
    /// Where `config` serves the Prometheus endpoint, with the main server
    /// bound to `server_host`; `None` when it serves none.
    pub fn for_config(config: &Config, server_host: &str) -> Option<Self> {
        config.http_enabled().then(|| {
            let dedicated = !config.host.is_empty() && config.host != server_host;
            Self {
                path: config.http.clone(),
                port: config.port,
                dedicated_host: dedicated.then(|| config.host.clone()),
            }
        })
    }
}

type Registry<T> = ArcSwap<HashMap<String, Arc<T>>>;

/// What the Prometheus endpoint reads (shared with the dedicated server task).
pub(crate) struct Shared {
    pub(crate) counters: Registry<Counter>,
    pub(crate) labeled: Registry<LabeledCounter>,
    pub(crate) gauges: Registry<Gauge>,
    pub(crate) tags: RwLock<Option<StringMap>>,
    /// The prefix of the Prometheus names (D-133).
    namespace: &'static str,
}

impl Shared {
    pub(crate) fn prometheus(&self) -> String {
        let tags = self.tags.read().unwrap_or_else(|e| e.into_inner());
        prometheus::render(
            self.namespace,
            &self.counters.load(),
            &self.labeled.load(),
            &self.gauges.load(),
            tags.as_ref(),
        )
    }
}

/// The namespace `metrics.namespace` names (D-133); empty is the default.
pub(crate) fn namespace(name: &str) -> Result<&'static str, MetricsError> {
    if name.is_empty() {
        return Ok(PROMETHEUS_NAMESPACE);
    }
    [PROMETHEUS_NAMESPACE, CABBY_NAMESPACE].into_iter().find(|ns| *ns == name).ok_or_else(|| {
        MetricsError(format!("unknown metrics namespace {name:?}: use {PROMETHEUS_NAMESPACE} or {CABBY_NAMESPACE}"))
    })
}

/// The metrics registry (upstream `Metrics`).
pub struct Metrics {
    shared: Arc<Shared>,
    /// Serializes registrations (copy-on-write of the maps) and rotation.
    registering: Mutex<()>,
    writers: Mutex<Vec<Arc<dyn IntervalWriter>>>,
    rotate_interval: Duration,
    http: Option<HttpEndpoint>,
    shutdown: CancellationToken,
    closed: Mutex<bool>,
    /// The dedicated server's bound address, once listening.
    server_addr: Mutex<Option<SocketAddr>>,
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Metrics").finish_non_exhaustive()
    }
}

fn sorted<T>(map: &HashMap<String, Arc<T>>) -> Vec<&Arc<T>> {
    let mut items: Vec<(&String, &Arc<T>)> = map.iter().collect();
    items.sort_unstable_by(|a, b| a.0.cmp(b.0));
    items.into_iter().map(|(_, v)| v).collect()
}

impl Metrics {
    pub(crate) fn register_pusher_webhooks(&self) {
        self.register_counter("pusher_webhook_sent_total", "Pusher webhook batches delivered");
        self.register_counter("pusher_webhook_failed_total", "Pusher webhook batches that failed delivery");
        self.register_counter("pusher_webhook_dropped_total", "Pusher webhook events dropped before delivery");
    }

    /// Upstream `NewMetrics(writers, rotateIntervalSeconds)`.
    pub fn new(writers: Vec<Arc<dyn IntervalWriter>>, rotate_interval_seconds: u64) -> Self {
        Self::in_namespace(writers, rotate_interval_seconds, PROMETHEUS_NAMESPACE)
    }

    fn in_namespace(
        writers: Vec<Arc<dyn IntervalWriter>>,
        rotate_interval_seconds: u64,
        namespace: &'static str,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                counters: ArcSwap::from_pointee(HashMap::new()),
                labeled: ArcSwap::from_pointee(HashMap::new()),
                gauges: ArcSwap::from_pointee(HashMap::new()),
                tags: RwLock::new(None),
                namespace,
            }),
            registering: Mutex::new(()),
            writers: Mutex::new(writers),
            rotate_interval: Duration::from_secs(rotate_interval_seconds),
            http: None,
            shutdown: CancellationToken::new(),
            closed: Mutex::new(false),
            server_addr: Mutex::new(None),
        }
    }

    /// Upstream `NewFromConfig`: log printer, tags and the Prometheus HTTP server
    /// (dedicated when `config.host` differs from the main server host).
    pub fn from_config(config: &Config) -> Result<Self, MetricsError> {
        Self::from_config_with_server_host(config, DEFAULT_SERVER_HOST)
    }

    /// [`Metrics::from_config`] with the main server's bind host (upstream
    /// `server.Host`, set from `server.host` by the CLI).
    pub fn from_config_with_server_host(config: &Config, server_host: &str) -> Result<Self, MetricsError> {
        let namespace = namespace(&config.namespace)?;
        let mut writers: Vec<Arc<dyn IntervalWriter>> = Vec::new();
        if config.log_enabled() {
            if config.log_formatter_enabled() {
                writers.push(new_custom_printer(&config.log_formatter)?);
            } else {
                writers.push(Arc::new(BasePrinter::new(config.log_filter.clone())));
            }
        }

        let rotate = u64::try_from(config.rotate_interval).unwrap_or(0);
        let mut instance = Self::in_namespace(writers, rotate, namespace);
        if let Some(tags) = &config.tags {
            instance.default_tags(tags.clone());
        }
        instance.http = HttpEndpoint::for_config(config, server_host);
        Ok(instance)
    }

    /// The Prometheus endpoint, when enabled.
    pub fn http_endpoint(&self) -> Option<&HttpEndpoint> {
        self.http.as_ref()
    }

    /// The dedicated metrics server's address once it listens.
    pub fn server_addr(&self) -> Option<SocketAddr> {
        *self.server_addr.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn default_tags(&self, tags: StringMap) {
        *self.shared.tags.write().unwrap_or_else(|e| e.into_inner()) = Some(tags);
    }

    pub fn register_writer(&self, writer: Arc<dyn IntervalWriter>) {
        self.writers.lock().unwrap_or_else(|e| e.into_inner()).push(writer);
    }

    /// The dedicated metrics server, not started yet: an `HttpServer` (its
    /// header timeout, header limits and accept backoff) with the server's TLS
    /// settings, as upstream (`server.SSL`), `server.max_conn` connections or
    /// [`DEDICATED_MAX_CONN`] when that is 0, and a [`DEDICATED_IDLE_TIMEOUT`]
    /// for keep-alive connections (D-067).
    fn dedicated_server(
        &self,
        host: &str,
        port: i64,
        path: &str,
        defaults: &crate::server::ServerDefaults,
    ) -> Result<Arc<crate::server::HttpServer>, MetricsError> {
        let max_conn = if defaults.max_conn == 0 { DEDICATED_MAX_CONN } else { defaults.max_conn };
        let server = crate::server::HttpServer::new(host, &port.to_string(), defaults.ssl.as_ref(), max_conn)
            .map_err(|e| MetricsError(format!("metrics HTTP server at {host}:{port} stopped: {e}")))?;
        // Its own timeout, whatever the other listeners' setting.
        server.set_idle_timeout(DEDICATED_IDLE_TIMEOUT);
        let shared = Arc::clone(&self.shared);
        server.setup_handler(path, move |_req: crate::server::Request| {
            let shared = Arc::clone(&shared);
            async move {
                let resp = prometheus::response(shared.prometheus());
                let (parts, body) = resp.into_parts();
                http::Response::from_parts(parts, crate::server::full(body))
            }
        });
        Ok(server)
    }

    /// Starts the metrics server (if any) and the writers, then rotates every
    /// interval until [`Metrics::shutdown`]. Returns when shut down, when the
    /// dedicated server fails, or with the first writer's `run` error. Each
    /// writer's `run` is called off the runtime (`start_writer`), so a slow
    /// start holds no runtime worker; shutting down meanwhile returns at once.
    pub async fn run(&self) -> Result<(), MetricsError> {
        let mut has_server = false;
        if let Some(HttpEndpoint { path, port, dedicated_host: Some(host) }) = &self.http {
            has_server = true;
            let server = self.dedicated_server(host, *port, path, &crate::server::current_defaults())?;
            server.start().map_err(|e| MetricsError(format!("metrics HTTP server at {host}:{port} stopped: {e}")))?;
            let addr = server.local_addr();
            *self.server_addr.lock().unwrap_or_else(|e| e.into_inner()) = addr;
            let shown = addr.map_or_else(|| format!("{host}:{port}"), |a| a.to_string());
            printer::log(
                Level::Info,
                &format!("Serve metrics at {shown}{path}"),
                &[Attr::new("context", LogValue::String("metrics".into()))],
            );
            let shutdown = self.shutdown.clone();
            tokio::spawn(async move {
                shutdown.cancelled().await;
                server.shutdown();
            });
        }

        let writers: Vec<Arc<dyn IntervalWriter>> = self.writers.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if writers.is_empty() {
            printer::log(
                Level::Debug,
                "no metrics writers, disabling metrics rotation",
                &[Attr::new("context", LogValue::String("metrics".into()))],
            );
            if has_server {
                // No rotation to drive; keep running until shut down.
                self.shutdown.cancelled().await;
            }
            return Ok(());
        }

        let interval = if self.rotate_interval.is_zero() {
            Duration::from_secs(DEFAULT_ROTATE_INTERVAL)
        } else {
            self.rotate_interval
        };

        for writer in &writers {
            tokio::select! {
                () = self.shutdown.cancelled() => return Ok(()),
                started = start_writer(Arc::clone(writer), interval.as_secs()) => started?,
            }
        }

        loop {
            tokio::select! {
                () = self.shutdown.cancelled() => return Ok(()),
                () = tokio::time::sleep(interval) => {
                    if cabby_core::logger::enabled(Level::Debug) {
                        printer::log(
                            Level::Debug,
                            "rotate metrics",
                            &[
                                Attr::new("context", LogValue::String("metrics".into())),
                                Attr::new("interval", LogValue::String(go_duration(interval))),
                            ],
                        );
                    }
                    self.rotate();
                    for writer in &writers {
                        if let Err(e) = writer.write(self) {
                            printer::log(
                                Level::Error,
                                "metrics writer failed to write",
                                &[
                                    Attr::new("context", LogValue::String("metrics".into())),
                                    Attr::new("error", LogValue::String(e.0)),
                                ],
                            );
                        }
                    }
                }
            }
        }
    }

    pub async fn shutdown(&self) -> Result<(), MetricsError> {
        {
            let mut closed = self.closed.lock().unwrap_or_else(|e| e.into_inner());
            if *closed {
                return Ok(());
            }
            *closed = true;
        }
        self.shutdown.cancel();
        let writers: Vec<Arc<dyn IntervalWriter>> = self.writers.lock().unwrap_or_else(|e| e.into_inner()).clone();
        for writer in writers {
            writer.stop();
        }
        Ok(())
    }

    pub fn counter(&self, name: &str) -> Option<Arc<Counter>> {
        self.shared.counters.load().get(name).cloned()
    }

    pub fn labeled_counter(&self, name: &str) -> Option<Arc<LabeledCounter>> {
        self.shared.labeled.load().get(name).cloned()
    }

    pub fn gauge(&self, name: &str) -> Option<Arc<Gauge>> {
        self.shared.gauges.load().get(name).cloned()
    }

    /// Visits the counters in name order.
    pub fn each_counter(&self, f: &mut dyn FnMut(&Counter)) {
        let counters = self.shared.counters.load();
        for c in sorted(&counters) {
            f(c);
        }
    }

    /// Visits the labeled counters in name order.
    pub fn each_labeled_counter(&self, f: &mut dyn FnMut(&LabeledCounter)) {
        let labeled = self.shared.labeled.load();
        for c in sorted(&labeled) {
            f(c);
        }
    }

    /// Visits the gauges in name order.
    pub fn each_gauge(&self, f: &mut dyn FnMut(&Gauge)) {
        let gauges = self.shared.gauges.load();
        for g in sorted(&gauges) {
            f(g);
        }
    }

    /// Counter interval values and gauge values by name; the series of a
    /// labeled counter are named `<name>.<value>`.
    pub fn interval_snapshot(&self) -> HashMap<String, u64> {
        let counters = self.shared.counters.load();
        let labeled = self.shared.labeled.load();
        let gauges = self.shared.gauges.load();
        let series: usize = labeled.values().map(|c| c.series().count()).sum();
        let mut snapshot = HashMap::with_capacity(counters.len() + series + gauges.len());
        for (name, c) in counters.iter() {
            snapshot.insert(name.clone(), c.interval_value());
        }
        for (name, c) in labeled.iter() {
            for (value, s) in c.series() {
                snapshot.insert(format!("{name}.{value}"), s.interval_value());
            }
        }
        for (name, g) in gauges.iter() {
            snapshot.insert(name.clone(), g.value());
        }
        snapshot
    }

    /// Updates every counter's interval delta (upstream unexported `rotate`).
    pub fn rotate(&self) {
        // Rotation and registration are serialized, as upstream (one lock).
        let _guard = self.registering();
        for c in self.shared.counters.load().values() {
            c.update_delta();
        }
        for c in self.shared.labeled.load().values() {
            c.update_delta();
        }
    }

    /// Prometheus text exposition of all counters and gauges.
    pub fn prometheus(&self) -> String {
        self.shared.prometheus()
    }

    /// The Prometheus HTTP endpoint handler.
    pub fn prometheus_handler(&self, _request: &http::Request<()>) -> http::Response<String> {
        prometheus::response(self.prometheus())
    }

    fn registering(&self) -> MutexGuard<'_, ()> {
        self.registering.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn register<T>(&self, registry: &Registry<T>, name: &str, metric: T) {
        let _guard = self.registering();
        publish(registry, name, metric);
    }
}

/// Puts `metric` in the registry, whose [`Metrics::registering`] lock the
/// caller holds. It replaces one of the same name, as upstream.
fn publish<T>(registry: &Registry<T>, name: &str, metric: T) {
    let mut next = HashMap::clone(&registry.load());
    next.insert(name.to_owned(), Arc::new(metric));
    registry.store(Arc::new(next));
}

impl Instrumenter for Metrics {
    #[inline]
    fn counter_increment(&self, name: &str) {
        if let Some(c) = self.shared.counters.load().get(name) {
            c.count(1);
        }
    }
    #[inline]
    fn counter_add(&self, name: &str, value: u64) {
        if let Some(c) = self.shared.counters.load().get(name) {
            c.count(value);
        }
    }
    #[inline]
    fn gauge_increment(&self, name: &str) {
        if let Some(g) = self.shared.gauges.load().get(name) {
            g.inc();
        }
    }
    #[inline]
    fn gauge_decrement(&self, name: &str) {
        if let Some(g) = self.shared.gauges.load().get(name) {
            g.dec();
        }
    }
    #[inline]
    fn gauge_set(&self, name: &str, value: u64) {
        if let Some(g) = self.shared.gauges.load().get(name) {
            g.set64(value);
        }
    }
    fn register_counter(&self, name: &str, desc: &str) {
        let _guard = self.registering();
        match self.counter(name) {
            // From 0, as if replaced, but it stays the counter of that name:
            // who has a handle to it still counts in what is exposed.
            Some(counter) => counter.restart(desc),
            None => publish(&self.shared.counters, name, Counter::new(name, desc)),
        }
    }
    fn register_gauge(&self, name: &str, desc: &str) {
        self.register(&self.shared.gauges, name, Gauge::new(name, desc));
    }
    fn register_labeled_counter(&self, name: &str, desc: &str, label: &'static str, values: &'static [&'static str]) {
        self.register(&self.shared.labeled, name, LabeledCounter::new(name, desc, label, values));
    }
    fn labeled_counter_increment(&self, name: &str, value: &str) {
        if let Some(c) = self.shared.labeled.load().get(name).and_then(|c| c.get(value)) {
            c.count(1);
        }
    }
    fn counter_handle(&self, name: &str) -> Option<Arc<Counter>> {
        self.counter(name)
    }
}

/// Calls the writer's `run` on a thread of its own and waits for it without
/// holding a runtime worker: starting a writer may take long (the mruby
/// formatter runs its script's top-level code), as upstream, where only the
/// metrics goroutine waits. The thread has the runtime's context. A `run` that
/// never returns keeps its thread, but not the server or its shutdown: unlike
/// `spawn_blocking`, nothing waits for the thread when the runtime is dropped.
async fn start_writer(writer: Arc<dyn IntervalWriter>, interval: u64) -> Result<(), MetricsError> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let runtime = tokio::runtime::Handle::current();
    std::thread::Builder::new()
        .name("metrics-writer".into())
        .spawn(move || {
            let _guard = runtime.enter();
            let _ = tx.send(writer.run(interval));
        })
        .map_err(|e| MetricsError(format!("starting a metrics writer: {e}")))?;
    rx.await.unwrap_or_else(|_| Err(MetricsError("a metrics writer stopped while starting".into())))
}

/// A runtime like the server's with one worker, and a heartbeat on it: tests
/// that a metrics writer never blocks a runtime worker.
#[cfg(test)]
pub(crate) mod worker_tests {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    /// The longest pause between two heartbeats that counts as a live worker.
    pub(crate) const MAX_GAP: Duration = Duration::from_millis(250);

    /// A multi-thread runtime with a single worker (the server's on a one-CPU host).
    pub(crate) fn one_worker() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().expect("runtime")
    }

    /// A task on `rt` that reports a beat every 10 ms until the receiver is dropped.
    pub(crate) fn heartbeat(rt: &tokio::runtime::Runtime) -> mpsc::Receiver<Instant> {
        let (tx, rx) = mpsc::channel();
        rt.spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(10));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if tx.send(Instant::now()).is_err() {
                    return;
                }
            }
        });
        rx
    }

    /// Discards the beats so far, then requires `n` more, each within
    /// [`MAX_GAP`] of the previous one.
    pub(crate) fn assert_beats(beats: &mpsc::Receiver<Instant>, n: usize) {
        while beats.try_recv().is_ok() {}
        let mut last = Instant::now();
        for i in 0..n {
            let beat = beats.recv_timeout(MAX_GAP).unwrap_or_else(|_| {
                panic!("heartbeat {i} of {n} missing: the runtime worker is blocked for over {MAX_GAP:?}")
            });
            assert!(beat.duration_since(last) < MAX_GAP, "heartbeat {i} came {:?} late", beat.duration_since(last));
            last = beat;
        }
    }
}

#[cfg(test)]
mod dedicated_server_tests {
    use std::io::Write as _;

    use super::*;
    use crate::server::tests::support::{connect, read_response, start};
    use crate::server::{ServerDefaults, SslConfig};

    fn get(addr: SocketAddr, path: &str) -> crate::server::tests::support::RawResponse {
        let mut stream = connect(addr);
        write!(stream, "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").unwrap();
        read_response(&mut stream)
    }

    /// Pins D-067: the dedicated listener serves the exposition at its path and
    /// 404 elsewhere, and holds at most 1024 connections when `server.max_conn`
    /// is 0, `server.max_conn` otherwise, closing idle keep-alive connections.
    #[test]
    fn deviation_d067_the_dedicated_metrics_server() {
        let metrics = Metrics::new(Vec::new(), 0);
        metrics.register_counter("clients_total", "Total clients");
        metrics.counter_add("clients_total", 3);

        let server = metrics.dedicated_server("127.0.0.1", 0, "/metrics", &ServerDefaults::default()).unwrap();
        assert_eq!(DEDICATED_MAX_CONN, server.max_conn());
        assert_eq!(1024, server.max_conn());
        assert_eq!(Some(DEDICATED_IDLE_TIMEOUT), server.idle_timeout());
        assert_eq!("http://127.0.0.1:0", server.address());
        let addr = start(&server);

        let ok = get(addr, "/metrics");
        assert_eq!(200, ok.status);
        assert_eq!(Some("text/plain; charset=utf-8"), ok.header("content-type"));
        let body = String::from_utf8(ok.body).unwrap();
        assert!(body.contains("anycable_go_clients_total"), "{body}");
        for path in ["/", "/metrics/x", "/health", "/other"] {
            assert_eq!(404, get(addr, path).status, "{path}");
        }
        server.shutdown();

        let limited = ServerDefaults { max_conn: 7, ..ServerDefaults::default() };
        let server = metrics.dedicated_server("127.0.0.1", 0, "/metrics", &limited).unwrap();
        assert_eq!(7, server.max_conn());

        // The other listeners' idle timeout does not apply.
        for idle_timeout in [None, Some(Duration::from_secs(5))] {
            let defaults = ServerDefaults { idle_timeout, ..ServerDefaults::default() };
            let server = metrics.dedicated_server("127.0.0.1", 0, "/metrics", &defaults).unwrap();
            assert_eq!(Some(DEDICATED_IDLE_TIMEOUT), server.idle_timeout());
        }
    }

    /// D-150 on the dedicated metrics server.
    #[test]
    fn deviation_d150_a_large_head_closes_the_connection_on_the_dedicated_server() {
        let metrics = Metrics::new(Vec::new(), 0);
        let server = metrics.dedicated_server("127.0.0.1", 0, "/metrics", &ServerDefaults::default()).unwrap();
        let addr = start(&server);
        crate::server::tests::support::assert_closes_after_a_large_head(addr, "GET /metrics HTTP/1.1\r\nHost: x", 200);
        server.shutdown();
    }

    /// TCP keep-alive on the dedicated metrics server's accepted sockets.
    #[test]
    fn the_dedicated_metrics_server_sets_tcp_keep_alive() {
        let metrics = Metrics::new(Vec::new(), 0);
        let server = metrics.dedicated_server("127.0.0.1", 0, "/metrics", &ServerDefaults::default()).unwrap();
        start(&server);
        crate::server::tests::support::assert_accepted_sockets_keep_alive(&server);
        server.shutdown();
    }

    /// Pins D-133: with the `cabby` namespace, Prometheus names start with
    /// `cabby_`; the default namespace (also when empty, as in a
    /// `MetricsConfig::default()`) keeps `anycable_go_`. Another namespace is
    /// refused.
    #[test]
    fn deviation_d133_the_namespace_names_prometheus_metrics() {
        let cases = [
            ("anycable_go", "anycable_go_clients_total"),
            ("", "anycable_go_clients_total"),
            ("cabby", "cabby_clients_total"),
        ];
        for (namespace, name) in cases {
            let config = Config { namespace: namespace.to_owned(), ..Config::new() };
            let metrics = Metrics::from_config(&config).unwrap();
            metrics.register_counter("clients_total", "Total clients");
            metrics.counter_add("clients_total", 3);
            let body = metrics.prometheus();
            assert_eq!(
                format!("\n# HELP {name} Total clients\n# TYPE {name} counter\n{name} 3\n"),
                body,
                "{namespace}"
            );
        }
        let config = Config { namespace: "other".to_owned(), ..Config::new() };
        assert_eq!(
            "unknown metrics namespace \"other\": use anycable_go or cabby",
            Metrics::from_config(&config).unwrap_err().0
        );
    }

    /// The dedicated listener uses the server's TLS settings, as upstream.
    #[test]
    fn the_dedicated_metrics_server_uses_the_server_tls_settings() {
        let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
        let ssl = SslConfig { cert_path: format!("{fixtures}/server.crt"), key_path: format!("{fixtures}/server.key") };
        let defaults = ServerDefaults { ssl: Some(ssl), ..ServerDefaults::default() };
        let metrics = Metrics::new(Vec::new(), 0);

        let server = metrics.dedicated_server("127.0.0.1", 0, "/metrics", &defaults).unwrap();

        assert_eq!("https://127.0.0.1:0", server.address());
    }
}

#[cfg(test)]
mod labeled_counter_tests {
    use super::*;

    const VALUES: &[&str] = &["origin", "no_pong"];

    fn metrics() -> Metrics {
        let m = Metrics::new(Vec::new(), 0);
        m.register_labeled_counter("disconnects_total", "Disconnects", "reason", VALUES);
        m
    }

    /// Pins D-199: a labeled counter has one sample per registered value,
    /// all from the start; a value that was not registered adds no series.
    #[test]
    fn deviation_d199_every_series_is_exposed_from_the_start() {
        let m = metrics();
        let empty = "\n# HELP anycable_go_disconnects_total Disconnects\n# TYPE anycable_go_disconnects_total counter\n\
                     anycable_go_disconnects_total{reason=\"origin\"} 0\n\
                     anycable_go_disconnects_total{reason=\"no_pong\"} 0\n";
        assert_eq!(empty, m.prometheus());
        m.labeled_counter_increment("disconnects_total", "other");
        m.labeled_counter_increment("missing_total", "origin");
        assert_eq!(empty, m.prometheus());
        m.labeled_counter_increment("disconnects_total", "no_pong");
        assert!(m.prometheus().ends_with("anycable_go_disconnects_total{reason=\"no_pong\"} 1\n"));
    }

    /// The default tags come with the counter's label, sorted by name; the
    /// counter's label replaces a tag of the same name. Labeled counters
    /// follow the other counters and precede the gauges.
    #[test]
    fn labeled_series_carry_the_default_tags() {
        let m = metrics();
        m.register_counter("a_total", "A");
        m.register_gauge("b_num", "B");
        m.default_tags(StringMap::from([("zone".into(), "z".into()), ("reason".into(), "tag".into())]));
        let body = m.prometheus();
        let lines: Vec<&str> = body.lines().filter(|l| !l.is_empty() && !l.starts_with('#')).collect();
        assert_eq!(
            vec![
                r#"anycable_go_a_total{reason="tag", zone="z"} 0"#,
                r#"anycable_go_disconnects_total{reason="origin", zone="z"} 0"#,
                r#"anycable_go_disconnects_total{reason="no_pong", zone="z"} 0"#,
                r#"anycable_go_b_num{reason="tag", zone="z"} 0"#,
            ],
            lines
        );
    }

    /// The log printer names a series `<name>.<value>` with its interval
    /// value; a filter naming the counter keeps all its series, one naming a
    /// series keeps that one.
    #[test]
    fn printed_series_are_named_by_value() {
        let m = metrics();
        m.labeled_counter_increment("disconnects_total", "origin");
        m.rotate();
        m.labeled_counter_increment("disconnects_total", "origin");
        m.labeled_counter_increment("disconnects_total", "origin");
        m.rotate();
        let printed = |filter: Option<Vec<String>>| -> Vec<String> {
            BasePrinter::new(filter).snapshot_attrs(&m).iter().map(|a| format!("{}={}", a.key, a.value)).collect()
        };
        assert_eq!(vec!["disconnects_total.no_pong=0", "disconnects_total.origin=2"], printed(None));
        assert_eq!(
            vec!["disconnects_total.no_pong=0", "disconnects_total.origin=2"],
            printed(Some(vec!["disconnects_total".into()]))
        );
        assert_eq!(vec!["disconnects_total.origin=2"], printed(Some(vec!["disconnects_total.origin".into()])));
        assert_eq!(Vec::<String>::new(), printed(Some(vec!["other".into()])));
    }
}

#[cfg(test)]
mod counter_handle_tests {
    use super::*;

    /// Registered again, with the same help text or another, a counter starts
    /// from 0, and a handle taken before still counts in what is exposed.
    #[test]
    fn a_handle_outlives_another_registration() {
        let metrics = Arc::new(Metrics::new(Vec::new(), 0));
        metrics.register_counter("a_total", "A");
        let instrumenter: Arc<dyn Instrumenter> = metrics.clone();
        let handle = CounterHandle::new(&instrumenter, "a_total");
        assert!(matches!(handle, CounterHandle::Direct(_)));
        let exposed = |help: &str, value: u64| {
            let want = format!(
                "\n# HELP anycable_go_a_total {help}\n# TYPE anycable_go_a_total counter\nanycable_go_a_total {value}\n"
            );
            assert_eq!(want, metrics.prometheus());
        };
        handle.add(5);
        exposed("A", 5);
        for help in ["A", "Another"] {
            metrics.register_counter("a_total", help);
            exposed(help, 0);
            handle.inc();
            metrics.counter_increment("a_total");
            exposed(help, 2);
            metrics.rotate();
            handle.add(3);
            metrics.rotate();
            assert_eq!(3, metrics.counter("a_total").unwrap().interval_value());
        }
    }

    /// An instrumenter that has no handles to give.
    #[derive(Default)]
    struct ByName(Mutex<Vec<(String, u64)>>);

    impl Instrumenter for ByName {
        fn counter_increment(&self, name: &str) {
            self.counter_add(name, 1);
        }
        fn counter_add(&self, name: &str, value: u64) {
            self.0.lock().unwrap().push((name.into(), value));
        }
        fn gauge_increment(&self, _: &str) {}
        fn gauge_decrement(&self, _: &str) {}
        fn gauge_set(&self, _: &str, _: u64) {}
        fn register_counter(&self, _: &str, _: &str) {}
        fn register_gauge(&self, _: &str, _: &str) {}
        fn register_labeled_counter(&self, _: &str, _: &str, _: &'static str, _: &'static [&'static str]) {}
        fn labeled_counter_increment(&self, _: &str, _: &str) {}
    }

    #[test]
    fn an_instrumenter_without_handles_is_called_by_name() {
        let metrics = Arc::new(ByName::default());
        let instrumenter: Arc<dyn Instrumenter> = metrics.clone();
        let handle = CounterHandle::new(&instrumenter, "a_total");
        handle.inc();
        handle.add(3);
        assert_eq!(vec![("a_total".to_owned(), 1), ("a_total".to_owned(), 3)], *metrics.0.lock().unwrap());
    }
}
