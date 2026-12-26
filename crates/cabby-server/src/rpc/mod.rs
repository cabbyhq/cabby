//! RPC controller (upstream package `rpc`): calls the application's AnyCable RPC
//! service over gRPC or HTTP to authenticate connections and run channel commands.
//!
//! Every call takes a slot from a fair [`Barrier`], waiting
//! at most the wait timeout; it then runs within the command timeout, retrying
//! `RESOURCE_EXHAUSTED` / `UNAVAILABLE` with exponential backoff, each attempt
//! bounded by the request timeout. Deadlines and session cancellation are
//! enforced here, whatever the client does, so the timeouts are exact.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use cabby_core::common::{CommandResult, ConnectResult, SessionEnv};
use cabby_core::logger::{Attr, Level, LogValue};
use cabby_core::protocol::{self, ApplicationError};
use cabby_core::protos;
use cabby_core::utils::MessageVerifier;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::metrics::{CounterHandle, Instrumenter};

mod barrier;
mod config;
pub mod grpc;
pub mod http;
mod inprocess;

pub use barrier::{Barrier, DynamicBarrier, FixedSizeBarrier};
pub use config::{Config, DEFAULT_RPC_CONCURRENCY, DEFAULT_RPC_HOST, DialFun, Dialed, Dialer};
pub use inprocess::new_inprocess_service_dialer;
pub use tonic::Code;

/// Comma-separated list of compatible RPC proto versions, sent as `protov` metadata.
pub const PROTO_VERSIONS: &str = "v1";
/// The startup warning for a concurrency that is not positive: the
/// controller uses [`DEFAULT_RPC_CONCURRENCY`] instead.
pub const CONCURRENCY_REVERTED: &str = "RPC concurrency must be positive, reverted to the default value";

const RETRY_EXHAUSTED_INTERVAL_MS: u64 = 10;
const RETRY_UNAVAILABLE_INTERVAL_MS: u64 = 100;
const REFRESH_METRICS_INTERVAL: Duration = Duration::from_secs(10);
const SECRET_KEY_PHRASE: &str = "rpc-cable";

/// Metric names registered by [`Controller::new`] (upstream constants).
pub mod metric_names {
    pub const RPC_CALLS: &str = "rpc_call_total";
    pub const RPC_RETRIES: &str = "rpc_retries_total";
    pub const RPC_FAILURES: &str = "rpc_error_total";
    pub const RPC_TIMEOUTS: &str = "rpc_timeout_total";
    pub const RPC_CANCELED: &str = "rpc_canceled_total";
    pub const RPC_WAIT_TIMEOUTS: &str = "rpc_wait_timeout_total";
    pub const RPC_PENDING: &str = "rpc_pending_num";
    pub const RPC_CAPACITY: &str = "rpc_capacity_num";
    pub const GRPC_ACTIVE_CONNS: &str = "grpc_active_conn_num";
}

use metric_names::*;

/// Boxed future used by the object-safe traits below.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Request metadata as ordered key/value pairs (gRPC metadata, or the HTTP RPC
/// `x-anycable-meta-<key>` and `x-cabby-meta-<key>` headers). Keys are lower-case.
pub type Metadata = Vec<(String, String)>;

/// Per-call context: the Rust counterpart of Go's `context.Context` as the
/// controller uses it (cancellation by the session, deadline, metadata).
#[derive(Debug, Clone, Default)]
pub struct Context {
    /// Cancelled when the session goes away.
    pub cancel: CancellationToken,
    pub deadline: Option<Instant>,
    /// Metadata attached to the call (Go: incoming metadata seen by a service).
    pub metadata: Metadata,
}

impl Context {
    /// A child context whose deadline is at most `timeout` from now (Go
    /// `context.WithTimeout`). Cancellation and metadata are inherited.
    pub fn with_timeout(&self, timeout: Duration) -> Context {
        let deadline = Instant::now() + timeout;
        Context {
            cancel: self.cancel.clone(),
            deadline: Some(self.deadline.map_or(deadline, |d| d.min(deadline))),
            metadata: self.metadata.clone(),
        }
    }

    /// Go `ctx.Err()`: `Canceled` once cancelled, `DeadlineExceeded` once past the deadline.
    pub fn err(&self) -> Option<ClientError> {
        if self.cancel.is_cancelled() {
            Some(ClientError::Canceled)
        } else if self.deadline.is_some_and(|d| Instant::now() >= d) {
            Some(ClientError::DeadlineExceeded)
        } else {
            None
        }
    }

    /// Resolves when the context is done (Go `<-ctx.Done()`), with [`Context::err`].
    pub async fn done(&self) -> ClientError {
        match self.deadline {
            None => {
                self.cancel.cancelled().await;
                ClientError::Canceled
            }
            Some(deadline) => tokio::select! {
                () = self.cancel.cancelled() => ClientError::Canceled,
                () = tokio::time::sleep_until(deadline) => {
                    if self.cancel.is_cancelled() { ClientError::Canceled } else { ClientError::DeadlineExceeded }
                }
            },
        }
    }

    /// `fut`'s output, or `None` when the context is done first.
    pub async fn until_done<F: Future>(&self, fut: F) -> Option<F::Output> {
        tokio::select! {
            biased;
            _ = self.done() => None,
            out = fut => Some(out),
        }
    }

    /// Runs `call` until it completes or the context is done; a done context
    /// yields the gRPC status a real transport reports (`CANCELED` /
    /// `DEADLINE_EXCEEDED`). A call that completes in the same poll wins.
    /// A status error that arrives once the deadline has passed is reported as
    /// the deadline (the server may have ended the call on its copy of it).
    pub async fn bound<T>(&self, call: impl Future<Output = Result<T, ClientError>>) -> Result<T, ClientError> {
        tokio::select! {
            biased;
            r = call => self.check_deadline(r),
            e = self.done() => Err(e.into_status()),
        }
    }

    fn check_deadline<T>(&self, result: Result<T, ClientError>) -> Result<T, ClientError> {
        match result {
            Err(ClientError::Status(s))
                if s.code != Code::DeadlineExceeded && matches!(self.err(), Some(ClientError::DeadlineExceeded)) =>
            {
                Err(ClientError::DeadlineExceeded.into_status())
            }
            r => r,
        }
    }
}

/// A gRPC status: what every RPC transport error is converted into upstream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcStatus {
    pub code: Code,
    pub message: String,
}

/// Error of a single client/service call (Go: the `error` returned by a
/// `pb.RPCClient` method). Context errors are distinct from gRPC statuses, as in
/// Go, where a client may return the bare `context.Canceled` /
/// `context.DeadlineExceeded` or a status error (real transports convert context
/// errors into `Canceled` / `DeadlineExceeded` statuses).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClientError {
    /// Go `context.Canceled`.
    #[error("context canceled")]
    Canceled,
    /// Go `context.DeadlineExceeded`.
    #[error("context deadline exceeded")]
    DeadlineExceeded,
    #[error("rpc error: code = {:?} desc = {}", .0.code, .0.message)]
    Status(RpcStatus),
    #[error("{0}")]
    Other(String),
}

impl ClientError {
    pub fn status(code: Code, message: impl Into<String>) -> Self {
        ClientError::Status(RpcStatus { code, message: message.into() })
    }

    /// A context error as the status grpc-go reports for it.
    fn into_status(self) -> Self {
        match self {
            ClientError::Canceled => ClientError::status(Code::Cancelled, "context canceled"),
            ClientError::DeadlineExceeded => ClientError::status(Code::DeadlineExceeded, "context deadline exceeded"),
            other => other,
        }
    }
}

impl From<ClientError> for RpcError {
    fn from(e: ClientError) -> Self {
        match e {
            ClientError::Status(s) => RpcError::Status(s),
            other => RpcError::Other(other.to_string()),
        }
    }
}

/// Errors returned by the controller and the RPC services.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RpcError {
    /// Upstream `ErrWaitTimeout`: no free RPC slot within the wait timeout.
    #[error("RPC wait timeout: no free slot")]
    WaitTimeout,
    /// The call failed with a gRPC status (including timeouts and HTTP RPC errors).
    #[error("rpc error: code = {:?} desc = {}", .0.code, .0.message)]
    Status(RpcStatus),
    /// The application answered with status ERROR.
    #[error(transparent)]
    Application(#[from] ApplicationError),
    /// Anything else (configuration, deserialization, readiness).
    #[error("{0}")]
    Other(String),
}

/// Go's `(*Result, error)` pair: upstream returns a result *and* an error for
/// application errors, and neither when the session was cancelled.
#[derive(Debug, Clone, PartialEq)]
pub struct RpcOutcome<T> {
    pub result: Option<T>,
    pub error: Option<RpcError>,
}

impl<T> RpcOutcome<T> {
    fn none() -> Self {
        RpcOutcome { result: None, error: None }
    }

    fn failed(error: RpcError) -> Self {
        RpcOutcome { result: None, error: Some(error) }
    }
}

/// Client side of the AnyCable RPC service (upstream `pb.RPCClient`).
pub trait RpcClient: Send + Sync {
    fn connect<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::ConnectionRequest,
    ) -> BoxFuture<'a, Result<protos::ConnectionResponse, ClientError>>;
    fn command<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::CommandMessage,
    ) -> BoxFuture<'a, Result<protos::CommandResponse, ClientError>>;
    fn disconnect<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::DisconnectRequest,
    ) -> BoxFuture<'a, Result<protos::DisconnectResponse, ClientError>>;
}

/// Server side of the AnyCable RPC service (upstream `pb.RPCServer`). The context
/// carries the *incoming* metadata.
pub trait RpcService: Send + Sync {
    fn connect<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::ConnectionRequest,
    ) -> BoxFuture<'a, Result<protos::ConnectionResponse, ClientError>>;
    fn command<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::CommandMessage,
    ) -> BoxFuture<'a, Result<protos::CommandResponse, ClientError>>;
    fn disconnect<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::DisconnectRequest,
    ) -> BoxFuture<'a, Result<protos::DisconnectResponse, ClientError>>;
}

/// Transport health of a dialed client (upstream `ClientHelper`).
pub trait ClientHelper: Send + Sync {
    /// `Ok` when calls may be attempted (gRPC: not shut down, recovering from
    /// transient failure at most once; HTTP: circuit breaker not open).
    fn ready(&self) -> Result<(), RpcError>;
    fn supports_active_conns(&self) -> bool;
    fn active_conns(&self) -> usize;
    fn close(&self);
}

/// Why a call produced no response.
enum CallError {
    /// Go `errors.Is(err, context.Canceled)`: the session went away.
    Canceled,
    Failed(RpcError),
}

/// A taken barrier slot, released on drop (also when the session's call future
/// is dropped mid-flight).
struct Slot<'a>(&'a dyn Barrier);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// Decrements the pending gauge on drop.
struct Pending<'a>(&'a dyn Instrumenter);

impl<'a> Pending<'a> {
    fn new(metrics: &'a dyn Instrumenter) -> Self {
        metrics.gauge_increment(RPC_PENDING);
        Pending(metrics)
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.gauge_decrement(RPC_PENDING);
    }
}

fn log(level: Level, msg: &str, attrs: &[Attr]) {
    if !crate::metrics::log_enabled(level) {
        return;
    }
    let mut all = Vec::with_capacity(attrs.len() + 1);
    all.push(Attr::new("context", LogValue::String("rpc".into())));
    all.extend_from_slice(attrs);
    crate::metrics::log(level, msg, &all);
}

/// Built-in transports enforce their own deadlines. A custom dialer may
/// ignore the context, so its calls are bounded here.
enum Transport {
    Http(Arc<http::HttpService>),
    Grpc(Arc<dyn RpcClient>),
    Custom(Arc<dyn RpcClient>),
}

/// The RPC controller (upstream `rpc.Controller`).
pub struct Controller {
    config: Config,
    metrics: Arc<dyn Instrumenter>,
    calls: CounterHandle,
    barrier: Arc<dyn Barrier>,
    dialed: OnceLock<(Transport, Arc<dyn ClientHelper>)>,
    /// Timeout of a single request (zero: none).
    request_timeout: Duration,
    /// Timeout of a command including retries (zero: none).
    command_timeout: Duration,
    /// Timeout for a free slot (zero: none).
    wait_timeout: Duration,
    /// Stops the metrics refresher.
    stop: CancellationToken,
}

impl fmt::Debug for Controller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Controller").field("host", &logged_host(&self.config.host)).finish_non_exhaustive()
    }
}

/// The RPC host for the start log: a URL with credentials and query values
/// masked (upstream `FilteredURL`), redacted as in error texts first when it
/// may hold part of a password, has an `@` and no HTTP scheme (another scheme
/// may be part of a password), or is a `host:port` with an `@`: what follows
/// its last `@`; with user info and an `@` in its query, its query values are
/// masked whole (D-093). Other `host:port` pairs are shown as given.
pub(crate) fn logged_host(host: &str) -> String {
    let shown = match redacted_host(host) {
        Some(redacted) => redacted,
        None if crate::http_client::query_values_masked(host) => crate::http_client::with_masked_query(host),
        None => host.to_owned(),
    };
    if !shown.contains("://") {
        return shown;
    }
    cabby_core::logger::LogValuer::log_value(&cabby_core::logger::filtered_url(&shown)).to_string()
}

/// The RPC host redacted as in error texts, when it may hold part of a
/// password (D-093): it has an `@` and may hold part of one after its user
/// info, or no HTTP scheme (another scheme may be part of a password), or
/// is a `host:port`. `None`: the host holds no part of a password outside
/// its user info.
pub(crate) fn redacted_host(host: &str) -> Option<String> {
    use cabby_core::utils::{listed_scheme_len, redact_refused_listed_url};
    let schemes = &crate::http_client::SCHEMES;
    let redacted = host.contains('@')
        && (listed_scheme_len(host, schemes).is_none() || crate::http_client::may_hold_part_of_a_password(host));
    redacted.then(|| redact_refused_listed_url(host, schemes))
}

/// `ms` milliseconds; none when negative.
pub(crate) fn millis(ms: i64) -> Duration {
    Duration::from_millis(u64::try_from(ms).unwrap_or(0))
}

impl Controller {
    /// Registers the RPC metrics and builds the controller (upstream `NewController`).
    pub fn new(metrics: Arc<dyn Instrumenter>, config: Config) -> Result<Self, RpcError> {
        metrics.register_counter(RPC_CALLS, "The total number of RPC calls");
        metrics.register_counter(RPC_RETRIES, "The total number of RPC call retries");
        metrics.register_counter(RPC_FAILURES, "The total number of failed RPC calls");
        metrics.register_counter(RPC_TIMEOUTS, "The total number of RPC call that timed out");
        metrics.register_counter(RPC_CANCELED, "The total number of canceled RPC calls");
        metrics.register_counter(RPC_WAIT_TIMEOUTS, "The total number of RPC calls that timed out waiting in a queue");
        metrics.register_gauge(RPC_PENDING, "The number of pending RPC calls");

        let capacity = config.effective_concurrency();
        if config.concurrency <= 0 {
            // Upstream logs through the runner's logger here, without `context=rpc`.
            crate::metrics::log(Level::Warn, CONCURRENCY_REVERTED, &[]);
        }
        let barrier: Arc<dyn Barrier> = if config.dynamic_concurrency {
            Arc::new(DynamicBarrier::new(capacity, config.min_concurrency, config.max_concurrency)?)
        } else {
            Arc::new(FixedSizeBarrier::new(capacity)?)
        };

        if barrier.has_dynamic_capacity() {
            metrics.register_gauge(RPC_CAPACITY, "The max number of concurrent RPC calls allowed");
            metrics.gauge_set(RPC_CAPACITY, barrier.capacity() as u64);
        }

        let implementation = config.implementation();
        if implementation == "grpc" {
            metrics.register_gauge(GRPC_ACTIVE_CONNS, "The number of active HTTP connections used by gRPC");
        }

        // TODO(v2) upstream: remove the HTTP fallback.
        let request_timeout = if implementation == "http" {
            millis(config.effective_http_request_timeout())
        } else {
            millis(config.request_timeout)
        };
        let command_timeout = millis(config.command_timeout);
        let wait_timeout = if config.wait_timeout < 0 { command_timeout } else { millis(config.wait_timeout) };

        Ok(Self {
            config,
            calls: CounterHandle::new(&metrics, RPC_CALLS),
            metrics,
            barrier,
            dialed: OnceLock::new(),
            request_timeout,
            command_timeout,
            wait_timeout,
            stop: CancellationToken::new(),
        })
    }

    /// Dials the RPC service (`config.dial_fun`, or the gRPC/HTTP default).
    pub fn start(&self) -> Result<(), RpcError> {
        let implementation = self.config.implementation();
        let mut config = self.config.clone();

        let (client, helper): (Transport, Arc<dyn ClientHelper>) = match &config.dial_fun {
            Some(DialFun(d)) => {
                let (client, helper) = d(&config)?;
                (Transport::Custom(client), helper)
            }
            None => match implementation.as_str() {
                "http" => {
                    if config.secret.is_empty() && !config.secret_base.is_empty() {
                        config.secret = MessageVerifier::new(&config.secret_base).sign(SECRET_KEY_PHRASE.as_bytes());
                        log(Level::Info, "auto-generated authorization secret from the application secret", &[]);
                    }
                    let service = Arc::new(http::HttpService::new(&config)?);
                    (Transport::Http(service.clone()), Arc::new(http::HttpClientHelper::new(service)))
                }
                "grpc" => {
                    let (client, helper) = grpc::default_dialer(&config)?;
                    (Transport::Grpc(client), helper)
                }
                other => return Err(RpcError::Other(format!("unknown RPC implementation: {other}"))),
            },
        };

        let join = |items: &[String], empty: &str| {
            if items.is_empty() { empty.to_owned() } else { items.join(",") }
        };
        let logged_host = logged_host(&config.host);
        log(
            Level::Info,
            &format!(
                "RPC controller initialized: {logged_host} (concurrency: {}, impl: {implementation}, enable_tls: {}, \
                 proto_versions: {PROTO_VERSIONS}, proxy_headers: {}, proxy_cookies: {})",
                self.barrier.capacity_info(),
                config.tls_enabled(),
                join(&config.proxy_headers, "<none>"),
                join(&config.proxy_cookies, "<all>"),
            ),
            &[],
        );

        let helper_for_metrics = Arc::clone(&helper);
        if self.dialed.set((client, helper)).is_err() {
            return Err(RpcError::Other("RPC controller already started".into()));
        }

        if helper_for_metrics.supports_active_conns() || self.barrier.has_dynamic_capacity() {
            self.spawn_metrics_refresher(helper_for_metrics);
        }
        self.barrier.start();
        Ok(())
    }

    /// Refreshes the connection and capacity gauges every 10s (needs a Tokio runtime; started
    /// only when one is current).
    fn spawn_metrics_refresher(&self, helper: Arc<dyn ClientHelper>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (metrics, stop) = (Arc::clone(&self.metrics), self.stop.clone());
        let barrier = Arc::clone(&self.barrier);
        handle.spawn(async move {
            loop {
                tokio::select! {
                    () = stop.cancelled() => return,
                    () = tokio::time::sleep(REFRESH_METRICS_INTERVAL) => {
                        if barrier.has_dynamic_capacity() {
                            metrics.gauge_set(RPC_CAPACITY, barrier.capacity() as u64);
                        }
                        if helper.supports_active_conns() {
                            metrics.gauge_set(GRPC_ACTIVE_CONNS, helper.active_conns() as u64);
                        }
                    }
                }
            }
        });
    }

    /// Fails if calls are still in flight (upstream does not wait either: its
    /// check is not retriable), then closes the client.
    pub async fn shutdown(&self) -> Result<(), RpcError> {
        let Some((_, helper)) = self.dialed.get() else {
            return Ok(());
        };
        self.stop.cancel();

        let busy = self.barrier.busy_count();
        if busy > 0 {
            log(
                Level::Info,
                "waiting for active RPC calls to finish",
                &[Attr::new("num", LogValue::Uint(busy as u64))],
            );
        }
        let result = helper.ready().and_then(|()| {
            let busy = self.barrier.busy_count();
            if busy > 0 {
                Err(RpcError::Other(format!("terminated while completing active RPC calls: {busy}")))
            } else {
                log(Level::Info, "all active RPC calls finished", &[]);
                Ok(())
            }
        });
        self.barrier.stop();
        helper.close();
        result
    }

    fn dialed(&self) -> Result<&(Transport, Arc<dyn ClientHelper>), RpcError> {
        self.dialed.get().ok_or_else(|| RpcError::Other("RPC controller is not started".into()))
    }

    /// Takes a slot within the wait timeout. `Ok(None)`: the session was cancelled.
    /// Only a call that waits for its slot is pending.
    async fn acquire(&self, ctx: &Context) -> Result<Option<Slot<'_>>, RpcError> {
        let result = if self.barrier.try_acquire() {
            Ok(())
        } else {
            let _pending = Pending::new(self.metrics.as_ref());
            if self.wait_timeout.is_zero() {
                self.barrier.acquire(ctx).await
            } else {
                self.barrier.acquire(&ctx.with_timeout(self.wait_timeout)).await
            }
        };

        match result {
            Ok(()) if ctx.err().is_none() => Ok(Some(Slot(self.barrier.as_ref()))),
            Ok(()) => {
                // Both the slot and the session's end were ready.
                self.barrier.release();
                self.metrics.counter_increment(RPC_CANCELED);
                Ok(None)
            }
            Err(_) if ctx.err().is_some() => {
                self.metrics.counter_increment(RPC_CANCELED);
                Ok(None)
            }
            Err(_) => {
                self.metrics.counter_increment(RPC_WAIT_TIMEOUTS);
                Err(RpcError::WaitTimeout)
            }
        }
    }

    fn request_context(&self, parent: &Context, sid: &str) -> Context {
        let deadline = if self.request_timeout.is_zero() {
            parent.deadline
        } else {
            let deadline = Instant::now() + self.request_timeout;
            Some(parent.deadline.map_or(deadline, |d| d.min(deadline)))
        };
        Context {
            cancel: parent.cancel.clone(),
            deadline,
            metadata: vec![("sid".into(), sid.into()), ("protov".into(), PROTO_VERSIONS.into())],
        }
    }

    /// Upstream `retry`: runs `op` until it succeeds, fails with a non-retriable
    /// error, or the command timeout / session ends.
    async fn retry<T, R, F>(
        &self,
        ctx: &Context,
        sid: &str,
        path: &str,
        build: impl Fn() -> R,
        mut op: F,
    ) -> Result<T, CallError>
    where
        R: serde::Serialize,
        T: serde::de::DeserializeOwned,
        F: for<'c> FnMut(&'c dyn RpcClient, &'c Context, R) -> BoxFuture<'c, Result<T, ClientError>>,
    {
        let (client, helper) = self.dialed().map_err(CallError::Failed)?;
        // HTTP can replay the identical bytes. A protobuf client consumes the
        // request, so build it from borrowed inputs only on an actual attempt.
        let body = match client {
            Transport::Http(_) => bytes::Bytes::from(cabby_core::gojson::to_vec(&build())),
            _ => bytes::Bytes::new(),
        };
        let command_ctx;
        let ctx = if self.command_timeout.is_zero() {
            ctx
        } else {
            command_ctx = ctx.with_timeout(self.command_timeout);
            &command_ctx
        };

        let mut attempt: u32 = 0;
        let mut was_exhausted = false;
        let mut last_seen: Option<RpcStatus> = None;

        loop {
            helper.ready().map_err(CallError::Failed)?;

            let request_ctx = self.request_context(ctx, sid);
            let started = Instant::now();
            let result = match client {
                // The exchange already waits on ctx.done(). Only the status
                // check at completion is needed here.
                Transport::Http(service) => {
                    request_ctx.check_deadline(service.perform(&request_ctx, path, body.clone()).await)
                }
                Transport::Grpc(client) => op(client.as_ref(), &request_ctx, build()).await,
                Transport::Custom(client) => request_ctx.bound(op(client.as_ref(), &request_ctx, build())).await,
            };
            let elapsed = started.elapsed();
            let err = match result {
                Ok(res) => {
                    self.barrier.observe(elapsed, true);
                    return Ok(res);
                }
                Err(e) => e,
            };

            // A transport may report session cancellation as a gRPC status
            // or an HTTP request timeout. A remote status alone says nothing
            // about the session. Keep any failure that led to this retry, and
            // never treat local cancellation as backend overload.
            if matches!(err, ClientError::Canceled) || ctx.cancel.is_cancelled() {
                return Err(match last_seen {
                    Some(s) => CallError::Failed(RpcError::Status(s)),
                    None => CallError::Canceled,
                });
            }
            let overload_failure = match &err {
                ClientError::Status(status) => {
                    if status.code == Code::ResourceExhausted {
                        self.barrier.exhausted();
                    }
                    matches!(
                        status.code,
                        Code::ResourceExhausted
                            | Code::Unavailable
                            | Code::DeadlineExceeded
                            | Code::Internal
                            | Code::Unknown
                    )
                }
                ClientError::DeadlineExceeded | ClientError::Other(_) => true,
                ClientError::Canceled => false,
            };
            self.barrier.observe(elapsed, !overload_failure);
            let ClientError::Status(status) = err else {
                return Err(CallError::Failed(err.into()));
            };

            if status.code == Code::DeadlineExceeded {
                self.metrics.counter_increment(RPC_TIMEOUTS);
            }
            if !matches!(status.code, Code::ResourceExhausted | Code::Unavailable) {
                return Err(CallError::Failed(RpcError::Status(status)));
            }

            log(
                Level::Debug,
                "RPC failed",
                &[
                    Attr::new("sid", LogValue::String(sid.to_owned())),
                    Attr::new("code", LogValue::String(format!("{:?}", status.code))),
                    Attr::new("error", LogValue::String(status.message.clone())),
                ],
            );

            let interval = if status.code == Code::ResourceExhausted {
                if !was_exhausted {
                    attempt = 0;
                    was_exhausted = true;
                }
                RETRY_EXHAUSTED_INTERVAL_MS
            } else {
                if was_exhausted {
                    was_exhausted = false;
                    attempt = 0;
                }
                RETRY_UNAVAILABLE_INTERVAL_MS
            };
            let delay = Duration::from_millis(2u64.saturating_pow(attempt).saturating_mul(interval));
            let interrupted = format!("rpc error: code = {:?} desc = {}", status.code, status.message);
            last_seen = Some(status);

            self.metrics.counter_increment(RPC_RETRIES);

            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                e = ctx.done() => {
                    // Upstream `errorx.DecorateMany` of two unrelated errors: an
                    // opaque wrapper, neither a status nor `context.Canceled`.
                    return Err(CallError::Failed(RpcError::Other(format!(
                        "synthetic.wrap: retry interrupted, cause: {e} (hidden: {interrupted})"
                    ))));
                }
            }

            attempt += 1;
        }
    }

    /// Connect RPC.
    pub async fn authenticate(&self, ctx: &Context, sid: &str, env: &SessionEnv) -> RpcOutcome<ConnectResult> {
        let _slot = match self.acquire(ctx).await {
            Ok(Some(slot)) => slot,
            Ok(None) => return RpcOutcome::none(),
            Err(e) => return RpcOutcome::failed(e),
        };

        let request = || protocol::new_connect_message(env);
        self.calls.inc();

        match self.retry(ctx, sid, "connect", request, |client, c, req| client.connect(c, req)).await {
            Err(CallError::Canceled) => {
                self.metrics.counter_increment(RPC_CANCELED);
                RpcOutcome::none()
            }
            Err(CallError::Failed(e)) => {
                self.metrics.counter_increment(RPC_FAILURES);
                RpcOutcome::failed(e)
            }
            Ok(response) => {
                let parsed = protocol::parse_connect_response(response);
                RpcOutcome { result: Some(parsed.result), error: parsed.error.map(RpcError::Application) }
            }
        }
    }

    async fn command(
        &self,
        ctx: &Context,
        sid: &str,
        request: impl Fn() -> protos::CommandMessage,
    ) -> RpcOutcome<CommandResult> {
        let _slot = match self.acquire(ctx).await {
            Ok(Some(slot)) => slot,
            Ok(None) => return RpcOutcome::none(),
            Err(e) => return RpcOutcome::failed(e),
        };

        let response = self.retry(ctx, sid, "command", request, |client, c, req| client.command(c, req)).await;

        // Upstream `parseCommandResponse`: cancelled calls are not counted as calls.
        if let Err(CallError::Canceled) = response {
            self.metrics.counter_increment(RPC_CANCELED);
            return RpcOutcome::none();
        }
        self.calls.inc();
        match response {
            Err(CallError::Failed(e)) => {
                self.metrics.counter_increment(RPC_FAILURES);
                RpcOutcome::failed(e)
            }
            Err(CallError::Canceled) => RpcOutcome::none(),
            Ok(response) => {
                let parsed = protocol::parse_command_response(response);
                RpcOutcome { result: Some(parsed.result), error: parsed.error.map(RpcError::Application) }
            }
        }
    }

    /// Command RPC with `subscribe`.
    pub async fn subscribe(
        &self,
        ctx: &Context,
        sid: &str,
        env: &SessionEnv,
        id: &str,
        channel: &str,
    ) -> RpcOutcome<CommandResult> {
        self.command(ctx, sid, || protocol::new_command_message(env, "subscribe", channel, id, "")).await
    }

    /// Command RPC with `unsubscribe`.
    pub async fn unsubscribe(
        &self,
        ctx: &Context,
        sid: &str,
        env: &SessionEnv,
        id: &str,
        channel: &str,
    ) -> RpcOutcome<CommandResult> {
        self.command(ctx, sid, || protocol::new_command_message(env, "unsubscribe", channel, id, "")).await
    }

    /// Command RPC with `message`.
    pub async fn perform(
        &self,
        ctx: &Context,
        sid: &str,
        env: &SessionEnv,
        id: &str,
        channel: &str,
        data: &str,
    ) -> RpcOutcome<CommandResult> {
        self.command(ctx, sid, || protocol::new_command_message(env, "message", channel, id, data)).await
    }

    /// Disconnect RPC. Waits for a slot without the wait timeout (disconnect
    /// calls run the application's disconnect callbacks).
    pub async fn disconnect(
        &self,
        ctx: &Context,
        sid: &str,
        env: &SessionEnv,
        id: &str,
        subscriptions: &[String],
    ) -> Result<(), RpcError> {
        let acquired = {
            let _pending = Pending::new(self.metrics.as_ref());
            self.barrier.acquire(ctx).await
        };
        if acquired.is_err() {
            self.metrics.counter_increment(RPC_CANCELED);
            return Ok(());
        }
        let _slot = Slot(self.barrier.as_ref());
        // A released slot and cancellation can become ready together.
        if ctx.err().is_some() {
            self.metrics.counter_increment(RPC_CANCELED);
            return Ok(());
        }

        let request = || protocol::new_disconnect_message(env, id, subscriptions);
        self.calls.inc();

        match self.retry(ctx, sid, "disconnect", request, |client, c, req| client.disconnect(c, req)).await {
            Err(CallError::Canceled) => {
                self.metrics.counter_increment(RPC_CANCELED);
                Ok(())
            }
            Err(CallError::Failed(e)) => {
                self.metrics.counter_increment(RPC_FAILURES);
                Err(e)
            }
            Ok(response) => protocol::parse_disconnect_response(response).map_err(|e| {
                self.metrics.counter_increment(RPC_FAILURES);
                RpcError::Application(e)
            }),
        }
    }

    /// The effective wait-for-slot timeout (zero: unlimited).
    pub fn wait_timeout(&self) -> Duration {
        self.wait_timeout
    }

    /// Active transport connections reported by the client helper.
    pub fn active_conns(&self) -> usize {
        self.dialed.get().map_or(0, |(_, helper)| helper.active_conns())
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Metrics;

    struct CancelConnect {
        cancel_session: bool,
    }

    impl RpcClient for CancelConnect {
        fn connect<'a>(
            &'a self,
            ctx: &'a Context,
            _: protos::ConnectionRequest,
        ) -> BoxFuture<'a, Result<protos::ConnectionResponse, ClientError>> {
            Box::pin(async move {
                if self.cancel_session {
                    ctx.cancel.cancel();
                }
                Err(ClientError::status(Code::Cancelled, "context canceled"))
            })
        }

        fn command<'a>(
            &'a self,
            ctx: &'a Context,
            _: protos::CommandMessage,
        ) -> BoxFuture<'a, Result<protos::CommandResponse, ClientError>> {
            Box::pin(async move {
                if self.cancel_session {
                    ctx.cancel.cancel();
                }
                Err(ClientError::status(Code::Cancelled, "context canceled"))
            })
        }

        fn disconnect<'a>(
            &'a self,
            ctx: &'a Context,
            _: protos::DisconnectRequest,
        ) -> BoxFuture<'a, Result<protos::DisconnectResponse, ClientError>> {
            Box::pin(async move {
                if self.cancel_session {
                    ctx.cancel.cancel();
                }
                Err(ClientError::status(Code::Cancelled, "context canceled"))
            })
        }
    }

    impl ClientHelper for CancelConnect {
        fn ready(&self) -> Result<(), RpcError> {
            Ok(())
        }
        fn supports_active_conns(&self) -> bool {
            false
        }
        fn active_conns(&self) -> usize {
            0
        }
        fn close(&self) {}
    }

    fn controller(cancel_session: bool) -> (Controller, Arc<Metrics>) {
        controller_with_config(cancel_session, Config::new())
    }

    fn controller_with_config(cancel_session: bool, mut config: Config) -> (Controller, Arc<Metrics>) {
        let metrics = Arc::new(Metrics::new(Vec::new(), 0));
        config.dial_fun = Some(DialFun(Arc::new(move |_| {
            let client = Arc::new(CancelConnect { cancel_session });
            Ok((client.clone(), client))
        })));
        let controller = Controller::new(metrics.clone(), config).unwrap();
        controller.start().unwrap();
        (controller, metrics)
    }

    /// `rpc_pending_num` counts the calls that wait for a slot.
    #[tokio::test(start_paused = true)]
    async fn only_calls_that_wait_for_a_slot_are_pending() {
        use futures_util::FutureExt;
        for dynamic_concurrency in [false, true] {
            let config = Config { dynamic_concurrency, min_concurrency: 1, concurrency: 1, ..Config::new() };
            let (controller, metrics) = controller_with_config(false, config);
            let pending = metrics.gauge(RPC_PENDING).unwrap();
            let ctx = Context::default();
            let slot = controller.acquire(&ctx).await.unwrap().unwrap();
            assert_eq!(pending.value(), 0);
            {
                let mut waiting = std::pin::pin!(controller.acquire(&ctx));
                assert!(waiting.as_mut().now_or_never().is_none());
                assert_eq!(pending.value(), 1);
                drop(slot);
                assert!(waiting.await.unwrap().is_some());
            }
            assert_eq!((pending.value(), controller.barrier.busy_count()), (0, 0));

            // A session that has ended takes no slot, even a free one.
            ctx.cancel.cancel();
            assert!(controller.acquire(&ctx).await.unwrap().is_none());
            assert_eq!(controller.barrier.busy_count(), 0);
            assert_eq!(metrics.counter(RPC_CANCELED).unwrap().value(), 1);
        }
    }

    /// The controller counts its calls in the exposed counter after that is
    /// registered again with another help text.
    #[tokio::test]
    async fn calls_stay_exposed_when_described_anew() {
        let (controller, metrics) = controller(false);
        let exposed = || metrics.counter(RPC_CALLS).unwrap().value();
        for help in ["Calls", "Calls, described anew"] {
            metrics.register_counter(RPC_CALLS, help);
            assert_eq!(exposed(), 0);
            let _ = controller.authenticate(&Context::default(), "42", &SessionEnv::default()).await;
            assert_eq!(exposed(), 1);
        }
    }

    #[tokio::test]
    async fn http_retries_reuse_the_encoded_request() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            host: format!("http://{}/rpc", listener.local_addr().unwrap()),
            dynamic_concurrency: true,
            ..Config::new()
        };
        let backend = tokio::spawn(async move {
            for status in ["429 Too Many Requests", "200 OK"] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n{}") {
                    assert!(socket.read_buf(&mut request).await.unwrap() > 0);
                }
                assert!(request.starts_with(b"POST /rpc/command HTTP/1.1\r\n"));
                let response = format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{{}}");
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let controller = Controller::new(Arc::new(Metrics::new(Vec::new(), 0)), config).unwrap();
        controller.start().unwrap();
        let builds = std::cell::Cell::new(0);
        let response = controller
            .retry(
                &Context::default(),
                "42",
                "command",
                || {
                    builds.set(builds.get() + 1);
                    protos::CommandMessage::default()
                },
                |client, ctx, req| client.command(ctx, req),
            )
            .await;
        assert!(response.is_ok());
        backend.await.unwrap();
        assert_eq!(builds.get(), 1);
        controller.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn http_rate_limiting_backs_off_and_refreshes_only_dynamic_capacity() {
        let addr = crate::http_client::dial_error_tests::serve_forever(
            b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\n\r\n".to_vec(),
        )
        .await;
        let ctx = Context::default();
        let env = SessionEnv::default();
        let config = Config { host: format!("http://{addr}"), ..Config::new() };
        let metrics = Arc::new(Metrics::new(Vec::new(), 0));
        let fixed = Controller::new(metrics.clone(), config.clone()).unwrap();
        fixed.start().unwrap();
        let res = fixed.authenticate(&ctx, "42", &env).await;
        assert!(matches!(res.error, Some(RpcError::Status(RpcStatus { code: Code::Unknown, .. }))));
        assert_eq!(metrics.counter(RPC_RETRIES).unwrap().value(), 0);
        assert!(metrics.gauge(RPC_CAPACITY).is_none());
        fixed.shutdown().await.unwrap();

        let metrics = Arc::new(Metrics::new(Vec::new(), 0));
        let dynamic = Controller::new(metrics.clone(), Config { dynamic_concurrency: true, ..config }).unwrap();
        dynamic.start().unwrap();
        let gauge = metrics.gauge(RPC_CAPACITY).unwrap();
        assert_eq!(gauge.value(), 28);
        let retries = metrics.counter(RPC_RETRIES).unwrap();
        // Cancel during backoff so one real response exercises the whole retry path.
        let cancel = async {
            while retries.value() == 0 {
                tokio::task::yield_now().await;
            }
            ctx.cancel.cancel();
        };
        let (res, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(dynamic.authenticate(&ctx, "42", &env), cancel)
        })
        .await
        .unwrap();
        assert!(res.error.unwrap().to_string().contains("ResourceExhausted"));
        assert_eq!(dynamic.barrier.busy_count(), 0);
        assert_eq!(dynamic.barrier.capacity(), 21);
        tokio::time::pause();
        tokio::time::advance(REFRESH_METRICS_INTERVAL + Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gauge.value(), 21);
        dynamic.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn dynamic_sampling_counts_each_attempt_of_successful_commands() {
        let config = Config { dynamic_concurrency: true, concurrency: 8, ..Config::new() };
        let (controller, _) = controller_with_config(false, config);
        let ctx = Context::default();
        for _ in 0..4 {
            let _slot = controller.acquire(&ctx).await.unwrap().unwrap();
            let mut first = true;
            let res = controller
                .retry(
                    &ctx,
                    "42",
                    "command",
                    || (),
                    |_, _, ()| {
                        let fail = std::mem::take(&mut first);
                        Box::pin(async move {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            if fail { Err(ClientError::status(Code::Unavailable, "retry")) } else { Ok(()) }
                        })
                    },
                )
                .await;
            assert!(res.is_ok());
        }
        assert_eq!(controller.barrier.capacity(), 7);
    }

    #[tokio::test(start_paused = true)]
    async fn local_cancellations_and_client_errors_do_not_shrink_dynamic_capacity() {
        let config = Config { dynamic_concurrency: true, concurrency: 8, ..Config::new() };
        let (controller, _) = controller_with_config(false, config);
        // Repeated client cancellations mid-RPC must neither shrink capacity nor block growth.
        for _ in 0..20 {
            let ctx = Context::default();
            let _slot = controller.acquire(&ctx).await.unwrap().unwrap();
            let res = controller
                .retry::<(), _, _>(
                    &ctx,
                    "42",
                    "command",
                    || (),
                    |_, req_ctx, ()| {
                        req_ctx.cancel.cancel();
                        Box::pin(async {
                            tokio::time::sleep(Duration::from_millis(150)).await;
                            Err(ClientError::status(Code::Cancelled, "session closed"))
                        })
                    },
                )
                .await;
            assert!(matches!(res, Err(CallError::Canceled)));
        }
        assert_eq!(controller.barrier.capacity(), 8);

        // Application-level 401/400/403/404 statuses do not signal backend overload.
        let ctx = Context::default();
        for code in [Code::Unauthenticated, Code::InvalidArgument, Code::PermissionDenied, Code::NotFound] {
            for _ in 0..4 {
                let _slot = controller.acquire(&ctx).await.unwrap().unwrap();
                let res = controller
                    .retry::<(), _, _>(
                        &ctx,
                        "42",
                        "command",
                        || (),
                        |_, _, ()| {
                            Box::pin(async move {
                                tokio::time::sleep(Duration::from_millis(150)).await;
                                Err(ClientError::status(code, "client error"))
                            })
                        },
                    )
                    .await;
                assert!(matches!(res, Err(CallError::Failed(RpcError::Status(s))) if s.code == code));
            }
        }
        assert_eq!(controller.barrier.capacity(), 8);

        // HTTP 403 and 404 responses in dynamic mode also stay excluded from overload backoff.
        // Let real loopback I/O finish before advancing the sample clock.
        // A paused runtime can otherwise jump to the RPC deadline during a read.
        tokio::time::resume();
        for (response, expected) in [
            (&b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"[..], Code::PermissionDenied),
            (&b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"[..], Code::NotFound),
        ] {
            let addr = crate::http_client::dial_error_tests::serve_forever(response.to_vec()).await;
            let metrics = Arc::new(Metrics::new(Vec::new(), 0));
            let http = Controller::new(
                metrics,
                Config { host: format!("http://{addr}"), concurrency: 8, dynamic_concurrency: true, ..Config::new() },
            )
            .unwrap();
            http.start().unwrap();
            for _ in 0..10 {
                let res = http.authenticate(&Context::default(), "42", &SessionEnv::default()).await;
                assert!(matches!(res.error, Some(RpcError::Status(s)) if s.code == expected));
                tokio::time::pause();
                tokio::time::advance(Duration::from_millis(150)).await;
                tokio::time::resume();
            }
            assert_eq!(http.barrier.capacity(), 8);
            http.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn cancellation_during_an_rpc() {
        let (controller, metrics) = controller(true);
        let res = controller.authenticate(&Context::default(), "42", &SessionEnv::default()).await;
        assert_eq!(RpcOutcome::none(), res);
        assert_eq!(1, metrics.counter(RPC_CANCELED).unwrap().value());
        for name in [RPC_FAILURES, RPC_TIMEOUTS, RPC_RETRIES] {
            assert_eq!(0, metrics.counter(name).unwrap().value(), "{name}");
        }
    }

    #[tokio::test]
    async fn cancellation_during_perform_and_disconnect() {
        let (controller, metrics) = controller(true);
        let env = SessionEnv::default();
        let res = controller.perform(&Context::default(), "42", &env, "ids", "ch", "{}").await;
        assert_eq!(RpcOutcome::none(), res);
        assert!(controller.disconnect(&Context::default(), "42", &env, "ids", &[]).await.is_ok());
        assert_eq!(2, metrics.counter(RPC_CANCELED).unwrap().value());
        for name in [RPC_FAILURES, RPC_TIMEOUTS, RPC_RETRIES] {
            assert_eq!(0, metrics.counter(name).unwrap().value(), "{name}");
        }
    }

    #[tokio::test]
    async fn a_remote_cancellation_is_a_failure() {
        let (controller, metrics) = controller(false);
        let res = controller.authenticate(&Context::default(), "42", &SessionEnv::default()).await;
        assert!(matches!(res.error, Some(RpcError::Status(RpcStatus { code: Code::Cancelled, .. }))));
        assert_eq!(0, metrics.counter(RPC_CANCELED).unwrap().value());
        assert_eq!(1, metrics.counter(RPC_FAILURES).unwrap().value());
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_during_a_retry_keeps_the_previous_error() {
        let (controller, metrics) = controller(true);
        let mut first = true;
        let res = controller
            .retry::<(), _, _>(
                &Context::default(),
                "42",
                "command",
                || (),
                |_, ctx, ()| {
                    let err = if std::mem::take(&mut first) {
                        ClientError::status(Code::Unavailable, "first")
                    } else {
                        ctx.cancel.cancel();
                        ClientError::status(Code::DeadlineExceeded, "request timeout")
                    };
                    Box::pin(async { Err(err) })
                },
            )
            .await;
        assert!(matches!(res, Err(CallError::Failed(RpcError::Status(RpcStatus { code: Code::Unavailable, .. })))));
        assert_eq!(1, metrics.counter(RPC_RETRIES).unwrap().value());
        assert_eq!(0, metrics.counter(RPC_TIMEOUTS).unwrap().value());
    }
}
