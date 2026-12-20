//! HTTP RPC transport (upstream `rpc/http.go`).
//!
//! Wire format (pinned by `tests/unit/rpc/http_test.rs` against the Go client):
//! `POST <host>/<connect|command|disconnect>`, `Content-Type: application/json`,
//! body = Go `encoding/json` of the protobuf struct (snake_case keys, empty values
//! omitted, enums as integers), `Authorization: Bearer <secret>` when configured,
//! and every metadata pair as an `X-Anycable-Meta-<key>` header and as an
//! `X-Cabby-Meta-<key>` one (D-132). Response statuses map to gRPC codes: 401
//! Unauthenticated, 400/422 InvalidArgument, 429 ResourceExhausted in dynamic mode,
//! other non-200 Unknown. Transport
//! errors are DeadlineExceeded when the context is done, Unauthenticated for
//! TLS failures, Unavailable otherwise. A response
//! body over `rpc.max_recv_size` (16 MiB by default) is Unknown, not retried,
//! and counts as a success for the circuit breaker (D-068). A request cancelled
//! because its session closed does not count for the circuit breaker (D-075).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use cabby_core::logger::{LogValuer, compact_value_bytes};
use cabby_core::{gojson, protos};
use http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue};
use serde::de::DeserializeOwned;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{BoxFuture, ClientError, ClientHelper, Code, Config, Context, RpcError, RpcService};
use crate::http_client::{HttpClient, Origin};

/// Idle keep-alive connections are dropped before typical server keep-alive
/// timeouts (e.g., Puma's `persistent_timeout`) close them.
const IDLE_CONN_TIMEOUT: Duration = Duration::from_secs(10);

// --- Circuit breaker (sony/gobreaker `TwoStepCircuitBreaker` with upstream settings) ---

const CB_MAX_REQUESTS: u32 = 5;
const CB_INTERVAL: Duration = Duration::from_secs(10);
const CB_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CbState {
    Closed,
    HalfOpen,
    Open,
}

#[derive(Debug, Default, Clone, Copy)]
struct Counts {
    requests: u32,
    total_successes: u32,
    total_failures: u32,
    consecutive_successes: u32,
    consecutive_failures: u32,
}

#[derive(Debug)]
struct Breaker {
    state: CbState,
    generation: u64,
    counts: Counts,
    expiry: Option<Instant>,
}

impl Breaker {
    fn new() -> Self {
        let mut b = Breaker { state: CbState::Closed, generation: 0, counts: Counts::default(), expiry: None };
        b.new_generation(Instant::now());
        b
    }

    fn ready_to_trip(c: &Counts) -> bool {
        c.requests >= 10 && f64::from(c.total_failures) / f64::from(c.requests) >= 0.8
    }

    fn new_generation(&mut self, now: Instant) {
        self.generation += 1;
        self.counts = Counts::default();
        self.expiry = match self.state {
            CbState::Closed => Some(now + CB_INTERVAL),
            CbState::Open => Some(now + CB_TIMEOUT),
            CbState::HalfOpen => None,
        };
    }

    fn set_state(&mut self, state: CbState, now: Instant) {
        if self.state == state {
            return;
        }
        self.state = state;
        self.new_generation(now);
        match state {
            CbState::Open => cb_logger().log(cabby_core::logger::Level::Warn, "circuit breaker is open", &[]),
            CbState::Closed => cb_logger().log(cabby_core::logger::Level::Info, "circuit breaker is closed", &[]),
            CbState::HalfOpen => {}
        }
    }

    fn current(&mut self, now: Instant) -> CbState {
        match self.state {
            CbState::Closed if self.expiry.is_some_and(|e| e <= now) => self.new_generation(now),
            CbState::Open if self.expiry.is_some_and(|e| e <= now) => self.set_state(CbState::HalfOpen, now),
            _ => {}
        }
        self.state
    }

    /// gobreaker `beforeRequest`: the generation to report to, or the refusal.
    fn allow(&mut self) -> Result<u64, &'static str> {
        let now = Instant::now();
        match self.current(now) {
            CbState::Open => return Err("circuit breaker is open"),
            CbState::HalfOpen if self.counts.requests >= CB_MAX_REQUESTS => return Err("too many requests"),
            _ => {}
        }
        self.counts.requests += 1;
        Ok(self.generation)
    }

    /// A request that says nothing about the application: it is not counted, and
    /// its half-open slot is free again (D-075).
    fn discard(&mut self, generation: u64) {
        self.current(Instant::now());
        if generation == self.generation {
            self.counts.requests -= 1;
        }
    }

    /// gobreaker `afterRequest`.
    fn done(&mut self, generation: u64, success: bool) {
        let now = Instant::now();
        let state = self.current(now);
        if generation != self.generation {
            return;
        }
        if success {
            let c = &mut self.counts;
            c.total_successes += 1;
            c.consecutive_successes += 1;
            c.consecutive_failures = 0;
            if state == CbState::HalfOpen && c.consecutive_successes >= CB_MAX_REQUESTS {
                self.set_state(CbState::Closed, now);
            }
        } else {
            match state {
                CbState::Closed => {
                    let c = &mut self.counts;
                    c.total_failures += 1;
                    c.consecutive_failures += 1;
                    c.consecutive_successes = 0;
                    if Self::ready_to_trip(c) {
                        self.set_state(CbState::Open, now);
                    }
                }
                CbState::HalfOpen => self.set_state(CbState::Open, now),
                CbState::Open => {}
            }
        }
    }
}

/// Upstream `slog.With("context", "cb", "name", name)`: the default logger,
/// so without the runner's `nodeid`.
fn cb_logger() -> cabby_core::logger::Logger {
    cabby_core::logger::Logger::root().with("context", "cb").with("name", "httrpc")
}

/// Reports a request's outcome to the breaker on drop (failure unless marked
/// successful, as upstream's deferred callback; also when the call is dropped).
/// A request cancelled because its session closed has no outcome (D-075).
struct CbGuard<'a> {
    breaker: &'a Mutex<Breaker>,
    cancel: &'a CancellationToken,
    generation: u64,
    success: bool,
}

impl Drop for CbGuard<'_> {
    fn drop(&mut self) {
        let mut breaker = lock(self.breaker);
        if !self.success && self.cancel.is_cancelled() {
            breaker.discard(self.generation);
        } else {
            breaker.done(self.generation, self.success);
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

// --- Service --------------------------------------------------------------------------

/// Calls the application over HTTP (upstream `HTTPService`). Keeps up to
/// `concurrency` idle keep-alive connections and guards calls with a circuit
/// breaker (opens after >= 10 requests in a 10s window with >= 80% failures).
pub struct HttpService {
    client: HttpClient,
    secret: Option<HeaderValue>,
    breaker: Mutex<Breaker>,
    dynamic_concurrency: bool,
}

impl std::fmt::Debug for HttpService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpService").field("url", &self.client.origin().raw()).finish_non_exhaustive()
    }
}

impl HttpService {
    pub fn new(config: &Config) -> Result<Self, RpcError> {
        let origin = Origin::parse(&config.host).map_err(RpcError::Other)?;
        // An https URL uses TLS with the TLS settings, enabled or not (D-209);
        // an http URL with TLS on is refused, whatever implementation the
        // settings name.
        if !origin.https && config.tls_enabled() {
            return Err(RpcError::Other(super::config::HTTP_HOST_WITH_TLS.to_owned()));
        }
        let tls = if origin.https { Some(config.client_tls(&[b"http/1.1"])?) } else { None };
        // Go's zero `MaxIdleConnsPerHost` means its default of 2. In dynamic mode,
        // keep enough idle slots for scaled-up concurrency without unbounded pooling.
        let max_idle = if config.dynamic_concurrency {
            let initial = if config.concurrency > 0 { config.concurrency } else { super::DEFAULT_RPC_CONCURRENCY };
            super::DynamicBarrier::http_pool_idle_limit(initial, config.max_concurrency)
        } else {
            usize::try_from(config.concurrency).ok().filter(|c| *c > 0).unwrap_or(2)
        };
        let timeout = u64::try_from(config.request_timeout).ok().filter(|t| *t > 0).map(Duration::from_millis);
        let secret = if config.secret.is_empty() {
            None
        } else {
            Some(
                HeaderValue::from_str(&format!("Bearer {}", config.secret))
                    .map_err(|e| RpcError::Other(format!("invalid HTTP RPC secret: {e}")))?,
            )
        };
        let max_recv = usize::try_from(config.max_recv_size).ok().filter(|n| *n > 0);
        let mut client = HttpClient::new(origin, tls, max_idle, IDLE_CONN_TIMEOUT, timeout);
        if let Some(limit) = max_recv {
            client = client.with_max_response_bytes(limit);
        }
        Ok(Self {
            client,
            secret,
            breaker: Mutex::new(Breaker::new()),
            dynamic_concurrency: config.dynamic_concurrency,
        })
    }

    /// Sends `HEAD` to the RPC URL on a connection opened as a call opens
    /// one, and returns the status of the answer, within `timeout`: whether
    /// the RPC application answers, without calling it (`cabby doctor`).
    pub async fn probe(&self, timeout: Duration) -> Result<u16, String> {
        tokio::time::timeout(timeout, self.client.probe())
            .await
            .unwrap_or_else(|_| Err(format!("no HTTP answer within {}", cabby_core::utils::go_duration(timeout))))
    }

    fn breaker_open(&self) -> bool {
        lock(&self.breaker).current(Instant::now()) == CbState::Open
    }

    pub(super) async fn perform<T: DeserializeOwned>(
        &self,
        ctx: &Context,
        path: &str,
        payload: Bytes,
    ) -> Result<T, ClientError> {
        let generation = lock(&self.breaker).allow().map_err(|e| ClientError::Other(e.to_owned()))?;
        let mut cb = CbGuard { breaker: &self.breaker, cancel: &ctx.cancel, generation, success: false };

        let mut headers: Vec<(HeaderName, HeaderValue)> = Vec::with_capacity(2 * ctx.metadata.len() + 2);
        headers.push((CONTENT_TYPE, HeaderValue::from_static("application/json")));
        if let Some(secret) = &self.secret {
            headers.push((AUTHORIZATION, secret.clone()));
        }
        for (i, (k, v)) in ctx.metadata.iter().enumerate() {
            // The first value of each key, as upstream (`v[0]`).
            if ctx.metadata[..i].iter().any(|(prev, _)| prev == k) {
                continue;
            }
            let Ok(value) = HeaderValue::from_str(v) else { continue };
            let (name, cabby) = match k.as_str() {
                "sid" => (HeaderName::from_static("x-anycable-meta-sid"), HeaderName::from_static("x-cabby-meta-sid")),
                "protov" => {
                    (HeaderName::from_static("x-anycable-meta-protov"), HeaderName::from_static("x-cabby-meta-protov"))
                }
                _ => {
                    let Ok(name) = HeaderName::try_from(format!("x-anycable-meta-{k}")) else { continue };
                    let Ok(cabby) = HeaderName::try_from(format!("x-cabby-meta-{k}")) else { continue };
                    (name, cabby)
                }
            };
            headers.push((name, value.clone()));
            headers.push((cabby, value));
        }

        let exchange = self.client.post(path, &headers, payload);
        // The request is abandoned (its connection dropped) when the context ends.
        let result = tokio::select! {
            biased;
            r = exchange => r.map_err(Some),
            _ = ctx.done() => Err(None),
        };

        let res = match result {
            Ok(res) => res,
            Err(None) => return Err(ClientError::status(Code::DeadlineExceeded, "request timeout")),
            Err(Some(_)) if ctx.err().is_some() => {
                return Err(ClientError::status(Code::DeadlineExceeded, "request timeout"));
            }
            // Handle TLS errors.
            Err(Some(err)) if err.tls || err.message.contains("tls:") => {
                return Err(ClientError::status(Code::Unauthenticated, err.message));
            }
            // The application answered, with too much: final, and a success
            // for the breaker.
            Err(Some(err)) if err.too_large => {
                cb.success = true;
                return Err(ClientError::status(Code::Unknown, err.message));
            }
            Err(Some(err)) => return Err(ClientError::status(Code::Unavailable, err.message)),
        };
        cb.success = true;
        drop(cb);

        let reason = || compact_value_bytes(&res.body).log_value().to_string();
        match res.status {
            200 => {}
            401 => return Err(ClientError::status(Code::Unauthenticated, "http returned 401")),
            403 if self.dynamic_concurrency => return Err(ClientError::status(Code::PermissionDenied, reason())),
            404 if self.dynamic_concurrency => return Err(ClientError::status(Code::NotFound, reason())),
            429 if self.dynamic_concurrency => return Err(ClientError::status(Code::ResourceExhausted, reason())),
            400 | 422 => return Err(ClientError::status(Code::InvalidArgument, reason())),
            _ => return Err(ClientError::status(Code::Unknown, reason())),
        }

        decode(&res.body)
    }
}

/// Decodes a JSON response the way Go's `json.Unmarshal` into the generated
/// struct treats it: unknown fields are ignored and `null` leaves a field unset.
fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, ClientError> {
    // Ordinary null fields are handled directly by the generated bindings.
    // Preserve last-key wins for duplicate fields and the existing diagnostic
    // on malformed responses.
    fn strip_nulls(v: &mut serde_json::Value) {
        match v {
            serde_json::Value::Object(map) => {
                map.retain(|_, v| !v.is_null());
                map.values_mut().for_each(strip_nulls);
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(strip_nulls),
            _ => {}
        }
    }
    match serde_json::from_slice::<T>(body) {
        Ok(v) => Ok(v),
        Err(first) => {
            let mut value: serde_json::Value =
                serde_json::from_slice(body).map_err(|_| ClientError::Other(first.to_string()))?;
            strip_nulls(&mut value);
            serde_json::from_value(value).map_err(|e| ClientError::Other(e.to_string()))
        }
    }
}

impl RpcService for HttpService {
    fn connect<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::ConnectionRequest,
    ) -> BoxFuture<'a, Result<protos::ConnectionResponse, ClientError>> {
        Box::pin(async move { self.perform(ctx, "connect", gojson::to_vec(&request).into()).await })
    }
    fn command<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::CommandMessage,
    ) -> BoxFuture<'a, Result<protos::CommandResponse, ClientError>> {
        Box::pin(async move { self.perform(ctx, "command", gojson::to_vec(&request).into()).await })
    }
    fn disconnect<'a>(
        &'a self,
        ctx: &'a Context,
        request: protos::DisconnectRequest,
    ) -> BoxFuture<'a, Result<protos::DisconnectResponse, ClientError>> {
        Box::pin(async move { self.perform(ctx, "disconnect", gojson::to_vec(&request).into()).await })
    }
}

/// Readiness of an [`HttpService`] (upstream `httpClientHelper`): not ready while
/// the circuit breaker is open.
#[derive(Debug)]
pub struct HttpClientHelper {
    service: Arc<HttpService>,
}

impl HttpClientHelper {
    pub fn new(service: Arc<HttpService>) -> Self {
        Self { service }
    }
}

impl ClientHelper for HttpClientHelper {
    fn ready(&self) -> Result<(), RpcError> {
        if self.service.breaker_open() {
            return Err(RpcError::Other("http rpc is temporarily unavailable".into()));
        }
        Ok(())
    }
    fn supports_active_conns(&self) -> bool {
        false
    }
    fn active_conns(&self) -> usize {
        0
    }
    fn close(&self) {
        self.service.client.close_idle();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> std::collections::HashMap<String, String> {
        pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
    }

    /// Request bodies are byte-identical to Go's `json.Marshal` of the generated
    /// structs: declaration order, `omitempty`, sorted map keys, HTML escaping,
    /// and `{}` for a present but empty message.
    #[test]
    fn request_bodies_match_go_encoding() {
        let msg = protos::CommandMessage {
            command: "subscribe".into(),
            identifier: "chat".into(),
            connection_identifiers: "user=1".into(),
            data: String::new(),
            env: Some(protos::Env {
                url: "ws://example.com/cable".into(),
                headers: map(&[("x-b", "<b>"), ("cookie", "a=b"), ("accept", "&")]),
                cstate: map(&[("_s_", "x")]),
                istate: Default::default(),
            }),
        };
        assert_eq!(
            r#"{"command":"subscribe","identifier":"chat","connection_identifiers":"user=1","env":{"url":"ws://example.com/cable","headers":{"accept":"{U}0026","cookie":"a=b","x-b":"{U}003cb{U}003e"},"cstate":{"_s_":"x"}}}"#
                .replace("{U}", &format!("{}u", '\\')),
            gojson::to_string(&msg)
        );
        assert_eq!("{}", gojson::to_string(&protos::ConnectionRequest::default()));
        assert_eq!(r#"{"env":{}}"#, gojson::to_string(&protos::ConnectionRequest { env: Some(Default::default()) }));
    }

    #[test]
    fn decodes_go_style_replies() {
        let r: protos::CommandResponse =
            decode(br#"{"status":1,"streams":null,"unknown":true,"env":{"cstate":{"a":"b"}}}"#).expect("decoded");
        assert_eq!(1, r.status);
        assert!(r.streams.is_empty());
        assert_eq!(Some("b"), r.env.as_ref().and_then(|e| e.cstate.get("a")).map(String::as_str));
    }

    #[test]
    fn null_response_fields_decode_without_a_value_tree() {
        let raw = br#"{"status":null,"disconnect":null,"stop_streams":null,"streams":null,
          "transmissions":null,"stopped_streams":null,"error_msg":null,
          "env":{"cstate":{"keep":"x","omit":null},"istate":null},
          "presence":{"type":null,"id":null,"info":null,"ttl":null}}"#;
        let response: protos::CommandResponse = serde_json::from_slice(raw).unwrap();
        assert_eq!(
            response,
            protos::CommandResponse {
                env: Some(protos::EnvResponse { cstate: map(&[("keep", "x")]), ..Default::default() }),
                presence: Some(Default::default()),
                ..Default::default()
            }
        );
        assert_eq!(decode::<protos::CommandResponse>(raw).unwrap(), response);
        let connect: protos::ConnectionResponse =
            serde_json::from_str(r#"{"identifiers":null,"transmissions":null,"env":null}"#).unwrap();
        assert_eq!(connect, protos::ConnectionResponse::default());
        let disconnect: protos::DisconnectResponse =
            serde_json::from_str(r#"{"status":null,"error_msg":null}"#).unwrap();
        assert_eq!(disconnect, protos::DisconnectResponse::default());
        assert!(decode::<protos::CommandResponse>(br#"{"streams":[null]}"#).is_err());
        assert_eq!(decode::<protos::CommandResponse>(br#"{"status":2,"status":1}"#).unwrap().status, 1);
    }

    #[test]
    fn breaker_opens_at_ten_requests_with_eighty_percent_failures() {
        let mut b = Breaker::new();
        for i in 0..9 {
            let g = b.allow().expect("closed");
            b.done(g, i < 1);
        }
        // 9 requests, 8 failures: not yet (fewer than 10 requests).
        assert_eq!(CbState::Closed, b.current(Instant::now()));
        let g = b.allow().expect("closed");
        b.done(g, false);
        assert_eq!(CbState::Open, b.current(Instant::now()));
        assert_eq!(Err("circuit breaker is open"), b.allow());
    }

    fn service(addr: std::net::SocketAddr, max_recv_size: i64) -> HttpService {
        let mut config = Config::new();
        config.host = format!("http://{addr}");
        config.max_recv_size = max_recv_size;
        HttpService::new(&config).expect("a service")
    }

    /// Pins D-068: `rpc.max_recv_size` bounds HTTP RPC responses: a body of
    /// exactly the limit is decoded, one byte more fails.
    #[tokio::test]
    async fn deviation_d068_max_recv_size_bounds_http_rpc_responses() {
        use crate::http_client::dial_error_tests::{serve_forever, with_length};

        let body = br#"{"status":1}    "#; // 16 bytes
        let addr = serve_forever(with_length(body)).await;
        let ok: protos::CommandResponse = service(addr, 16)
            .perform(&Context::default(), "command", Bytes::from_static(b"{}"))
            .await
            .expect("at the limit");
        assert_eq!(1, ok.status);

        let err = service(addr, 15)
            .perform::<protos::CommandResponse>(&Context::default(), "command", Bytes::from_static(b"{}"))
            .await
            .expect_err("over the limit");
        assert!(err.to_string().contains("response body exceeds limit of 15 bytes"), "{err}");

        let default: protos::CommandResponse = service(addr, 0)
            .perform(&Context::default(), "command", Bytes::from_static(b"{}"))
            .await
            .expect("16 MiB by default");
        assert_eq!(1, default.status);
    }

    /// An HTTPS server with the self-signed `server.crt` (for `localhost`)
    /// that answers every request with `{"status":1}`.
    async fn serve_self_signed() -> std::net::SocketAddr {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
        let cert = CertificateDer::from_pem_file(format!("{fixtures}/server.crt")).unwrap();
        let key = PrivateKeyDer::from_pem_file(format!("{fixtures}/server.key")).unwrap();
        let server = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(sock).await else { return };
                    let (mut buf, mut seen) = ([0u8; 4096], Vec::new());
                    while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                        match tls.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => seen.extend_from_slice(&buf[..n]),
                        }
                    }
                    let body = br#"{"status":1}"#;
                    let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                    let _ = tls.write_all(&[head.as_bytes(), body].concat()).await;
                    let _ = tls.shutdown().await;
                });
            }
        });
        addr
    }

    /// A probe sends `HEAD` to the RPC URL and returns the answer's status;
    /// a closed port fails it with the dial error, a server that does not
    /// answer within the limit fails it too.
    #[tokio::test]
    async fn a_probe_waits_for_an_http_answer() {
        use tokio::io::AsyncReadExt as _;
        let service = |addr| HttpService::new(&Config { host: format!("http://{addr}/_anycable"), ..Config::new() });
        let answering = crate::http_client::dial_error_tests::serve_forever(
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec(),
        )
        .await;
        assert_eq!(Ok(404), service(answering).unwrap().probe(Duration::from_secs(5)).await);

        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let err = service(closed).unwrap().probe(Duration::from_secs(5)).await.expect_err("a closed port");
        assert!(err.starts_with(&format!("dial tcp {closed}: ")), "{err}");

        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let err = service(silent.local_addr().unwrap()).unwrap().probe(Duration::from_millis(300)).await;
        assert_eq!(Err("no HTTP answer within 300ms".to_owned()), err);
        // The probe that ran out of time closed its connection.
        let (mut conn, _) = silent.accept().await.unwrap();
        let mut buf = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(2), conn.read_to_end(&mut buf)).await;
        assert!(read.is_ok_and(|r| r.is_ok()), "the connection stays open");
        assert!(buf.starts_with(b"HEAD /_anycable HTTP/1.1"), "{}", String::from_utf8_lossy(&buf));
    }

    /// Pins D-209: an `https://` host follows `tls_verify` without
    /// `enable_tls`: with `tls_verify = false` a server whose certificate is
    /// not trusted is called; with the default, it is refused.
    #[tokio::test]
    async fn deviation_d209_an_https_host_follows_tls_verify() {
        let addr = serve_self_signed().await;
        let call = |tls_verify: bool| {
            let mut config = Config::new();
            config.host = format!("https://localhost:{}", addr.port());
            config.tls_verify = tls_verify;
            let service = HttpService::new(&config).expect("a service");
            async move {
                service
                    .perform::<protos::CommandResponse>(&Context::default(), "command", Bytes::from_static(b"{}"))
                    .await
            }
        };
        let unverified = call(false).await.expect("tls_verify = false calls a server that is not trusted");
        assert_eq!(1, unverified.status);
        let err = call(true).await.expect_err("an untrusted certificate is refused by default");
        assert!(matches!(&err, ClientError::Status(s) if s.code == Code::Unauthenticated), "{err}");
    }

    /// A `/` in the password of an `https://` host ends its authority early:
    /// the host and port read from it may be part of the password, so a
    /// failed TLS handshake names neither.
    #[tokio::test]
    async fn a_failed_handshake_of_a_url_cut_short_names_no_host() {
        let addr = serve_self_signed().await;
        let config = Config { host: format!("https://localhost:{}/x@host/rpc", addr.port()), ..Config::new() };
        let service = HttpService::new(&config).expect("a service");
        let probed = service.probe(Duration::from_secs(5)).await.expect_err("an untrusted certificate");
        assert!(probed.starts_with("tls: the handshake failed (if the URL's password"), "{probed}");
        let err =
            service.perform::<protos::CommandResponse>(&Context::default(), "command", Bytes::from_static(b"{}")).await;
        let err = err.expect_err("an untrusted certificate").to_string();
        assert!(err.contains("tls: the handshake failed"), "{err}");
        assert!(!err.contains("localhost") && !err.contains(&addr.port().to_string()), "{err}");
    }

    /// Pins D-209 for embedders: an `http://` host with TLS on is refused
    /// when the service is built, as at startup.
    #[test]
    fn deviation_d209_an_http_host_with_tls_is_refused() {
        let config = Config { host: "http://localhost:3000/rpc".into(), enable_tls: true, ..Config::new() };
        let err = HttpService::new(&config).expect_err("refused");
        assert!(err.to_string().starts_with("--rpc_host is an http:// URL, but RPC TLS is on"), "{err}");
        // Whatever implementation the settings name.
        let grpc = Config { implementation: "grpc".into(), ..config };
        let err = HttpService::new(&grpc).expect_err("refused");
        assert!(err.to_string().starts_with("--rpc_host is an http:// URL, but RPC TLS is on"), "{err}");
    }

    /// Pins D-132: every metadata pair is sent as `x-cabby-meta-<key>` and as
    /// `x-anycable-meta-<key>`, both with the first value of the key; the
    /// other headers are as before.
    #[tokio::test]
    async fn deviation_d132_metadata_is_sent_under_both_prefixes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let head = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("a request");
            let mut seen = Vec::new();
            let mut buf = [0u8; 4096];
            while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = sock.read(&mut buf).await.expect("read");
                assert_ne!(0, n, "the request head ends");
                seen.extend_from_slice(&buf[..n]);
            }
            let body = br#"{"status":1}"#;
            let reply = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            sock.write_all(&[reply.as_bytes(), body].concat()).await.expect("reply");
            String::from_utf8(seen).expect("ASCII head")
        });

        let metadata = vec![("sid".into(), "s1".into()), ("protov".into(), "v1".into()), ("sid".into(), "s2".into())];
        let ctx = Context { metadata, ..Context::default() };
        let _: protos::CommandResponse =
            service(addr, 0).perform(&ctx, "command", Bytes::from_static(b"{}")).await.expect("reply");

        let head = head.await.expect("the head").to_ascii_lowercase();
        let mut meta: Vec<&str> = head.split("\r\n").filter(|l| l.contains("-meta-")).collect();
        meta.sort_unstable();
        assert_eq!(
            vec![
                "x-anycable-meta-protov: v1",
                "x-anycable-meta-sid: s1",
                "x-cabby-meta-protov: v1",
                "x-cabby-meta-sid: s1"
            ],
            meta,
            "{head}"
        );
        assert!(head.contains("\r\ncontent-type: application/json\r\n"), "{head}");
    }

    /// An oversized response is not retried (its code is neither Unavailable
    /// nor ResourceExhausted) and counts as a success for the circuit breaker:
    /// the application answered.
    #[tokio::test]
    async fn an_oversized_response_is_final_and_keeps_the_breaker_closed() {
        use crate::http_client::dial_error_tests::{serve_forever, with_length};

        let addr = serve_forever(with_length(&[b' '; 64])).await;
        let service = service(addr, 16);
        for _ in 0..20 {
            match service
                .perform::<protos::CommandResponse>(&Context::default(), "command", Bytes::from_static(b"{}"))
                .await
            {
                Err(ClientError::Status(status)) => assert_eq!(Code::Unknown, status.code, "{}", status.message),
                other => panic!("expected a status error, got {other:?}"),
            }
        }
        assert!(!service.breaker_open(), "20 oversized responses leave the breaker closed");
    }

    /// A server that accepts connections and never answers.
    async fn silent() -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let mut conns = Vec::new();
            while let Ok((conn, _)) = listener.accept().await {
                conns.push(conn);
            }
        });
        addr
    }

    /// Pins D-075: requests cancelled because their session closed do not count
    /// for the circuit breaker; requests that time out do.
    #[tokio::test]
    async fn deviation_d075_cancelled_requests_do_not_count_for_the_breaker() {
        async fn call(service: &HttpService, ctx: &Context) {
            let res =
                ctx.bound(service.perform::<protos::CommandResponse>(ctx, "command", Bytes::from_static(b"{}"))).await;
            assert!(res.is_err());
        }

        let service = service(silent().await, 0);
        for _ in 0..20 {
            let ctx = Context::default();
            let cancel = ctx.cancel.clone();
            tokio::join!(call(&service, &ctx), async {
                tokio::task::yield_now().await;
                cancel.cancel();
            });
        }
        assert_eq!(0, lock(&service.breaker).counts.requests);
        assert!(!service.breaker_open(), "20 cancelled requests leave the breaker closed");

        for _ in 0..10 {
            call(&service, &Context::default().with_timeout(Duration::from_millis(10))).await;
        }
        assert!(service.breaker_open(), "10 requests that timed out open it");
    }

    /// Pins D-075: a cancelled request gives its half-open slot back.
    #[tokio::test(start_paused = true)]
    async fn deviation_d075_a_cancelled_request_frees_its_half_open_slot() {
        let mut b = Breaker::new();
        for _ in 0..10 {
            let g = b.allow().expect("closed");
            b.done(g, false);
        }
        assert_eq!(CbState::Open, b.current(Instant::now()));
        tokio::time::advance(CB_TIMEOUT).await;

        for _ in 0..2 * CB_MAX_REQUESTS {
            let g = b.allow().expect("half-open");
            b.discard(g);
        }
        for _ in 0..CB_MAX_REQUESTS {
            let g = b.allow().expect("half-open");
            b.done(g, true);
        }
        assert_eq!(CbState::Closed, b.current(Instant::now()));
    }

    /// Pins D-075: a cancelled request is taken off the counts it was added to,
    /// not off those of a later generation.
    #[tokio::test(start_paused = true)]
    async fn deviation_d075_a_cancelled_request_does_not_change_a_later_generation() {
        let mut b = Breaker::new();
        let old = b.allow().expect("closed");
        tokio::time::advance(CB_INTERVAL).await;
        let new = b.allow().expect("closed");
        assert_ne!(old, new);

        b.discard(old);
        assert_eq!(1, b.counts.requests);
        b.discard(new);
        assert_eq!(0, b.counts.requests);
    }

    /// Pins D-075: a request that succeeded is counted as a success, also when
    /// its session closed meanwhile.
    #[test]
    fn deviation_d075_a_request_that_succeeded_while_cancelled_is_a_success() {
        let breaker = Mutex::new(Breaker::new());
        let cancel = CancellationToken::new();
        for (success, requests) in [(true, 1), (false, 1)] {
            let generation = lock(&breaker).allow().expect("closed");
            let guard = CbGuard { breaker: &breaker, cancel: &cancel, generation, success };
            cancel.cancel();
            drop(guard);
            let counts = lock(&breaker).counts;
            assert_eq!((requests, 1, 0), (counts.requests, counts.total_successes, counts.total_failures));
        }
    }
}
