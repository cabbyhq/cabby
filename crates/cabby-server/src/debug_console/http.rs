//! The console's page and API. Every response goes through
//! [`Console::serve`], which adds the same security headers to all of them.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use cabby_core::broker::PresenceInfoOptions;
use cabby_core::common::StreamMessage;
use cabby_core::gojson::canonical;
use cabby_core::logger::Logger;
use cabby_core::{log_info, log_warn};
use http::header::{
    ALLOW, CACHE_CONTROL, CONNECTION, CONTENT_LENGTH, CONTENT_SECURITY_POLICY, CONTENT_TYPE, REFERRER_POLICY,
    RETRY_AFTER, SET_COOKIE, X_CONTENT_TYPE_OPTIONS,
};
use http::{HeaderMap, HeaderValue, Method, request::Parts};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast};
use tokio_util::sync::CancellationToken;

use super::auth::{self, Attempt, Credentials, Failures, HostPort, HostRule, SESSION_TTL, SignedIn};
use super::{Config, Cursor, DebugEvent, DebugTape, Followed};
use crate::metrics::Metrics;
use crate::node::Node;
use crate::pusher::users;
use crate::server::{self, BODY_READ_TIMEOUT, BodyError, HttpServer, Request, Response, conn_info, full};
use crate::sse::node_call;

const INDEX: &str = include_str!("assets/index.html");
const CSS: &str = include_str!("assets/app.css");
const JS: &str = include_str!("assets/app.js");

const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; \
                   base-uri 'none'; frame-ancestors 'none'; form-action 'self'";

const MAX_LOGIN_BODY: u64 = 4 * 1024;
const MAX_PUBLISH_BODY: u64 = 64 * 1024;
/// Live feeds open at once.
pub(super) const MAX_LIVE_FEEDS: usize = 16;
pub(super) const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(2);
/// Streams a listing returns: by default, and at most.
const STREAMS: (usize, usize) = (100, 200);
/// Events a request returns: by default, and at most.
const EVENTS: (usize, usize) = (100, 1000);
const MAX_PRESENCE_RECORDS: usize = 1000;
/// Presence queries running at once, with those whose client no longer waits.
const MAX_PRESENCE_QUERIES: usize = 8;
/// How long a request waits for a read of the node or its broker.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

/// What the snapshot says about the configuration.
pub(crate) struct Facts {
    pub protocols: Vec<&'static str>,
    pub broker: String,
    pub pubsub: String,
    pub broadcast_adapters: Vec<String>,
    pub pusher: bool,
    pub webhooks: bool,
}

pub(crate) struct Console {
    node: Arc<Node>,
    tape: Arc<DebugTape>,
    metrics: Arc<Metrics>,
    facts: Facts,
    path: String,
    index: Bytes,
    hosts: HostRule,
    credentials: Credentials,
    failures: Failures,
    /// Whether the listener uses TLS: the cookie is then `Secure`.
    secure: bool,
    feeds: Arc<Semaphore>,
    presence_queries: Arc<Semaphore>,
    /// Cancelled when the listener stops.
    stopping: CancellationToken,
    started: Instant,
    log: Logger,
}

/// An error answer: a status, a message for the client and perhaps a header.
struct Refusal {
    status: u16,
    message: String,
    header: Option<(http::HeaderName, HeaderValue)>,
}

fn refuse(status: u16, message: impl Into<String>) -> Refusal {
    Refusal { status, message: message.into(), header: None }
}

impl Refusal {
    fn with(self, name: http::HeaderName, value: HeaderValue) -> Self {
        Self { header: Some((name, value)), ..self }
    }
}

impl From<Refusal> for Response {
    fn from(refusal: Refusal) -> Self {
        let resp = json_response(refusal.status, &json!({ "error": refusal.message }));
        match refusal.header {
            Some((name, value)) => with_header(resp, name, value),
            None => resp,
        }
    }
}

/// Cancelled when the client of `req` leaves.
fn closed(req: &Request) -> CancellationToken {
    server::client_closed(req).unwrap_or_default()
}

fn json_response(status: u16, value: &Value) -> Response {
    let mut resp = content("application/json", value.to_string());
    *resp.status_mut() = http::StatusCode::from_u16(status).expect("a valid status");
    resp
}

fn content(kind: &'static str, body: impl Into<Bytes>) -> Response {
    let body = body.into();
    let length = HeaderValue::from(body.len());
    let mut resp = http::Response::new(full(body));
    resp.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(kind));
    with_header(resp, CONTENT_LENGTH, length)
}

fn with_header(mut resp: Response, name: http::HeaderName, value: HeaderValue) -> Response {
    resp.headers_mut().insert(name, value);
    resp
}

/// The number in a query parameter, `None` without it.
fn number(target: &str, name: &str) -> Result<Option<u64>, Refusal> {
    match server::query_param(target, name).as_str() {
        "" => Ok(None),
        text => text.parse().map(Some).map_err(|_| refuse(400, format!("{name} must be a number"))),
    }
}

/// The `after` query parameter, `None` without it.
fn after(target: &str) -> Result<Option<Cursor>, Refusal> {
    match server::query_param(target, "after").as_str() {
        "" => Ok(None),
        text => Cursor::parse(text).map(Some).ok_or_else(|| refuse(400, "after must be an event ID")),
    }
}

fn limit(target: &str, (default, max): (usize, usize)) -> Result<usize, Refusal> {
    let limit = number(target, "limit")?;
    Ok(limit.map_or(default, |n| usize::try_from(n).unwrap_or(usize::MAX)).clamp(1, max))
}

/// `body` within `limit`, or the answer when it cannot be read.
async fn read(body: hyper::body::Incoming, limit: u64) -> Result<Bytes, Refusal> {
    server::read_body_within(body, Some(limit), BODY_READ_TIMEOUT).await.map_err(|e| match e {
        BodyError::TooLarge(_) => refuse(413, format!("the request body is over {limit} bytes")),
        BodyError::Read(_) => {
            refuse(400, "the request body could not be read").with(CONNECTION, HeaderValue::from_static("close"))
        }
    })
}

/// The `secret` of a sign-in, from a JSON or a form body.
fn login_secret(headers: &HeaderMap, body: &[u8]) -> Option<Vec<u8>> {
    let form = headers
        .get(CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().to_ascii_lowercase().starts_with(b"application/x-www-form-urlencoded"));
    if form {
        return server::query_get(std::str::from_utf8(body).ok()?, "secret");
    }
    #[derive(Deserialize)]
    struct Login {
        secret: String,
    }
    serde_json::from_slice::<Login>(body).ok().map(|login| login.secret.into_bytes())
}

/// Runs `call`, which may wait for a lock or the network, away from the HTTP
/// executor. Gives up after `limit`, or when the client leaves (`closed`); a
/// call that has not started by then never does. One that has runs to its end
/// and keeps its `slot` until then.
async fn read_within<R: Send + 'static>(
    closed: &CancellationToken,
    limit: Duration,
    slot: Option<OwnedSemaphorePermit>,
    call: impl FnOnce() -> R + Send + 'static,
) -> Result<R, Refusal> {
    // No one reads this answer.
    let left = || refuse(503, "the client left");
    let abandoned = closed.child_token();
    let _guard = abandoned.clone().drop_guard();
    let done = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        (!abandoned.is_cancelled()).then(call)
    });
    tokio::select! {
        biased;
        () = closed.cancelled() => Err(left()),
        done = tokio::time::timeout(limit, done) => match done {
            Ok(Ok(Some(result))) => Ok(result),
            Ok(Ok(None)) => Err(left()),
            Ok(Err(_)) => Err(refuse(500, "the request failed")),
            Err(_) => Err(refuse(504, format!("no answer within {} seconds", limit.as_secs()))),
        },
    }
}

/// The `Set-Cookie` value of a session; with `max_age` 0 the browser drops it.
pub(super) fn session_cookie(name: &str, path: &str, value: &str, max_age: u64, secure: bool) -> HeaderValue {
    let secure = if secure { "; Secure" } else { "" };
    let cookie = format!("{name}={value}; Path={path}; Max-Age={max_age}; HttpOnly; SameSite=Strict{secure}");
    HeaderValue::try_from(cookie).expect("the path and the value are ASCII")
}

/// A test event (`POST <path>/api/publish`); `data` is JSON text with each
/// number kept as the console sent it.
#[derive(Debug, PartialEq)]
enum TestEvent {
    Pusher { channel: String, event: String, data: String },
    Stream { stream: String, data: String },
}

impl TestEvent {
    fn parse(body: &[u8]) -> Result<Self, String> {
        let Ok(Value::Object(fields)) = serde_json::from_slice(body) else {
            return Err("a JSON object is required".into());
        };
        let whole = std::str::from_utf8(body).ok().and_then(canonical::encode_plain).unwrap_or_default();
        let text = |name: &str| {
            let value = fields.get(name).and_then(Value::as_str).filter(|v| !v.is_empty());
            value.map(str::to_owned).ok_or_else(|| format!("{name} must be a non-empty string"))
        };
        let mode = text("mode")?;
        let (channel, event) = match mode.as_str() {
            "pusher" => (text("channel")?, text("event")?),
            "stream" => (text("stream")?, String::new()),
            _ => return Err("mode must be pusher or stream".into()),
        };
        let data = canonical::member(&whole, "data").ok_or("data is required")?.to_owned();
        Ok(match mode.as_str() {
            "pusher" => Self::Pusher { channel, event, data },
            _ => Self::Stream { stream: channel, data },
        })
    }
}

impl Console {
    /// Mounts the console on `server`, whose setting for its host is
    /// `listen_host` and which listens on `port`.
    pub(crate) fn mount(
        c: &Config,
        (server, listen_host, port): (&HttpServer, &str, u16),
        (node, tape, metrics): (Arc<Node>, Arc<DebugTape>, Arc<Metrics>),
        facts: Facts,
    ) -> Result<(), String> {
        let console = Arc::new(Self {
            node,
            tape,
            metrics,
            facts,
            path: c.path.clone(),
            index: INDEX.replace("{{base}}", &c.path).into(),
            hosts: HostRule::new(auth::parse_hosts(&c.allowed_hosts)?, listen_host, port),
            credentials: Credentials::new(&c.secret)?,
            failures: Failures::default(),
            secure: server.secured(),
            feeds: Arc::new(Semaphore::new(MAX_LIVE_FEEDS)),
            presence_queries: Arc::new(Semaphore::new(MAX_PRESENCE_QUERIES)),
            stopping: server.shutdown_token(),
            started: Instant::now(),
            log: Logger::default().with("context", "debug_console"),
        });
        console.tape.start_writer(console.stopping.clone());
        let handler: Arc<dyn server::Handler> = Arc::new(move |req: Request| Arc::clone(&console).serve(req));
        server.setup_handler_arc(&c.path, Arc::clone(&handler));
        server.setup_handler_arc(&format!("{}/*", c.path), handler);
        Ok(())
    }

    async fn serve(self: Arc<Self>, req: Request) -> Response {
        let mut resp = self.route(req).await.unwrap_or_else(Response::from);
        let headers = resp.headers_mut();
        for (name, value) in [
            (CONTENT_SECURITY_POLICY, CSP),
            (X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (REFERRER_POLICY, "no-referrer"),
            (CACHE_CONTROL, "no-store"),
        ] {
            headers.insert(name, HeaderValue::from_static(value));
        }
        resp
    }

    async fn route(self: &Arc<Self>, req: Request) -> Result<Response, Refusal> {
        let Some(host) = self.hosts.check(req.headers()) else {
            return Err(refuse(403, "this Host is not allowed (see --debug_console_allowed_hosts)"));
        };
        let path = req.uri().path().strip_prefix(self.path.as_str()).unwrap_or_default().to_owned();
        let acts = req.method() == Method::POST || path == "/api/stream";
        if acts && !auth::same_site(req.headers(), &host) {
            return Err(refuse(403, "cross-origin requests are not allowed"));
        }
        let signed_in = if path.starts_with("/api/") { Some(self.sign_in(&req, &host)?) } else { None };

        let methods = match path.as_str() {
            "" | "/" | "/app.css" | "/app.js" => &[Method::GET, Method::HEAD][..],
            "/login" | "/logout" | "/api/publish" => &[Method::POST],
            "/api/snapshot" | "/api/streams" | "/api/streams/presence" | "/api/events" | "/api/stream" => {
                &[Method::GET]
            }
            _ => return Err(refuse(404, "not found")),
        };
        if !methods.contains(req.method()) {
            let allow = methods.iter().map(Method::as_str).collect::<Vec<_>>().join(", ");
            let allow = HeaderValue::try_from(allow).expect("method names");
            return Err(refuse(405, "method not allowed").with(ALLOW, allow));
        }
        let target = req.uri().path_and_query().map_or("", |pq| pq.as_str()).to_owned();
        match path.as_str() {
            "/app.css" => Ok(content("text/css; charset=utf-8", CSS)),
            "/app.js" => Ok(content("text/javascript; charset=utf-8", JS)),
            "/login" => self.login(req, &host).await,
            "/logout" => Ok(self.logout(&req, &host)),
            "/api/snapshot" => Ok(json_response(200, &self.snapshot(&closed(&req)).await?)),
            "/api/streams" => self.streams(&req, &target).await,
            "/api/streams/presence" => self.presence(&req, &target).await,
            "/api/events" => self.events(&target),
            "/api/stream" => self.live(&req, &target, signed_in),
            "/api/publish" => self.publish(req.into_body()).await,
            _ => Ok(content("text/html; charset=utf-8", self.index.clone())),
        }
    }

    // --- Sign-in -------------------------------------------------------------

    /// Who the request is from: its session cookie or its bearer token.
    fn sign_in(&self, req: &Request, host: &HostPort) -> Result<SignedIn, Refusal> {
        if let Some(session) = self.credentials.session(req.headers(), &host.cookie_name(), auth::unix_now()) {
            return Ok(SignedIn::Cookie(session));
        }
        let Some(token) = auth::bearer(req.headers()) else { return Err(refuse(401, "sign in first")) };
        let ip = conn_info(req).remote_addr.map(|a| a.ip());
        self.check_secret(ip, token).map(|()| SignedIn::Bearer)
    }

    /// Checks a secret, unless its client failed too often.
    fn check_secret(&self, ip: Option<IpAddr>, secret: &[u8]) -> Result<(), Refusal> {
        let from = || ip.map(|ip| ip.to_string()).unwrap_or_default();
        match self.failures.attempt(ip, Instant::now(), || self.credentials.is_secret(secret)) {
            Attempt::Accepted => Ok(()),
            Attempt::Refused => {
                log_warn!(self.log, "debug console sign-in refused: wrong secret", "remote_addr" => from());
                Err(refuse(401, "wrong secret"))
            }
            Attempt::Limited(left) => {
                let seconds = HeaderValue::from(left.as_secs() + 1);
                Err(refuse(429, "too many failed sign-ins: try again later").with(RETRY_AFTER, seconds))
            }
        }
    }

    /// The answer to a sign-in or sign-out, which sets the cookie.
    fn signed(&self, host: &HostPort, cookie: &str, max_age: u64) -> Response {
        let cookie = session_cookie(&host.cookie_name(), &self.path, cookie, max_age, self.secure);
        with_header(json_response(200, &json!({ "ok": true })), SET_COOKIE, cookie)
    }

    fn logout(&self, req: &Request, host: &HostPort) -> Response {
        let now = auth::unix_now();
        if let Some(session) = self.credentials.session(req.headers(), &host.cookie_name(), now) {
            self.credentials.sign_out(session, now);
        }
        self.signed(host, "", 0)
    }

    async fn login(&self, req: Request, host: &HostPort) -> Result<Response, Refusal> {
        let ip = conn_info(&req).remote_addr.map(|a| a.ip());
        let (Parts { headers, .. }, body) = req.into_parts();
        let body = read(body, MAX_LOGIN_BODY).await?;
        let secret = login_secret(&headers, &body).ok_or_else(|| refuse(400, "a secret is required"))?;
        self.check_secret(ip, &secret)?;
        log_info!(self.log, "debug console sign-in", "remote_addr" => ip.map(|ip| ip.to_string()).unwrap_or_default());
        Ok(self.signed(host, &self.credentials.cookie(auth::unix_now()), SESSION_TTL.as_secs()))
    }

    // --- API -----------------------------------------------------------------

    async fn snapshot(self: &Arc<Self>, closed: &CancellationToken) -> Result<Value, Refusal> {
        let console = Arc::clone(self);
        read_within(closed, READ_TIMEOUT, None, move || console.read_snapshot()).await
    }

    /// The node at this moment. The gauges are refreshed on an interval of
    /// their own, so the client and stream counts are read here.
    fn read_snapshot(&self) -> Value {
        let mut counters = serde_json::Map::new();
        self.metrics.each_counter(&mut |c| {
            counters.insert(c.name().to_owned(), c.value().into());
        });
        let mut labeled = serde_json::Map::new();
        self.metrics.each_labeled_counter(&mut |c| {
            let series: serde_json::Map<_, _> =
                c.series().map(|(label, c)| (label.to_owned(), c.value().into())).collect();
            labeled.insert(c.name().to_owned(), series.into());
        });
        let mut gauges = serde_json::Map::new();
        self.metrics.each_gauge(&mut |g| {
            gauges.insert(g.name().to_owned(), g.value().into());
        });
        let (hub, f) = (self.node.hub(), &self.facts);
        let (oldest, last) = self.tape.range();
        json!({
            "version": crate::version::label(),
            "node_id": self.node.id(),
            "uptime_seconds": self.started.elapsed().as_secs(),
            "clients": hub.size(),
            "streams": hub.streams_size(),
            "counters": counters,
            "labeled_counters": labeled,
            "gauges": gauges,
            "protocols": f.protocols,
            "broker": f.broker,
            "pubsub": f.pubsub,
            "broadcast_adapters": f.broadcast_adapters,
            "pusher": f.pusher,
            "webhooks": f.webhooks,
            "presence": self.node.broker().supports_presence(),
            "run_id": self.tape.run_id(),
            "events": {
                "oldest_id": oldest,
                "last_id": last,
                "capacity": self.tape.capacity(),
                "dropped": self.tape.dropped(),
            },
            "live_feeds": MAX_LIVE_FEEDS - self.feeds.available_permits(),
            "max_live_feeds": MAX_LIVE_FEEDS,
        })
    }

    async fn streams(&self, req: &Request, target: &str) -> Result<Response, Refusal> {
        let prefix = server::query_param_utf8(target, "prefix").map_err(|e| refuse(400, e.to_string()))?;
        let limit = limit(target, STREAMS)?;
        let node = Arc::clone(&self.node);
        // The streams of Pusher users take no event by their name (D-251).
        let listed = move |stream: &str| stream.starts_with(prefix.as_str()) && !users::is_user_stream(stream);
        let list = move || node.hub().active_streams(listed, limit, crate::pusher::is_pusher_identifier);
        let (streams, total) = read_within(&closed(req), READ_TIMEOUT, None, list).await?;
        let streams: Vec<_> = streams
            .into_iter()
            .map(|s| {
                let kind = if s.identifier_matches { "pusher" } else { "stream" };
                json!({ "stream": s.stream, "kind": kind, "subscribers": s.sessions })
            })
            .collect();
        Ok(json_response(200, &json!({ "streams": streams, "total": total })))
    }

    /// The presence of a stream, which the broker may read over the network.
    async fn presence(&self, req: &Request, target: &str) -> Result<Response, Refusal> {
        let stream = server::query_param_utf8(target, "stream").map_err(|e| refuse(400, e.to_string()))?;
        if stream.is_empty() {
            return Err(refuse(400, "a stream is required"));
        }
        let broker = self.node.broker();
        if !broker.supports_presence() {
            return Err(refuse(501, "the broker does not support presence"));
        }
        let slot = Arc::clone(&self.presence_queries).try_acquire_owned().map_err(|_| {
            refuse(503, format!("{MAX_PRESENCE_QUERIES} presence queries are running: try again later"))
        })?;
        let name = stream.clone();
        let query = move || broker.presence_info(&name, Some(&PresenceInfoOptions::new()));
        let info = read_within(&closed(req), READ_TIMEOUT, Some(slot), query)
            .await?
            .map_err(|e| refuse(502, format!("failed to get presence: {}", e.message)))?;
        let truncated = info.records.len() > MAX_PRESENCE_RECORDS;
        let records: Vec<_> = info
            .records
            .into_iter()
            .take(MAX_PRESENCE_RECORDS)
            .map(|r| json!({ "id": r.id, "info": r.info }))
            .collect();
        let presence = json!({ "stream": stream, "total": info.total, "records": records, "truncated": truncated });
        Ok(json_response(200, &presence))
    }

    /// Without `after`, the latest events; with it, the first ones after that
    /// number, so a client can page through the tape. Oldest first.
    fn events(&self, target: &str) -> Result<Response, Refusal> {
        let limit = limit(target, EVENTS)?;
        let events = match after(target)? {
            Some(after) => self.tape.after(&after, limit),
            None => self.tape.latest(limit),
        };
        let (oldest, last) = self.tape.range();
        let events: Vec<&DebugEvent> = events.iter().map(AsRef::as_ref).collect();
        Ok(json_response(
            200,
            &json!({
                "run_id": self.tape.run_id(), "events": events, "oldest_id": oldest, "last_id": last
            }),
        ))
    }

    async fn publish(&self, body: hyper::body::Incoming) -> Result<Response, Refusal> {
        let body = read(body, MAX_PUBLISH_BODY).await?;
        let event = TestEvent::parse(&body).map_err(|e| refuse(400, e))?;
        let msg = match event {
            TestEvent::Pusher { channel, .. } if users::is_invalid_target(&channel) => {
                return Err(refuse(400, "the channel is reserved"));
            }
            TestEvent::Stream { stream, .. } if users::is_reserved_stream(&stream) => {
                return Err(refuse(400, "the stream is reserved: send events to a user as Pusher events"));
            }
            TestEvent::Pusher { .. } if !self.facts.pusher => {
                return Err(refuse(400, "Pusher is not configured on this server"));
            }
            TestEvent::Pusher { channel, event, data } => {
                let data = canonical::string_content(&data).map(std::borrow::Cow::into_owned).unwrap_or(data);
                let data = crate::pusher::broadcast_data(&event, &data);
                let (stream, meta) = users::publication(&channel, "");
                StreamMessage { stream, data, meta, ..Default::default() }
            }
            TestEvent::Stream { stream, data } => StreamMessage { stream, data, ..Default::default() },
        };
        // Through the broker, as a broadcast from the application: it gives
        // the message the position that SSE and Durable Streams clients read.
        let node = Arc::clone(&self.node);
        match node_call(move || node.handle_stream_message(msg)).await {
            Ok(Ok(())) => Ok(json_response(200, &json!({ "ok": true }))),
            Ok(Err(e)) => Err(refuse(502, format!("failed to send the event: {e}"))),
            Err(_) => Err(refuse(500, "failed to send the event")),
        }
    }

    // --- Live feed -----------------------------------------------------------

    /// The live feed: `debug` events and, every [`SNAPSHOT_INTERVAL`], a
    /// `snapshot`. It starts after `Last-Event-ID` (a browser that
    /// reconnects), or `after` (its first connection), when given.
    fn live(self: &Arc<Self>, req: &Request, target: &str, by: Option<SignedIn>) -> Result<Response, Refusal> {
        let last = req.headers().get("last-event-id").and_then(|v| Cursor::parse(v.to_str().ok()?));
        let cursor = match last {
            Some(cursor) => Some(cursor),
            None => after(target)?,
        };
        let slot = Arc::clone(&self.feeds)
            .try_acquire_owned()
            .map_err(|_| refuse(503, format!("{MAX_LIVE_FEEDS} live feeds are open: close one first")))?;
        // A client that stops reading has its connection closed, which frees the slot.
        if let Some(stall) = server::write_stall(req) {
            stall.start(server::WRITE_TIMEOUT);
        }
        let Followed { missed, live, last_id } = self.tape.follow(cursor.as_ref());
        let mut ticks = tokio::time::interval(SNAPSHOT_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let feed = Feed {
            closed: closed(req),
            console: Arc::clone(self),
            live,
            pending: missed,
            sent: last_id,
            ticks,
            by,
            _slot: slot,
        };
        let body = futures_util::stream::unfold(feed, |mut feed| async move {
            let frame = feed.next().await?;
            Some((Ok::<_, Infallible>(Frame::data(frame)), feed))
        });
        let mut resp = http::Response::new(StreamBody::new(body).map_err(|never| match never {}).boxed());
        resp.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
        Ok(with_header(resp, http::HeaderName::from_static("x-accel-buffering"), HeaderValue::from_static("no")))
    }
}

struct Feed {
    console: Arc<Console>,
    live: broadcast::Receiver<Arc<DebugEvent>>,
    /// Events read from the tape, sent before live ones.
    pending: VecDeque<Arc<DebugEvent>>,
    /// The number of the last event sent, or of the last one before the feed.
    sent: u64,
    ticks: tokio::time::Interval,
    /// Whose feed it is: it ends with their session.
    by: Option<SignedIn>,
    closed: CancellationToken,
    _slot: OwnedSemaphorePermit,
}

impl Feed {
    fn session_active(&self) -> bool {
        match self.by {
            Some(SignedIn::Cookie(session)) => self.console.credentials.goes_on(session, auth::unix_now()),
            _ => true,
        }
    }

    /// The next chunk; `None` ends the response.
    async fn next(&mut self) -> Option<Bytes> {
        loop {
            if self.console.stopping.is_cancelled() || self.closed.is_cancelled() || !self.session_active() {
                return None;
            }
            if let Some(event) = self.pending.pop_front() {
                self.sent = event.id;
                return Some(debug_frame(self.console.tape.run_id(), &event));
            }
            tokio::select! {
                biased;
                () = self.console.stopping.cancelled() => return None,
                () = self.closed.cancelled() => return None,
                _ = self.ticks.tick() => {
                    if !self.session_active() {
                        return None;
                    }
                    let snapshot = tokio::select! {
                        () = self.console.stopping.cancelled() => return None,
                        snapshot = self.console.snapshot(&self.closed) => snapshot,
                    };
                    if !self.session_active() {
                        return None;
                    }
                    // One that failed is skipped: the next follows soon.
                    if let Ok(snapshot) = snapshot {
                        return Some(format!("event: snapshot\ndata: {snapshot}\n\n").into());
                    }
                }
                event = self.live.recv() => match event {
                    Ok(event) if event.id > self.sent => self.pending.push_back(event),
                    Ok(_) => {}
                    // Behind the feed: what is missing is on the tape, if still kept.
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        self.pending = self.console.tape.after(&Cursor { run: None, id: self.sent }, usize::MAX);
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                },
            }
        }
    }
}

fn debug_frame(run_id: &str, event: &DebugEvent) -> Bytes {
    let data = serde_json::to_string(event).expect("an event is JSON");
    format!("id: {run_id}:{}\nevent: debug\ndata: {data}\n\n", event.id).into()
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;

    const WAIT: Duration = Duration::from_secs(10);

    async fn status<R: Send + 'static>(
        closed: &CancellationToken,
        limit: Duration,
        slot: Option<OwnedSemaphorePermit>,
        call: impl FnOnce() -> R + Send + 'static,
    ) -> u16 {
        read_within(closed, limit, slot, call).await.map_or_else(|refusal| refusal.status, |_| 200)
    }

    /// A read whose client left before it started never runs, and one that
    /// is running no longer holds the request.
    #[tokio::test]
    async fn deviation_d248_reads_end_with_their_client() {
        let slots = Arc::new(Semaphore::new(1));
        let slot = || Some(Arc::clone(&slots).try_acquire_owned().unwrap());
        let closed = CancellationToken::new();
        assert_eq!(200, status(&closed, WAIT, slot(), || ()).await);

        let (started, starts) = mpsc::channel();
        let (end, ends) = mpsc::channel::<()>();
        let client = closed.clone();
        let leaving = std::thread::spawn(move || {
            starts.recv_timeout(WAIT).unwrap();
            client.cancel();
        });
        let asked = Instant::now();
        let query = move || {
            started.send(()).unwrap();
            ends.recv().unwrap();
        };
        assert_eq!(503, status(&closed, WAIT, slot(), query).await);
        assert!(asked.elapsed() < WAIT);
        leaving.join().unwrap();
        assert_eq!(0, slots.available_permits(), "the query still runs, and counts");
        end.send(()).unwrap();
        let free = tokio::time::timeout(WAIT, slots.acquire()).await.expect("the slot is free again").unwrap();
        drop(free);

        let (ran, runs) = mpsc::channel();
        assert_eq!(503, status(&closed, WAIT, slot(), move || ran.send(()).unwrap()).await);
        // Disconnected once the call was dropped, without having run.
        assert_eq!(Err(mpsc::RecvTimeoutError::Disconnected), runs.recv_timeout(WAIT));
    }

    #[tokio::test]
    async fn deviation_d248_reads_have_a_deadline() {
        let (end, ends) = mpsc::channel::<()>();
        let closed = CancellationToken::new();
        assert_eq!(504, status(&closed, Duration::from_millis(20), None, move || ends.recv()).await);
        drop(end);
    }

    #[tokio::test]
    async fn deviation_d248_a_signed_out_feed_stops_pending_events() {
        let node = Node::new(crate::node::Config::default(), Vec::new());
        let stopping = CancellationToken::new();
        let tape = Arc::new(DebugTape::new(10, false));
        let metrics = Arc::new(Metrics::new(Vec::new(), 0));
        let credentials = Credentials::new("s3cret").unwrap();
        let now = auth::unix_now();
        let cookie_val = credentials.cookie(now);
        let mut headers = HeaderMap::new();
        headers.insert(http::header::COOKIE, HeaderValue::from_str(&format!("c={cookie_val}")).unwrap());
        let session = credentials.session(&headers, "c", now).unwrap();

        let console = Arc::new(Console {
            node,
            tape: Arc::clone(&tape),
            metrics,
            facts: Facts {
                protocols: Vec::new(),
                broker: String::new(),
                pubsub: String::new(),
                broadcast_adapters: Vec::new(),
                pusher: false,
                webhooks: false,
            },
            path: "/_debug".into(),
            index: Bytes::new(),
            hosts: HostRule::new(Vec::new(), "127.0.0.1", 8091),
            credentials,
            failures: Failures::default(),
            secure: false,
            feeds: Arc::new(Semaphore::new(MAX_LIVE_FEEDS)),
            presence_queries: Arc::new(Semaphore::new(MAX_PRESENCE_QUERIES)),
            stopping,
            started: Instant::now(),
            log: Logger::default(),
        });

        let make_event = |id| {
            Arc::new(DebugEvent {
                id,
                ts_ms: 0,
                kind: super::super::Kind::Broadcast,
                protocol: super::super::Protocol::Stream,
                channel: format!("ch-{id}"),
                event: String::new(),
                summary: String::new(),
                payload_preview: String::new(),
                truncated: false,
            })
        };

        let (_live_tx, live) = broadcast::channel(8);
        let slot = Arc::clone(&console.feeds).try_acquire_owned().unwrap();
        let mut feed = Feed {
            console: Arc::clone(&console),
            live,
            pending: VecDeque::from([make_event(1), make_event(2)]),
            sent: 0,
            ticks: tokio::time::interval(SNAPSHOT_INTERVAL),
            by: Some(SignedIn::Cookie(session)),
            closed: CancellationToken::new(),
            _slot: slot,
        };

        let first = feed.next().await.expect("first pending event before sign-out");
        assert!(std::str::from_utf8(&first).unwrap().contains("ch-1"));

        console.credentials.sign_out(session, auth::unix_now());
        assert!(feed.next().await.is_none(), "second pending event is never emitted after sign-out");

        // Signing out while an async snapshot read is already in flight also
        // suppresses the snapshot frame instead of emitting it after logout.
        let cookie2 = console.credentials.cookie(now);
        let mut headers2 = HeaderMap::new();
        headers2.insert(http::header::COOKIE, HeaderValue::from_str(&format!("c={cookie2}")).unwrap());
        let session2 = console.credentials.session(&headers2, "c", now).unwrap();

        let (held, holds) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let tape_for_holder = Arc::clone(&tape);
        let holder = std::thread::spawn(move || {
            let _guard = tape_for_holder.ring();
            held.send(()).unwrap();
            released.recv_timeout(WAIT).unwrap();
        });
        holds.recv_timeout(WAIT).unwrap();

        let (_snap_tx, live) = broadcast::channel(8);
        let slot = Arc::clone(&console.feeds).try_acquire_owned().unwrap();
        let mut snap_feed = Feed {
            console: Arc::clone(&console),
            live,
            pending: VecDeque::new(),
            sent: 0,
            ticks: tokio::time::interval(Duration::from_millis(1)),
            by: Some(SignedIn::Cookie(session2)),
            closed: CancellationToken::new(),
            _slot: slot,
        };
        let next_frame = tokio::spawn(async move { snap_feed.next().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!next_frame.is_finished(), "feed must still be waiting on the in-flight snapshot");
        console.credentials.sign_out(session2, auth::unix_now());
        release.send(()).unwrap();
        holder.join().unwrap();
        assert!(
            tokio::time::timeout(WAIT, next_frame).await.unwrap().unwrap().is_none(),
            "in-flight snapshot is suppressed after sign-out"
        );
        drop(_snap_tx);
        drop(_live_tx);
    }

    /// A test event's data is sent as the console wrote it, each number with
    /// its text; a Pusher event's string is its data.
    #[test]
    fn test_event_data_keeps_its_numbers() {
        let body = br#"{"mode":"stream","stream":"s","data":{"b":1.50,"a":[12345678901234567890123,1E2],"c":"<x>"}}"#;
        let Ok(TestEvent::Stream { stream, data }) = TestEvent::parse(body) else { panic!("a stream event") };
        assert_eq!(
            ("s", r#"{"a":[12345678901234567890123,1e+2],"b":1.50,"c":"<x>"}"#),
            (stream.as_str(), data.as_str())
        );

        let body = br#"{"mode":"pusher","channel":"c","event":"e","data":"{\"n\": 1.0}"}"#;
        let Ok(TestEvent::Pusher { data, .. }) = TestEvent::parse(body) else { panic!("a Pusher event") };
        assert_eq!(r#""{\"n\": 1.0}""#, data);
        assert_eq!(Some(r#"{"n": 1.0}"#.into()), canonical::string_content(&data));

        assert_eq!(Some("data is required".to_owned()), TestEvent::parse(br#"{"mode":"stream","stream":"s"}"#).err());
    }
}
