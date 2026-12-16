//! Bidirectional HTTP long polling (D-245). A token identifies a session,
//! independently of the HTTP connections that carry its commands and replies.
//! Only the current request can take frames, when Hyper polls its response body.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use cabby_core::common::{DisconnectMessage, SERVER_RESTART_REASON, UNAUTHORIZED_REASON, disconnection_message};
use http::{HeaderValue, Method};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Body as _, Frame};
use serde::Deserialize;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::cli::session_options::{SessionSettings, headers_extractor};
use crate::node::{self, CLOSE_NORMAL_CLOSURE, Connection, ConnectionError, DisconnectReason, Node, Session};
use crate::server::{self, AllowedOrigins, DefaultHeadersExtractor, HttpRequest, RequestInfo, Response};
use crate::sse::node_call;

/// Settings in `[poll]`. All limits are checked at startup when enabled.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Config {
    pub enabled: bool,
    pub path: String,
    pub interval: i64,
    pub session_ttl: i64,
    pub max_body_size: i64,
}

impl Default for Config {
    fn default() -> Self {
        Self { enabled: false, path: "/lp".into(), interval: 5, session_ttl: 15, max_body_size: 1_048_576 }
    }
}

cabby_core::toml_section!(Config, "poll.Config" {
    "enabled" => enabled,
    "path" => path,
    "interval" => interval,
    "session_ttl" => session_ttl,
    "max_body_size" => max_body_size,
});

impl Config {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        if !self.path.starts_with('/') {
            return Err("--poll_path must start with /".into());
        }
        if self.interval < 1 {
            return Err("--poll_interval must be at least 1".into());
        }
        if self.session_ttl < 1 {
            return Err("--poll_session_ttl must be at least 1".into());
        }
        if self.max_body_size < 0 {
            return Err("--poll_max_body_size must be nonnegative".into());
        }
        Ok(())
    }

    pub(crate) fn to_toml(&self) -> String {
        format!(
            "enabled = {}\npath = {}\n# Maximum wait per request (seconds)\ninterval = {}\n\
             # Idle timeout between requests (seconds)\nsession_ttl = {}\n\
             # Maximum request size in bytes (0 disables the limit)\nmax_body_size = {}\n\n",
            self.enabled,
            cabby_core::toml_config::toml_quote(&self.path),
            self.interval,
            self.session_ttl,
            self.max_body_size
        )
    }
}

pub(crate) const POLL_HEADERS: &str = "X-Anycable-Poll-ID, X-Cabby-Poll-ID";
const CORS: server::Cors = server::Cors {
    allow_methods: server::CORS_ALLOW_METHODS,
    allow_headers: concat!(server::cors_allow_headers!(), ", X-JID, X-Anycable-Poll-ID, X-Cabby-Poll-ID"),
    expose_headers: Some(POLL_HEADERS),
};

struct State {
    pending: Vec<u8>,
    closing: bool,
    closed: bool,
    last_seen: Instant,
    waiter: Option<Arc<Notify>>,
}

impl State {
    fn wake(&self) {
        if let Some(waiter) = &self.waiter {
            waiter.notify_one();
        }
    }

    fn idle(&self, ttl: Duration) -> bool {
        self.waiter.is_none() && self.last_seen.elapsed() >= ttl
    }
}

struct PollConnection {
    state: Mutex<State>,
    session: OnceLock<Weak<Session>>,
    limit: u64,
}

impl PollConnection {
    fn new(limit: u64) -> Self {
        Self {
            state: Mutex::new(State {
                pending: Vec::new(),
                closing: false,
                closed: false,
                last_seen: Instant::now(),
                waiter: None,
            }),
            session: OnceLock::new(),
            limit,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Connection for PollConnection {
    fn nonblocking(&self) -> bool {
        true
    }

    fn write(&self, msg: &[u8], _: Instant) -> Result<(), ConnectionError> {
        let mut state = self.state();
        if state.closed {
            return Ok(());
        }
        let size = state.pending.len().saturating_add(msg.len()).saturating_add(1);
        if !state.closing && self.limit != 0 && size as u64 > self.limit {
            // Reserve the terminal notice even if the limit is smaller than it.
            // The session writer may already have other frames queued behind us.
            state.pending = disconnection_message(cabby_core::common::SLOW_CLIENT_REASON, true).into_bytes();
            state.pending.push(b'\n');
            state.closed = true;
            state.wake();
            drop(state);
            if let Some(session) = self.session.get().and_then(Weak::upgrade) {
                session.disconnect_slow_client(self.limit);
            }
            return Ok(());
        }
        // JSON transmissions from RPC may contain formatting whitespace.
        // Inside JSON strings CR and LF are always escaped.
        if msg.contains(&b'\n') || msg.contains(&b'\r') {
            state.pending.extend(msg.iter().copied().filter(|b| !matches!(b, b'\n' | b'\r')));
        } else {
            state.pending.extend_from_slice(msg);
        }
        state.pending.push(b'\n');
        if !state.closing {
            state.wake();
        }
        Ok(())
    }

    fn write_binary(&self, _: &[u8], _: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("polling requires JSON".into()))
    }

    fn write_ping(&self, _: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }

    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("commands arrive by POST".into()))
    }

    fn closing(&self) {
        // A disconnect message precedes the asynchronous close frame. Wake on
        // close so the final response can also retire the token.
        self.state().closing = true;
    }

    fn close(&self, _: i32, _: &str) {
        let mut state = self.state();
        state.closed = true;
        state.wake();
    }
}

struct Client {
    session: Arc<Session>,
    conn: Arc<PollConnection>,
    // Serialize overlapping command batches even if their HTTP task goes away.
    discarding: Arc<tokio::sync::Mutex<bool>>,
}

impl Client {
    async fn commands(&self, body: Bytes, max_message: usize) {
        if body.is_empty() {
            return;
        }
        let mut discarding = self.discarding.clone().lock_owned().await;
        let session = self.session.clone();
        let _ = node_call(move || {
            for line in body.split(|b| *b == b'\n') {
                if session.is_closed() {
                    break;
                }
                if line.trim_ascii().is_empty() {
                    continue;
                }
                if max_message > 0 && line.len() > max_message {
                    let reason = DisconnectReason::InvalidFrame;
                    session.note_disconnect_reason(reason);
                    session.disconnect_with_message(&DisconnectMessage::new(reason.label(), false), reason.label());
                    break;
                }
                if !*discarding && session.read_message(line).is_err() {
                    // Like the WebSocket reader, ignore later commands (D-074).
                    *discarding = true;
                }
            }
        })
        .await;
    }

    fn disconnect(&self, restart: bool) {
        let session = self.session.clone();
        node::execute(Box::new(move || {
            if restart {
                session.disconnect_with_message(
                    &DisconnectMessage::new(SERVER_RESTART_REASON, true),
                    SERVER_RESTART_REASON,
                );
            } else {
                session.disconnect("Poll session expired", CLOSE_NORMAL_CLOSURE);
            }
        }));
    }
}

struct Registry {
    clients: Mutex<HashMap<String, Arc<Client>>>,
    ttl: Duration,
    shutdown: CancellationToken,
}

impl Registry {
    fn clients(&self) -> MutexGuard<'_, HashMap<String, Arc<Client>>> {
        self.clients.lock().unwrap_or_else(|e| e.into_inner())
    }

    // Claim under the registry lock so expiry cannot race a new request.
    fn claim(self: &Arc<Self>, token: &str, new: Option<Arc<Client>>, gone: CancellationToken) -> Option<Poll> {
        let mut clients = self.clients();
        let opening = new.is_some();
        if let Some(client) = new {
            if self.shutdown.is_cancelled() || clients.contains_key(token) {
                drop(clients);
                client.disconnect(true);
                return None;
            }
            clients.insert(token.to_owned(), client);
        }
        let client = clients.get(token)?.clone();
        let mut state = client.conn.state();
        if !opening && state.idle(self.ttl) {
            clients.remove(token);
            drop(state);
            drop(clients);
            client.disconnect(false);
            return None;
        }
        state.wake();
        let wake = Arc::new(Notify::new());
        state.waiter = Some(wake.clone());
        state.last_seen = Instant::now();
        drop(state);
        Some(Poll { registry: self.clone(), token: token.to_owned(), client, wake, gone })
    }

    async fn sweep(self: Arc<Self>) {
        loop {
            let restart = tokio::select! {
                () = self.shutdown.cancelled() => true,
                () = tokio::time::sleep(Duration::from_secs(1)) => false,
            };
            let mut removed = Vec::new();
            self.clients().retain(|_, client| {
                if restart || client.conn.state().idle(self.ttl) {
                    removed.push(client.clone());
                    false
                } else {
                    true
                }
            });
            for client in removed {
                client.disconnect(restart);
            }
            if restart {
                return;
            }
        }
    }
}

/// Dropping a request or an unwritten body relinquishes only its own wait.
struct Poll {
    registry: Arc<Registry>,
    token: String,
    client: Arc<Client>,
    wake: Arc<Notify>,
    gone: CancellationToken,
}

impl Poll {
    fn current(&self, state: &State) -> bool {
        state.waiter.as_ref().is_some_and(|w| Arc::ptr_eq(w, &self.wake))
    }

    async fn response(self, interval: Duration) -> Response {
        // An opening POST never waits for data. If it closed during its
        // commands, allow the writer to finish the terminal frame.
        let opening = interval.is_zero();
        let deadline = tokio::time::sleep(if opening { Duration::from_secs(1) } else { interval });
        tokio::pin!(deadline);
        loop {
            {
                let state = self.client.conn.state();
                if !self.current(&state) || self.gone.is_cancelled() {
                    return server::status_response(200);
                }
                if state.closed || (!state.closing && (opening || !state.pending.is_empty())) {
                    break;
                }
            }
            tokio::select! {
                () = self.gone.cancelled() => return server::status_response(200),
                () = self.wake.notified() => (),
                () = &mut deadline => break,
            }
        }
        // The handler future can finish before Hyper is ready to write.
        // Keep the queue intact until the body itself is consumed.
        let frames = futures_util::stream::once(async move { Ok::<_, server::BoxError>(Frame::data(self.take())) });
        http::Response::new(StreamBody::new(frames).boxed())
    }

    fn take(&self) -> Bytes {
        let mut clients = self.registry.clients();
        let mut state = self.client.conn.state();
        if self.gone.is_cancelled() || !self.current(&state) {
            return Bytes::new();
        }
        if state.closed {
            clients.remove(&self.token);
        }
        std::mem::take(&mut state.pending).into()
    }
}

impl Drop for Poll {
    fn drop(&mut self) {
        let mut state = self.client.conn.state();
        if self.current(&state) {
            state.waiter = None;
            state.last_seen = Instant::now();
        }
    }
}

struct Endpoint {
    node: Arc<Node>,
    registry: Arc<Registry>,
    origins: AllowedOrigins,
    extractor: DefaultHeadersExtractor,
    request_id_as_session_id: bool,
    settings: SessionSettings,
    max_pending: u64,
    max_message: usize,
    max_body: Option<u64>,
    interval: Duration,
}

pub(crate) fn handler(node: Arc<Node>, shutdown: CancellationToken, c: &crate::config::Config) -> impl server::Handler {
    let endpoint = Endpoint::new(node, shutdown, c);
    move |req| endpoint.clone().serve(req)
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        // A route replaced before the server starts has no shutdown step.
        self.registry.shutdown.cancel();
    }
}

impl Endpoint {
    fn new(node: Arc<Node>, shutdown: CancellationToken, c: &crate::config::Config) -> Arc<Self> {
        let registry = Arc::new(Registry {
            clients: Mutex::default(),
            ttl: Duration::from_secs(c.poll.session_ttl as u64),
            shutdown: shutdown.child_token(),
        });
        server::runtime_handle().spawn(registry.clone().sweep());
        Arc::new(Self {
            node,
            registry,
            origins: AllowedOrigins::new(&c.server.allowed_origins),
            extractor: headers_extractor(c),
            request_id_as_session_id: c.server.request_id_as_session_id,
            settings: SessionSettings::new(c),
            max_pending: c.ws.max_pending_size,
            max_message: usize::try_from(c.ws.max_message_size).unwrap_or(0),
            max_body: (c.poll.max_body_size > 0).then_some(c.poll.max_body_size as u64),
            interval: Duration::from_secs(c.poll.interval as u64),
        })
    }

    async fn serve(self: Arc<Self>, req: server::Request) -> Response {
        let conn = server::conn_info(&req);
        let gone = server::client_closed(&req).unwrap_or_default();
        let (parts, body) = req.into_parts();
        let request = HttpRequest::from_parts(&parts, &conn);
        let origin = request.header("origin");
        let mut response = if !matches!(parts.method, Method::POST | Method::OPTIONS) {
            server::status_response(405)
        } else if self.origins.refuses(origin, request.header("sec-fetch-site")) {
            DisconnectReason::Origin.count(self.node.instrumenter().as_ref());
            server::status_response(403)
        } else if parts.method == Method::OPTIONS {
            server::status_response(204)
        } else {
            self.post(&request, &parts.headers, body, gone).await
        };
        let h = response.headers_mut();
        server::write_cors_headers_with(h, origin, &self.origins, &CORS);
        if parts.method == Method::POST {
            h.insert("content-type", HeaderValue::from_static("application/x-ndjson; charset=utf-8"));
            h.insert(
                "cache-control",
                HeaderValue::from_static("private, no-cache, no-store, must-revalidate, max-age=0"),
            );
            h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
            h.insert("x-accel-buffering", HeaderValue::from_static("no"));
            h.insert("x-anycable-version", HeaderValue::from_static(crate::version::ANYCABLE_COMPAT));
            h.insert("x-cabby-version", HeaderValue::from_static(crate::version::CABBY));
        }
        response
    }

    async fn post(
        self: &Arc<Self>,
        req: &HttpRequest,
        headers: &http::HeaderMap,
        body: hyper::body::Incoming,
        gone: CancellationToken,
    ) -> Response {
        // An explicitly empty ID is unknown. Only absence opens a session.
        let cabby = headers.get("x-cabby-poll-id");
        let id = cabby.filter(|v| !v.is_empty()).or_else(|| headers.get("x-anycable-poll-id")).or(cabby);
        let poll = if let Some(id) = id {
            let Some(poll) = id.to_str().ok().and_then(|token| self.registry.claim(token, None, gone.clone())) else {
                return server::status_response(401);
            };
            Some(poll)
        } else {
            None
        };
        if self.max_body.is_some_and(|limit| body.size_hint().lower() > limit) {
            return server::status_response(413);
        }
        let body = match server::read_body_within(body, self.max_body, server::BODY_READ_TIMEOUT).await {
            Ok(data) => data,
            Err(server::BodyError::TooLarge(_)) => return server::status_response(413),
            Err(server::BodyError::Read(_)) => return server::status_response(400),
        };
        if let Some(poll) = poll {
            poll.client.commands(body, self.max_message).await;
            return poll.response(self.interval).await;
        }

        let Ok(info) = RequestInfo::for_session(req, Some(&self.extractor), self.request_id_as_session_id) else {
            return server::status_response(400);
        };
        let endpoint = self.clone();
        let Ok(opened) = node_call(move || endpoint.open(info, gone)).await else {
            return server::status_response(500);
        };
        let poll = match opened {
            Ok(poll) => poll,
            Err(response) => return *response,
        };
        poll.client.commands(body, self.max_message).await;
        let mut id = HeaderValue::from_str(&poll.token).expect("hexadecimal poll ID");
        id.set_sensitive(true);
        let mut response = poll.response(Duration::ZERO).await;
        response.headers_mut().insert("x-anycable-poll-id", id.clone());
        response.headers_mut().insert("x-cabby-poll-id", id);
        response
    }

    fn open(&self, info: RequestInfo, gone: CancellationToken) -> Result<Poll, Box<Response>> {
        let conn = Arc::new(PollConnection::new(self.max_pending));
        let opts = self.settings.poll_options(&info);
        let session = Session::new(&self.node, conn.clone(), &info.url, info.headers, &info.uid, opts);
        let _ = conn.session.set(Arc::downgrade(&session));
        if self.node.authenticate(&session, &[]).is_err() || !session.is_connected() {
            if !session.is_closed() {
                session.disconnect_for(DisconnectReason::AuthFailed, "Auth failed", CLOSE_NORMAL_CLOSURE);
            }
            let mut data = std::mem::take(&mut conn.state().pending);
            if data.is_empty() {
                data = disconnection_message(UNAUTHORIZED_REASON, false).into_bytes();
                data.push(b'\n');
            }
            let mut response = server::status_response(401);
            *response.body_mut() = server::full(data);
            return Err(Box::new(response));
        }
        let mut random = [0; 32];
        if getrandom::fill(&mut random).is_err() {
            session.disconnect("Poll ID generation failed", CLOSE_NORMAL_CLOSURE);
            return Err(Box::new(server::status_response(500)));
        }
        let token = data_encoding::HEXLOWER.encode(&random);
        if token == info.uid {
            session.disconnect("Poll ID collision", CLOSE_NORMAL_CLOSURE);
            return Err(Box::new(server::status_response(500)));
        }
        let client = Arc::new(Client { session, conn, discarding: Arc::default() });
        self.registry.claim(&token, Some(client), gone).ok_or_else(|| Box::new(server::status_response(503)))
    }
}

#[cfg(test)]
mod tests;
