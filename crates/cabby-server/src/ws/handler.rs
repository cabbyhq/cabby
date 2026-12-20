//! The WebSocket endpoint: handshake, origin check, subprotocol negotiation and
//! upgrade (upstream `ws.WebsocketHandler`, on gorilla's `Upgrader`).

use std::sync::Arc;

use base64::Engine as _;
use tokio::io::{AsyncRead, AsyncWrite};

use cabby_core::logger::{self, Level, LogFilter, LogValue, Logger};
use cabby_core::{log_debug, log_error};

use super::connection::{self, CLOSE_ABNORMAL_CLOSURE, WsConnection};
use super::reader::{FrameReader, ReadLimits};
use super::{Config, OriginCheck, check_origin};
use crate::metrics::Instrumenter;
use crate::node::DisconnectReason;
use crate::server::{
    self, ConnInfo, Handler, HeadersExtractor, HttpRequest, Request, RequestInfo, Response, ResponseFuture,
    UpgradedSocket, logged_protocols,
};

/// Called when a session ends (upstream `callback`).
pub type SessionCallback = Box<dyn FnOnce() + Send>;

/// The endpoint chooses the session id (a socket id for Pusher). Use
/// that same id for both lifecycle records, including after disconnect. A session that
/// logs neither keeps no logger for the second.
pub(crate) fn session_callback(sid: &str, request_id: &str, callback: SessionCallback) -> SessionCallback {
    if !logger::enabled(Level::Debug) {
        return callback;
    }
    let log = session_logger(sid, request_id);
    log_debug!(log, "WebSocket session established");
    Box::new(move || {
        log_debug!(log, "WebSocket session completed");
        callback();
    })
}

fn session_logger(sid: &str, request_id: &str) -> Logger {
    let log = Logger::default().with("sid", sid);
    if request_id.is_empty() { log } else { log.with("request_id", request_id) }
}

/// Sets up the session of an upgraded connection (upstream `sessionHandler`).
/// It runs on the node's command pool ([`crate::node::execute`]: the node
/// API is synchronous and authentication performs an RPC call) and should return
/// once the session is serving, without waiting for it to end; an error is
/// logged.
pub type SessionHandler = Arc<dyn Fn(WsConnection, RequestInfo, SessionCallback) -> Result<(), String> + Send + Sync>;

pub use crate::server::SharedHeadersExtractor;

/// The `Sec-WebSocket-Accept` value and the subprotocol of a handshake.
type Accepted = (String, Option<Arc<str>>);

struct Inner {
    /// Upstream `l.With("context", "ws")`.
    log: Logger,
    /// Shared with the connections that negotiated them.
    subprotocols: Vec<Arc<str>>,
    extractor: Option<SharedHeadersExtractor>,
    origins: OriginCheck,
    read_limits: ReadLimits,
    /// A valid `X-Request-ID` is the session id (D-137).
    request_id_as_session_id: bool,
    /// Counts the handshakes refused for their origin (D-199).
    metrics: Arc<dyn Instrumenter>,
    session_handler: SessionHandler,
}

/// The WebSocket endpoint (upstream `ws.WebsocketHandler`); mount it on a server
/// with [`HttpServer::setup_handler`](crate::server::HttpServer::setup_handler).
#[derive(Clone)]
pub struct WebsocketHandler {
    inner: Arc<Inner>,
}

/// Upstream `WebsocketHandler(subprotocols, headersExtractor, config, l,
/// sessionHandler)`. An empty `subprotocols` negotiates none. A handshake
/// refused for its origin is counted in `metrics` (D-199).
pub fn websocket_handler(
    subprotocols: Vec<String>,
    extractor: Option<SharedHeadersExtractor>,
    config: &Config,
    metrics: Arc<dyn Instrumenter>,
    session_handler: SessionHandler,
) -> WebsocketHandler {
    if config.enable_compression {
        let log = Logger::default().with("context", "ws");
        log.log(Level::Warn, super::COMPRESSION_NOT_SUPPORTED, &[]);
    }
    WebsocketHandler {
        inner: Arc::new(Inner {
            log: Logger::default().with("context", "ws"),
            subprotocols: subprotocols.into_iter().map(Arc::from).collect(),
            extractor,
            origins: check_origin(&config.allowed_origins),
            read_limits: read_limits(config),
            request_id_as_session_id: config.request_id_as_session_id,
            metrics,
            session_handler,
        }),
    }
}

/// gorilla's buffer default (4096) applies to a size of 0 or less; a message size of 0
/// or less means no limit. There is no write buffer to size (see `connection.rs`).
pub(crate) fn read_limits(config: &Config) -> ReadLimits {
    let positive = |v: i64| usize::try_from(v).ok().filter(|v| *v > 0);
    ReadLimits {
        buffer_size: positive(config.read_buffer_size).unwrap_or(4096),
        max_message_size: positive(config.max_message_size).unwrap_or(usize::MAX),
    }
}

/// Whether a comma-separated header (any of its occurrences) contains `token`,
/// case-insensitively (gorilla `tokenListContainsValue`).
fn token_list_contains(headers: &http::HeaderMap, name: http::header::HeaderName, token: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .map(|v| String::from_utf8_lossy(v.as_bytes()))
        .any(|v| v.split(',').map(|t| t.trim_matches([' ', '\t'])).any(|t| t.eq_ignore_ascii_case(token)))
}

/// gorilla `returnError`: a plain-text status reply advertising version 13.
fn handshake_error(status: u16) -> Response {
    let text = http::StatusCode::from_u16(status).ok().and_then(|s| s.canonical_reason()).unwrap_or("");
    let mut resp = server::error_response(status, text);
    resp.headers_mut().insert("sec-websocket-version", http::HeaderValue::from_static("13"));
    resp
}

/// gorilla `isValidChallengeKey`: base64 of 16 bytes.
fn valid_challenge_key(key: &str) -> bool {
    !key.is_empty() && base64::engine::general_purpose::STANDARD.decode(key).is_ok_and(|k| k.len() == 16)
}

/// The first server subprotocol the client offers (gorilla `selectSubprotocol`),
/// its `Sec-WebSocket-Protocol` lines counting as one list (RFC 6455, section
/// 11.3.4).
fn select_subprotocol<'a>(server: &'a [Arc<str>], headers: &http::HeaderMap) -> Option<&'a Arc<str>> {
    let offers = |protocol: &str| {
        headers.get_all(http::header::SEC_WEBSOCKET_PROTOCOL).iter().any(|line| {
            let line = String::from_utf8_lossy(line.as_bytes());
            let line = line.trim();
            !line.is_empty() && line.split(',').any(|c| c.trim() == protocol)
        })
    };
    server.iter().find(|s| offers(s))
}

impl Inner {
    /// Validates the handshake in gorilla's order: `Ok((accept key, subprotocol))`,
    /// or the error status (logged with gorilla's `HandshakeError` text).
    fn handshake(&self, req: &Request) -> Result<Accepted, u16> {
        self.check_handshake(req).map_err(|(status, error)| {
            log_debug!(self.log, "WebSocket connection upgrade failed", "error" => error);
            status
        })
    }

    fn check_handshake(&self, req: &Request) -> Result<Accepted, (u16, &'static str)> {
        use http::header::{CONNECTION, ORIGIN, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, UPGRADE};

        let headers = req.headers();
        if !token_list_contains(headers, CONNECTION, "upgrade") {
            return Err((
                400,
                concat!(
                    "websocket: the client is not using the websocket protocol: ",
                    "'upgrade' token not found in 'Connection' header"
                ),
            ));
        }
        if !token_list_contains(headers, UPGRADE, "websocket") {
            return Err((
                400,
                concat!(
                    "websocket: the client is not using the websocket protocol: ",
                    "'websocket' token not found in 'Upgrade' header"
                ),
            ));
        }
        if req.method() != http::Method::GET {
            return Err((
                405,
                concat!("websocket: the client is not using the websocket protocol: ", "request method is not GET"),
            ));
        }
        // RFC 6455 asks for HTTP/1.1 at least; the server cannot hand an older
        // connection over.
        if req.version() < http::Version::HTTP_11 {
            return Err((
                400,
                concat!("websocket: the client is not using the websocket protocol: ", "HTTP version is not 1.1"),
            ));
        }
        if !token_list_contains(headers, SEC_WEBSOCKET_VERSION, "13") {
            return Err((400, "websocket: unsupported version: 13 not found in 'Sec-Websocket-Version' header"));
        }
        // Header values are compared as the bytes that arrived, as Go does.
        let origin = headers.get(ORIGIN).map(|o| String::from_utf8_lossy(o.as_bytes()));
        if !self.origins.allows(origin.as_deref()) {
            DisconnectReason::Origin.count(self.metrics.as_ref());
            return Err((403, "websocket: request origin not allowed by Upgrader.CheckOrigin"));
        }
        let key = headers.get(SEC_WEBSOCKET_KEY).and_then(|k| k.to_str().ok()).unwrap_or("");
        if !valid_challenge_key(key) {
            return Err((
                400,
                "websocket: not a websocket handshake: 'Sec-WebSocket-Key' header must be Base64 encoded value of 16-byte in length",
            ));
        }
        let subprotocol = select_subprotocol(&self.subprotocols, headers).cloned();
        Ok((tungstenite::handshake::derive_accept_key(key.as_bytes()), subprotocol))
    }

    /// Runs after the 101 response: takes the socket over and starts the session.
    async fn serve_upgraded(
        self: Arc<Self>,
        on_upgrade: hyper::upgrade::OnUpgrade,
        request: HttpRequest,
        subprotocol: Option<Arc<str>>,
    ) {
        let upgraded = match on_upgrade.await {
            Ok(upgraded) => upgraded,
            Err(e) => {
                log_debug!(self.log, "WebSocket connection upgrade failed", "error" => e.to_string());
                return;
            }
        };
        let (socket, read) = UpgradedSocket::new(upgraded);
        let reader = FrameReader::new(&read, self.read_limits);
        match socket {
            UpgradedSocket::Plain(io) => self.serve(io, reader, &request, subprotocol),
            UpgradedSocket::Tls(io) => self.serve(io, reader, &request, subprotocol),
            UpgradedSocket::Other(io) => self.serve(io, reader, &request, subprotocol),
        }
    }

    /// Starts the session of a connection, and the task that drives the connection
    /// until it ends. Nothing of the setup is a part of that task, which is all that an
    /// idle connection keeps running.
    fn serve<S>(&self, io: S, reader: FrameReader, request: &HttpRequest, subprotocol: Option<Arc<str>>)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (conn, io_loop) = connection::connect(io, reader, subprotocol);
        let extractor = self.extractor.as_deref().map(|e| e as &dyn HeadersExtractor);
        match RequestInfo::for_session(request, extractor, self.request_id_as_session_id) {
            Err(e) => connection::close_without_waiting(&conn, CLOSE_ABNORMAL_CLOSURE, &e.0),
            Ok(info) => {
                let (uid, request_id) = (info.uid.clone(), info.request_id.clone());
                let client_protocols = request.header_list("Sec-Websocket-Protocol");
                if conn.subprotocol().is_empty() && !client_protocols.is_empty() {
                    log_debug!(session_logger(&uid, &request_id), "no subprotocol negotiated",
                        "client" => logged_protocols(&client_protocols, LogFilter::global()),
                        "server" => LogValue::List(self.subprotocols.iter().map(|p| LogValue::from(&**p)).collect()));
                }
                let handler = Arc::clone(&self.session_handler);
                crate::node::execute(Box::new(move || {
                    if let Err(e) = handler(conn, info, Box::new(|| {})) {
                        log_error!(session_logger(&uid, &request_id), "WebSocket session failed", "error" => e);
                    }
                }));
            }
        }
        tokio::spawn(io_loop);
    }
}

impl Handler for WebsocketHandler {
    fn call(&self, mut req: Request) -> ResponseFuture {
        let (accept, subprotocol) = match self.inner.handshake(&req) {
            Ok(ok) => ok,
            Err(status) => return Box::pin(std::future::ready(handshake_error(status))),
        };

        let on_upgrade = hyper::upgrade::on(&mut req);
        let conn: ConnInfo = server::conn_info(&req);
        let (parts, _body) = req.into_parts();
        let request = HttpRequest::from_parts(&parts, &conn);

        let mut resp = http::Response::new(server::empty());
        *resp.status_mut() = http::StatusCode::SWITCHING_PROTOCOLS;
        let headers = resp.headers_mut();
        headers.insert(http::header::UPGRADE, http::HeaderValue::from_static("websocket"));
        headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("Upgrade"));
        if let Ok(v) = http::HeaderValue::from_str(&accept) {
            headers.insert(http::header::SEC_WEBSOCKET_ACCEPT, v);
        }
        if let Some(subprotocol) = &subprotocol
            && let Ok(v) = http::HeaderValue::from_str(subprotocol)
        {
            headers.insert(http::header::SEC_WEBSOCKET_PROTOCOL, v);
        }
        if let Ok(v) = http::HeaderValue::from_str(crate::version::ANYCABLE_COMPAT) {
            headers.insert("x-anycable-version", v);
        }
        headers.insert("x-cabby-version", http::HeaderValue::from_static(crate::version::CABBY));

        tokio::spawn(Arc::clone(&self.inner).serve_upgraded(on_upgrade, request, subprotocol));
        Box::pin(std::future::ready(resp))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `Sec-WebSocket-Protocol` lines of a request.
    fn offered(lines: &[&'static str]) -> http::HeaderMap {
        let mut headers = http::HeaderMap::new();
        for line in lines {
            headers.append(http::header::SEC_WEBSOCKET_PROTOCOL, http::HeaderValue::from_static(line));
        }
        headers
    }

    /// What `server` selects from these lines of a request.
    fn selected<'a>(server: &'a [&str], lines: &[&'static str]) -> Option<&'a str> {
        let shared: Vec<Arc<str>> = server.iter().map(|s| Arc::from(*s)).collect();
        let selected = select_subprotocol(&shared, &offered(lines))?;
        server.iter().copied().find(|s| *s == &**selected)
    }

    #[test]
    fn selects_the_first_server_protocol_the_client_offers() {
        let server = ["actioncable-v1-json", "actioncable-v1-ext-json"];
        assert_eq!(Some("actioncable-v1-json"), selected(&server, &["actioncable-v1-ext-json, actioncable-v1-json"]));
        assert_eq!(Some("actioncable-v1-ext-json"), selected(&server, &["actioncable-v1-ext-json"]));
        assert_eq!(None, selected(&server, &["other"]));
        assert_eq!(None, selected(&server, &[]));
        assert_eq!(None, selected(&[], &["actioncable-v1-json"]));
    }

    /// Several `Sec-WebSocket-Protocol` lines count as one list (RFC 6455,
    /// section 11.3.4): the server's preference decides across them.
    #[test]
    fn subprotocols_on_several_lines_are_one_list() {
        let server = ["actioncable-v1-json", "actioncable-v1-ext-json"];
        let lines = ["cabby-token.t0k3n", " ", "actioncable-v1-ext-json", "graphql-ws, actioncable-v1-json"];
        assert_eq!(Some("actioncable-v1-json"), selected(&server, &lines));
        assert_eq!(Some("actioncable-v1-ext-json"), selected(&server, &["a", "actioncable-v1-ext-json"]));
    }

    /// Sizes of 0 or less: gorilla's default buffer, no limit.
    #[test]
    fn read_limits_follow_gorilla() {
        let limits = |read_buffer_size, max_message_size| {
            let limits = read_limits(&Config { read_buffer_size, max_message_size, ..Config::new() });
            (limits.buffer_size, limits.max_message_size)
        };
        assert_eq!((1024, 65536), limits(1024, 65536));
        assert_eq!((4096, usize::MAX), limits(0, 0));
        assert_eq!((4096, usize::MAX), limits(-1, -1));
    }

    #[test]
    fn validates_challenge_keys() {
        assert!(valid_challenge_key("dGhlIHNhbXBsZSBub25jZQ=="));
        assert!(!valid_challenge_key(""));
        assert!(!valid_challenge_key("c2hvcnQ="));
    }
}
