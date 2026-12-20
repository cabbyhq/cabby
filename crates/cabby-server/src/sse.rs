//! Server-sent events transport (upstream package `sse`).
//!
//! * [`Encoder`]: server messages as SSE events (`event:`, `data:`, `id:`, `retry:`).
//! * [`Connection`]: the node's [`Connection`](crate::node::Connection) over an
//!   HTTP response; messages written before [`Connection::established`] are
//!   buffered.
//! * [`Handler`]: the endpoint. A GET subscribes to the channel or stream named in
//!   the query; a POST carries newline-separated JSON subscribe commands. The
//!   response streams until the client goes away, the session closes or the
//!   server shuts down. [`handler`] mounts it on the HTTP server.
//!
//! # Order of checks
//!
//! Everything the request line and headers decide is answered before the body
//! is read (D-096): the preflight, the method, the request id, the commands of a
//! GET, a POST body announced over [`DEFAULT_MAX_BODY_SIZE`], and the sign-in.
//! Only a signed-in POST reads its body, at most [`DEFAULT_MAX_BODY_SIZE`] bytes
//! within 5 s (D-097); other bodies are never read.
//!
//! # Execution
//!
//! Setting a session up calls the node synchronously (authentication may perform
//! an RPC call), so it runs on the node's command pool, as a WebSocket
//! session's commands do. Once the response is streaming,
//! the handler only waits for the request, the session or the server to end,
//! which is an async wait: an open SSE response holds no thread. Messages are
//! queued by the session's writer on the producer's thread without waiting for
//! the client, as over a WebSocket ([`Connection`], D-141).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use cabby_core::common::{
    DisconnectMessage, HistoryPosition, HistoryRequest, Message, PING_TYPE, SERVER_RESTART_REASON, Status,
};
use cabby_core::encoders::{EncodeError, EncodedMessageJson, Encoder as NodeEncoder, FrameType, SentFrame, no_frame};
use cabby_core::logger::{Attr, Level, LogValue};
use hyper::body::Incoming;
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use crate::metrics::Instrumenter;
use crate::node::{
    self, CLOSE_NORMAL_CLOSURE, ConnectionError, DisconnectReason, Node, Refusal, Session, SessionOption,
};
use crate::server::{
    self, AllowedOrigins, ConnInfo, HeadersExtractor, HttpRequest, RequestInfo, ResponseFuture, ResponseWriter,
    SharedResponseWriter, StopWaits, WritableHandler, lock_writer, query_param, query_param_utf8, shared_writer,
    write_cors_headers_with,
};

/// Default ping interval in seconds (upstream `DefaultPingInterval`).
pub const DEFAULT_PING_INTERVAL: i64 = 15;

/// Keepalive comment line (upstream `CommentPing`).
pub const COMMENT_PING: &str = ": ping";

/// `retry:` value telling a client not to reconnect (one year in ms, upstream
/// `retryNoReconnect`).
pub const RETRY_NO_RECONNECT: i64 = 31_536_000_000;

/// Maximum POST body size (upstream `defaultMaxBodySize`, 64 kB).
pub const DEFAULT_MAX_BODY_SIZE: usize = 65_536;

/// How long reading a POST body may take, from when the session is signed in
/// (the server's [`server::BODY_READ_TIMEOUT`], D-097).
const BODY_READ_TIMEOUT: Duration = server::BODY_READ_TIMEOUT;

/// How long the response of a session closed while it was authenticated
/// waits for the session's close to reach its connection (D-213).
const CLOSED_SESSION_WAIT: Duration = Duration::from_secs(1);

/// Gauge of open SSE responses (upstream `metricsClientsNum`).
pub const METRICS_CLIENTS_NUM: &str = "sse_clients_num";

const SSE_ENCODER_ID: &str = "sse";
const LAST_ID_DELIMITER: &str = "/";

pub(crate) const IDENTIFIER_PARAM: &str = "identifier";
pub(crate) const CHANNEL_PARAM: &str = "channel";
pub(crate) const RAW_PARAM: &str = "raw";
pub(crate) const SIGNED_STREAM_PARAM: &str = "signed_stream";
pub(crate) const PUBLIC_STREAM_PARAM: &str = "stream";
const SIGNED_STREAM_CHANNEL: &str = "$pubsub";
pub(crate) const TURBO_STREAMS_PARAM: &str = "turbo_signed_stream_name";
const TURBO_STREAMS_CHANNEL: &str = "Turbo::StreamsChannel";
pub(crate) const HISTORY_SINCE_PARAM: &str = "history_since";

/// An SSE operation failed (Go `error`), compared by message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct Error(pub String);

/// SSE settings (upstream `sse.Config`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(default)]
pub struct Config {
    pub enabled: bool,
    /// Endpoint path.
    pub path: String,
    /// Send pings as `: ping` comments instead of ping events.
    pub comment_pings: bool,
    /// Seconds; 0: the global ping interval (if changed) or [`DEFAULT_PING_INTERVAL`].
    pub ping_interval: i64,
    /// Not configurable through TOML (upstream tag `toml:"-"`).
    #[serde(skip)]
    pub allowed_origins: String,
    /// A valid `X-Request-ID` is the session id (D-137; the server's
    /// `request_id_as_session_id`, not part of the TOML section).
    #[serde(skip)]
    pub request_id_as_session_id: bool,
    /// Bytes a session may have waiting for its client before it is
    /// disconnected as too slow (the WebSocket `max_pending_size`, not part of
    /// the TOML section; 0: unlimited).
    #[serde(skip, default = "crate::ws::default_max_pending_size")]
    pub max_pending_size: u64,
    /// The channel of the streams a GET request names with `stream` or
    /// `signed_stream` (`[streams] pubsub_channel`, not part of the TOML
    /// section; empty disables direct stream parameters).
    #[serde(skip, default = "default_pubsub_channel")]
    pub pubsub_channel: String,
}

fn default_pubsub_channel() -> String {
    SIGNED_STREAM_CHANNEL.to_owned()
}

impl Config {
    /// Upstream `NewConfig()`.
    pub fn new() -> Self {
        Self {
            enabled: false,
            path: "/events".to_owned(),
            max_pending_size: crate::ws::DEFAULT_MAX_PENDING_SIZE,
            pubsub_channel: SIGNED_STREAM_CHANNEL.to_owned(),
            ..Default::default()
        }
    }

    /// The channel of public and signed streams ([`Config::pubsub_channel`]).
    fn streams_channel(&self) -> &str {
        &self.pubsub_channel
    }

    /// Renders the settings as an annotated TOML section body (upstream `ToToml`).
    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# Enable Server-sent events support\n");
        out.push_str(if self.enabled { "enabled = true\n" } else { "# enabled = true\n" });
        out.push_str("# Server-sent events endpoint path\n");
        out.push_str(&format!("path = {}\n", cabby_core::toml_config::toml_quote(&self.path)));
        out.push_str("# Send pings as SSE comments (\": ping\") instead of ping events (always enabled in raw mode)\n");
        out.push_str(if self.comment_pings { "comment_pings = true\n" } else { "# comment_pings = true\n" });
        out.push_str("# Keepalive interval for comment-based pings (seconds)\n");
        out.push_str(&format!("# Defaults to the global ping_interval (if changed) or {DEFAULT_PING_INTERVAL}\n"));
        if self.ping_interval > 0 {
            out.push_str(&format!("ping_interval = {}\n", self.ping_interval));
        } else {
            out.push_str(&format!("# ping_interval = {DEFAULT_PING_INTERVAL}\n"));
        }
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`).
    pub fn decode_toml(&mut self, toml: &str) -> Result<(), String> {
        cabby_core::toml_config::decode(self, toml).map_err(|e| e.0)?;
        Ok(())
    }
}

cabby_core::toml_section!(Config, "sse.Config" {
    "enabled" => enabled,
    "path" => path,
    "comment_pings" => comment_pings,
    "ping_interval" => ping_interval,
});

fn log(level: Level, msg: &str, ids: &LogIds, attrs: &[Attr]) {
    if !crate::metrics::log_enabled(level) {
        return;
    }
    let mut all = Vec::with_capacity(attrs.len() + 3);
    all.push(Attr::new("sid", LogValue::String(ids.sid.clone())));
    if !ids.request_id.is_empty() {
        all.push(Attr::new("request_id", LogValue::String(ids.request_id.clone())));
    }
    all.push(transport_attr());
    all.extend_from_slice(attrs);
    crate::metrics::log(level, msg, &all);
}

/// `transport=sse`.
fn transport_attr() -> Attr {
    Attr::new("transport", LogValue::String("sse".into()))
}

fn error_attr(e: impl std::fmt::Display) -> Attr {
    Attr::new("error", LogValue::String(e.to_string()))
}

// ------------------------------------------------------------------ encoder

/// Encodes server messages as SSE events (upstream `sse.Encoder`). Decoding client
/// messages is unsupported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EventEncoder<const TERMINATED: bool> {
    /// Send only data messages, no protocol events.
    pub raw_data: bool,
    /// Send only the `message` field of replies as data.
    pub unwrap_data: bool,
    /// Send pings as comments.
    pub comment_pings: bool,
}

/// Standalone frames omit the blank line. The endpoint appends it during
/// encoding, once for the whole broadcast.
pub type Encoder = EventEncoder<false>;

/// Appends the value of a `data:` field: every line terminator (CRLF, CR or LF)
/// in `data` starts a new `data: ` field, so an SSE client joins the lines with
/// LF and gets the data back with its terminators as LF.
pub(crate) fn write_sse_data(out: &mut Vec<u8>, data: &[u8]) {
    // Slice membership scans long single-line payloads a word at a time.
    if !data.contains(&b'\n') && !data.contains(&b'\r') {
        out.extend_from_slice(data);
        return;
    }
    let mut rest = data;
    while let Some(pos) = rest.iter().position(|b| matches!(b, b'\r' | b'\n')) {
        out.extend_from_slice(&rest[..pos]);
        out.extend_from_slice(b"\ndata: ");
        let len = if rest[pos..].starts_with(b"\r\n") { 2 } else { 1 };
        rest = &rest[pos + len..];
    }
    out.extend_from_slice(rest);
}

/// Whether a value can be written as one SSE field (`event:`, `id:`): it has
/// no line terminator (D-098).
fn single_line(value: &str) -> bool {
    !value.contains(['\r', '\n'])
}

impl<const TERMINATED: bool> EventEncoder<TERMINATED> {
    fn index(&self) -> usize {
        usize::from(self.unwrap_data) | (usize::from(self.raw_data) << 1) | (usize::from(self.comment_pings) << 2)
    }

    /// Upstream `Encode`: `Ok(None)` is a nil frame (protocol events in raw mode).
    fn encode_message(&self, msg: &dyn EncodedMessageJson) -> Option<SentFrame> {
        use std::io::Write as _;
        let msg_type = msg.get_type();
        if msg_type == PING_TYPE && (self.raw_data || self.comment_pings) {
            return Some(SentFrame::text(Bytes::from_static(if TERMINATED {
                b": ping\n\n"
            } else {
                COMMENT_PING.as_bytes()
            })));
        }
        if self.raw_data && !msg_type.is_empty() {
            return None;
        }
        let reply = msg.as_reply();
        let size = reply.map_or(0, |r| match (&r.broadcast, &r.message) {
            (Some(data), _) => data.json().len(),
            (None, Some(serde_json::Value::String(s))) => s.len(),
            _ => 0,
        });
        let mut payload = Vec::with_capacity(128 + size);
        // D-098: only a single line can name an event or set its id.
        if !msg_type.is_empty() && single_line(&msg_type) {
            writeln!(payload, "event: {msg_type}").unwrap();
        }
        payload.extend_from_slice(b"data: ");
        match reply {
            Some(r) if r.kind.is_empty() && self.unwrap_data => match (&r.broadcast, &r.message) {
                (Some(data), _) => match data.as_str() {
                    Some(s) => write_sse_data(&mut payload, s.as_bytes()),
                    None => payload.extend_from_slice(data.json().as_bytes()),
                },
                (None, Some(serde_json::Value::String(s))) => write_sse_data(&mut payload, s.as_bytes()),
                (None, other) => cabby_core::gojson::write(&mut payload, other),
            },
            // Compact JSON escapes line terminators in every string.
            _ => msg.write_json(&mut payload),
        }
        if let Some(r) = reply
            && r.offset > 0
            && !r.epoch.is_empty()
            && !r.stream_id.is_empty()
            && single_line(&r.epoch)
            && single_line(&r.stream_id)
        {
            write!(payload, "\nid: {}{LAST_ID_DELIMITER}{}{LAST_ID_DELIMITER}{}", r.offset, r.epoch, r.stream_id)
                .unwrap();
        }
        if msg_type == "disconnect"
            && let Some(d) = msg.as_disconnect()
            && !d.reconnect
        {
            write!(payload, "\nretry: {RETRY_NO_RECONNECT}").unwrap();
        }
        if TERMINATED {
            payload.extend_from_slice(b"\n\n");
        }
        Some(SentFrame::text(payload))
    }
}

impl<const TERMINATED: bool> NodeEncoder for EventEncoder<TERMINATED> {
    fn id(&self) -> String {
        self.id_str().into_owned()
    }

    #[inline]
    fn id_str(&self) -> std::borrow::Cow<'_, str> {
        // Framed and standalone encoders cannot share a cached payload.
        const IDS: [[&str; 8]; 2] = [
            [SSE_ENCODER_ID, "sse:u", "sse:r", "sse:u:r", "sse:c", "sse:u:c", "sse:r:c", "sse:u:r:c"],
            ["sse:w", "sse:u:w", "sse:r:w", "sse:u:r:w", "sse:c:w", "sse:u:c:w", "sse:r:c:w", "sse:u:r:c:w"],
        ];
        std::borrow::Cow::Borrowed(IDS[usize::from(TERMINATED)][self.index()])
    }

    fn encode(&self, msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        self.encode_optional(msg)?.ok_or_else(no_frame)
    }

    fn encode_transmission(&self, raw: &str) -> Result<SentFrame, EncodeError> {
        self.encode_transmission_optional(raw)?.ok_or_else(no_frame)
    }

    fn decode(&self, _raw: &[u8]) -> Result<Message, EncodeError> {
        Err(EncodeError("unsupported".to_owned()))
    }

    fn encode_optional(&self, msg: &dyn EncodedMessageJson) -> Result<Option<SentFrame>, EncodeError> {
        Ok(self.encode_message(msg))
    }

    /// The transmission is decoded as a `common.Reply` (so its `message` numbers
    /// are `float64`, as upstream) and encoded.
    fn encode_transmission_optional(&self, raw: &str) -> Result<Option<SentFrame>, EncodeError> {
        let reply = cabby_core::common::Reply::from_json(raw.as_bytes()).map_err(|e| EncodeError(e.0))?;
        Ok(self.encode_message(&reply))
    }
}

// ------------------------------------------------------------------ connection

#[derive(Default)]
struct ConnState {
    established: bool,
    /// Messages written before the response started.
    backlog: Vec<u8>,
    /// A non-blocking write was refused before the response started: the
    /// writable handler runs once it starts.
    refused: bool,
    /// The writable handler, also given to the response writer.
    writable: Option<WritableHandler>,
    /// A write failed (the client took nothing for the write timeout, or is
    /// gone): later writes fail the same way, also once closed, so the
    /// session's writer sees the failure.
    failed: Option<ConnectionError>,
    /// Threads in [`Connection::wait_closed`].
    #[cfg(test)]
    waiting: usize,
}

/// A server-to-client event stream over an HTTP response (upstream `sse.Connection`).
/// Messages written before [`Connection::established`] are buffered; a
/// non-blocking write is refused once the buffer holds what the response's
/// queue takes ([`server::MAX_BUFFERED`]), so the session keeps the rest
/// within its pending size limit until the response starts.
///
/// Over the server's response writer the connection is non-blocking
/// ([`node::Connection::try_write_frame`]): an event the response's queue cannot
/// take is refused at once, the session keeps it, and the writer's writable
/// handler (the session's) runs once the client has read. So no thread waits
/// for a client that does not read; when such a client takes nothing for the
/// write timeout, writes fail (D-031, D-141). Other writers (tests, embedders)
/// are written synchronously, as before.
///
/// The state lock is never held while the response writer is written to, so
/// [`Connection::close`] never waits for a write. Writes are serialized by the
/// writer's own lock, taken before the state lock (never the other way round):
/// each event is one write, so events are not interleaved, and a write checks
/// `done` again once it holds the writer, so no write starts once `close` has
/// returned. A blocking write already waiting for the client then ends at once
/// without queuing its event ([`StopWaits`]), which frees the writer: the
/// handler finishes the response under the writer's lock, after any write in
/// progress, so nothing is written after the handler returns.
pub struct Connection {
    writer: SharedResponseWriter,
    state: Mutex<ConnState>,
    done: AtomicBool,
    /// Paired with the endpoint's `EventEncoder<true>`.
    terminated: bool,
    /// Notified when the connection is closed.
    closed: Condvar,
    ctx: CancellationToken,
    stop_waits: Option<StopWaits>,
    /// The writer queues without waiting ([`ResponseWriter::nonblocking`]).
    nonblocking: bool,
}

impl Connection {
    /// Upstream `NewConnection(w)`.
    pub fn new(writer: Box<dyn ResponseWriter>) -> Self {
        Self::with_writer(shared_writer(writer))
    }

    /// A connection writing to a writer the handler shares.
    pub fn with_writer(writer: SharedResponseWriter) -> Self {
        let (stop_waits, nonblocking) = {
            let w = lock_writer(&writer);
            (w.stop_waits_handle(), w.nonblocking())
        };
        Self {
            writer,
            state: Mutex::new(ConnState::default()),
            done: AtomicBool::new(false),
            terminated: false,
            closed: Condvar::new(),
            ctx: CancellationToken::new(),
            stop_waits,
            nonblocking,
        }
    }

    pub(crate) fn streaming(writer: SharedResponseWriter) -> Self {
        Self { terminated: true, ..Self::with_writer(writer) }
    }

    fn state(&self) -> MutexGuard<'_, ConnState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Unsupported for SSE.
    pub fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("unsupported".to_owned()))
    }

    /// Writes one event (the message and a blank line) and flushes; buffered until
    /// the response is established, dropped once closed.
    pub fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        self.send(msg).map(|_| ())
    }

    /// [`Connection::write`] of the concatenation of `parts`, without waiting
    /// for the client and without copying the parts: `Ok(false)` when the
    /// response cannot take the event now (nothing is written; the writable
    /// handler runs once it can). A writer that is not non-blocking is written
    /// as by [`Connection::write`].
    pub fn try_write(&self, parts: &[Bytes]) -> Result<bool, ConnectionError> {
        const END: Bytes = Bytes::from_static(b"\n\n");
        match parts {
            [] => self.send_parts(&[END]),
            [one] => self.send_parts(&[one.clone(), END]),
            [one, two] => self.send_parts(&[one.clone(), two.clone(), END]),
            _ => {
                let mut chunks = Vec::with_capacity(parts.len() + 1);
                chunks.extend_from_slice(parts);
                chunks.push(END);
                self.send_parts(&chunks)
            }
        }
    }

    /// The connection's state before a write: `Some` result when the write is
    /// done with (failed before, dropped once closed, or kept until the
    /// response is established; a non-blocking one is refused while the
    /// backlog holds [`server::MAX_BUFFERED`] bytes or more).
    fn before_write(&self, parts: &[Bytes], nonblocking: bool) -> Option<Result<bool, ConnectionError>> {
        let mut state = self.state();
        if let Some(err) = &state.failed {
            return Some(Err(err.clone()));
        }
        if self.is_done() {
            return Some(Ok(true));
        }
        if !state.established {
            if nonblocking && state.backlog.len() >= server::MAX_BUFFERED {
                state.refused = true;
                return Some(Ok(false));
            }
            for part in parts {
                state.backlog.extend_from_slice(part);
            }
            return Some(Ok(true));
        }
        None
    }

    /// The outcome of a write to the response writer `w`.
    fn after_write(&self, w: &mut dyn ResponseWriter, res: std::io::Result<bool>) -> Result<bool, ConnectionError> {
        match res {
            Ok(true) => {
                w.flush();
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(e) => {
                let mut state = self.state();
                // Closed while this write waited for the client: dropped, as after the close.
                if self.is_done() {
                    return Ok(true);
                }
                let err = ConnectionError(e.to_string());
                state.failed = Some(err.clone());
                Err(err)
            }
        }
    }

    /// One complete event, including its final blank line. The endpoint
    /// shares these chunks with all subscribers and queues them atomically.
    pub(crate) fn send_parts(&self, parts: &[Bytes]) -> Result<bool, ConnectionError> {
        if let Some(res) = self.before_write(parts, self.nonblocking) {
            return res;
        }
        let mut w = lock_writer(&self.writer);
        if self.is_done() {
            return Ok(true);
        }
        let res = if self.nonblocking {
            w.try_write(parts)
        } else {
            match parts {
                [one] => w.write(one),
                _ => w.write(&parts.concat()),
            }
            .map(|_| true)
        };
        self.after_write(&mut *w, res)
    }

    /// A synchronous write waits for room even on a channel response.
    fn send(&self, msg: &[u8]) -> Result<bool, ConnectionError> {
        let mut event = Vec::with_capacity(msg.len() + 2);
        event.extend_from_slice(msg);
        event.extend_from_slice(b"\n\n");
        let event = Bytes::from(event);
        if let Some(res) = self.before_write(std::slice::from_ref(&event), false) {
            return res;
        }
        let mut w = lock_writer(&self.writer);
        if self.is_done() {
            return Ok(true);
        }
        let res = w.write_bytes(event).map(|_| true);
        self.after_write(&mut *w, res)
    }

    /// Unsupported for SSE.
    pub fn write_binary(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("unsupported".to_owned()))
    }

    /// Pings are encoded messages; native pings are no-ops.
    pub fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }

    /// Cancelled when the connection is closed (upstream `Context()`).
    pub fn context(&self) -> CancellationToken {
        self.ctx.clone()
    }

    /// Marks the connection closed: later writes are dropped, and a write that
    /// waits for the client ends without its event. Does not wait for a write.
    pub fn close(&self, _code: i32, _reason: &str) {
        {
            let _state = self.state();
            if self.done.swap(true, Ordering::Release) {
                return;
            }
        }
        self.closed.notify_all();
        if let Some(stop) = &self.stop_waits {
            stop.stop();
        }
        self.ctx.cancel();
    }

    /// Waits, up to `limit`, until the connection is closed; a wait that
    /// may block holds no command pool seat or Tokio worker meanwhile
    /// ([`blocking::wait`](cabby_core::utils::blocking::wait)).
    fn wait_closed(&self, limit: Duration) {
        if self.is_done() {
            return;
        }
        cabby_core::utils::blocking::wait(|| {
            let mut state = self.state();
            #[cfg(test)]
            {
                state.waiting += 1;
            }
            state = self
                .closed
                .wait_timeout_while(state, limit, |_| !self.is_done())
                .unwrap_or_else(PoisonError::into_inner)
                .0;
            #[cfg(test)]
            {
                state.waiting -= 1;
            }
            drop(state);
        });
    }

    /// Whether the connection was closed (upstream unexported `done` field).
    pub fn is_done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }

    /// Whether the response failed with a write stall: data waited while the
    /// connection took nothing for the write timeout.
    pub(crate) fn timed_out(&self) -> bool {
        lock_writer(&self.writer).timed_out()
    }

    /// Marks the response as started and flushes buffered messages, then runs
    /// the writable handler if a write was refused meanwhile. The writer is
    /// taken first, so a write that sees the response started comes after the
    /// buffered messages.
    pub fn established(&self) {
        let mut w = lock_writer(&self.writer);
        let (backlog, writable) = {
            let mut state = self.state();
            state.established = true;
            let writable = if std::mem::take(&mut state.refused) { state.writable.clone() } else { None };
            (std::mem::take(&mut state.backlog), writable)
        };
        if !backlog.is_empty() {
            // Upstream ignores this error too: the next write reports a broken
            // response. The queue is empty here and the backlog holds what it
            // takes: this write does not wait.
            let _ = w.write_bytes(backlog.into());
            w.flush();
        }
        drop(w);
        if let Some(writable) = writable {
            writable();
        }
    }

    /// The underlying network connection, if any (upstream `Descriptor()`): none.
    pub fn descriptor(&self) -> Option<std::net::TcpStream> {
        None
    }
}

impl node::Connection for Connection {
    fn write(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
        Connection::write(self, msg, deadline)
    }

    fn write_binary(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
        Connection::write_binary(self, msg, deadline)
    }

    fn write_ping(&self, deadline: Instant) -> Result<(), ConnectionError> {
        Connection::write_ping(self, deadline)
    }

    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Connection::read(self)
    }

    fn close(&self, code: i32, reason: &str) {
        Connection::close(self, code, reason);
    }

    fn closing(&self) {
        if let Some(stop) = &self.stop_waits {
            stop.wind_down();
        }
    }

    fn write_frame(&self, frame: &Arc<SentFrame>, deadline: Instant) -> Result<(), ConnectionError> {
        match frame.frame_type {
            FrameType::Text if self.terminated => {
                let msg = frame.payload.strip_suffix(b"\n\n").unwrap_or(&frame.payload);
                self.write(msg, deadline)
            }
            FrameType::Text => self.write(&frame.payload, deadline),
            FrameType::Binary => self.write_binary(&frame.payload, deadline),
            FrameType::Close => {
                self.close(frame.close_code, &frame.close_reason);
                Ok(())
            }
        }
    }

    fn nonblocking(&self) -> bool {
        self.nonblocking
    }

    /// Queues an event without waiting for the client (`Ok(false)`: the
    /// response's queue is full). The response's own write timeout applies.
    fn try_write_frame(&self, frame: &Arc<SentFrame>, _timeout: Duration) -> Result<bool, ConnectionError> {
        match frame.frame_type {
            FrameType::Text if self.terminated => self.send_parts(std::slice::from_ref(&frame.payload)),
            FrameType::Text => self.try_write(std::slice::from_ref(&frame.payload)),
            FrameType::Binary => Connection::write_binary(self, &frame.payload, Instant::now()).map(|()| true),
            FrameType::Close => {
                Connection::close(self, frame.close_code, &frame.close_reason);
                Ok(true)
            }
        }
    }

    fn set_writable_handler(&self, handler: Box<dyn Fn() + Send + Sync>) {
        let handler: WritableHandler = Arc::from(handler);
        self.state().writable = Some(handler.clone());
        lock_writer(&self.writer).set_writable_handler(handler);
    }
}

// ------------------------------------------------------------------ requests

/// A request as seen by the handler (method, URI, headers, body). HTTP/1.x requests
/// get a `Connection: keep-alive` response header. A [`ConnInfo`] extension, when
/// present, gives the peer address and TLS state.
pub type Request = http::Request<Vec<u8>>;

/// The request as the server's request inspection sees it.
fn http_request(req: &Request) -> HttpRequest {
    let (mut parts, ()) = http::Request::new(()).into_parts();
    parts.method = req.method().clone();
    parts.uri = req.uri().clone();
    parts.version = req.version();
    parts.headers = req.headers().clone();
    let conn = req.extensions().get::<ConnInfo>().copied().unwrap_or_default();
    HttpRequest::from_parts(&parts, &conn)
}

/// The request target: path and query.
fn target(req: &Request) -> &str {
    req.uri().path_and_query().map_or("", |pq| pq.as_str())
}

/// Go `r.URL.Query().Get(key)`; a value that is not valid UTF-8 once decoded is
/// converted lossily (D-122).
fn param(req: &Request, key: &str) -> String {
    query_param(target(req), key)
}

/// [`param`] for a parameter that names the subscription (its identifier, channel
/// or stream): a value that is not valid UTF-8 once decoded is an error (D-120).
fn name_param(req: &Request, key: &str) -> Result<String, Error> {
    query_param_utf8(target(req), key).map_err(|e| Error(e.to_string()))
}

/// Go `r.Header.Get(name)`: the value's bytes as they arrived. Values that are
/// not ASCII are kept; invalid UTF-8 is converted lossily (the `Origin` the CORS
/// headers compare; the `Last-Event-ID` is read as bytes).
fn header<'a>(req: &'a Request, name: &str) -> std::borrow::Cow<'a, str> {
    req.headers().get(name).map_or(std::borrow::Cow::Borrowed(""), |v| String::from_utf8_lossy(v.as_bytes()))
}

/// `map[string]string{...}` as Go's `utils.ToJSON` writes it (sorted keys).
fn identifier_json(pairs: &[(&str, &str)]) -> String {
    let map: std::collections::BTreeMap<&str, &str> = pairs.iter().copied().collect();
    cabby_core::gojson::to_string(&map)
}

/// The subscribe command a GET request names, if any (upstream
/// `subscribeCommandFromGetRequest`); public and signed streams are
/// subscribed through `streams_channel`. The parameter that names the
/// subscription must be valid UTF-8 once decoded (D-120).
pub(crate) fn subscribe_command_from_get_request(
    req: &Request,
    streams_channel: &str,
) -> Result<Option<Message>, Error> {
    let mut identifier = name_param(req, IDENTIFIER_PARAM)?;

    if identifier.is_empty() {
        let channel = name_param(req, CHANNEL_PARAM)?;
        if !channel.is_empty() {
            identifier = identifier_json(&[("channel", &channel)]);
        }
    }

    // A public stream name.
    if identifier.is_empty() {
        let stream = name_param(req, PUBLIC_STREAM_PARAM)?;
        if !stream.is_empty() {
            if streams_channel.is_empty() {
                return Err(Error("pubsub channel is disabled".to_owned()));
            }
            identifier = identifier_json(&[("channel", streams_channel), ("stream_name", &stream)]);
        }
    }

    // A signed stream name.
    if identifier.is_empty() {
        let stream = name_param(req, SIGNED_STREAM_PARAM)?;
        if !stream.is_empty() {
            if streams_channel.is_empty() {
                return Err(Error("pubsub channel is disabled".to_owned()));
            }
            identifier = identifier_json(&[("channel", streams_channel), ("signed_stream_name", &stream)]);
        }
    }

    // A Turbo Streams name.
    if identifier.is_empty() {
        let stream = name_param(req, TURBO_STREAMS_PARAM)?;
        if !stream.is_empty() {
            identifier = identifier_json(&[("channel", TURBO_STREAMS_CHANNEL), ("signed_stream_name", &stream)]);
        }
    }

    if identifier.is_empty() {
        return Ok(None);
    }

    let mut msg = Message { command: "subscribe".to_owned(), identifier, ..Default::default() };

    // Go splits the header's bytes. An offset or epoch that is not UTF-8,
    // decoded with U+FFFD, reaches Go's outcome (no number, no such epoch); a
    // stream name that is not UTF-8 names no stream Cabby has (D-149).
    let last_id = req.headers().get("last-event-id").map_or(&[][..], |v| v.as_bytes());
    if !last_id.is_empty() {
        let delimiter = LAST_ID_DELIMITER.as_bytes()[0];
        let parts: Vec<&[u8]> = last_id.splitn(3, |b| *b == delimiter).collect();
        if let [offset, epoch, stream] = parts[..] {
            let offset = parse_uint(&String::from_utf8_lossy(offset)).map_err(|cause| {
                Error(format!("failed to parse last event id: {}, cause: {cause}", String::from_utf8_lossy(last_id)))
            })?;
            let stream = std::str::from_utf8(stream)
                .map_err(|_| Error("header \"Last-Event-ID\" names a stream that is not valid UTF-8".to_owned()))?;
            let epoch = String::from_utf8_lossy(epoch).into_owned();
            let mut streams = std::collections::HashMap::new();
            streams.insert(stream.to_owned(), HistoryPosition { offset, epoch });
            msg.history = HistoryRequest { streams, ..Default::default() };
        }
    }

    let since = param(req, HISTORY_SINCE_PARAM);
    if !since.is_empty() {
        let since_int: i64 = since.parse().map_err(|e: std::num::ParseIntError| {
            Error(format!(
                "failed to parse history since value: {since}, cause: {}",
                go_parse_error("ParseInt", &since, &e)
            ))
        })?;
        msg.history.since = since_int;
    }

    Ok(Some(msg))
}

/// Go `strconv.ParseUint(s, 10, 64)`, with Go's error text: digits only (no
/// sign, which Rust's integer parsing takes).
pub(crate) fn parse_uint(s: &str) -> Result<u64, String> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("strconv.ParseUint: parsing {s:?}: invalid syntax"));
    }
    s.parse().map_err(|e: std::num::ParseIntError| go_parse_error("ParseUint", s, &e))
}

/// Go's `strconv` error text for a failed integer parse.
fn go_parse_error(func: &str, input: &str, e: &std::num::ParseIntError) -> String {
    let reason = match e.kind() {
        std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => "value out of range",
        _ => "invalid syntax",
    };
    format!("strconv.{func}: parsing {input:?}: {reason}")
}

/// A body over [`DEFAULT_MAX_BODY_SIZE`] (Go `http.MaxBytesError`).
fn body_too_large() -> Error {
    Error(server::BodyError::TooLarge(DEFAULT_MAX_BODY_SIZE as u64).to_string())
}

/// The commands of a POST body: one JSON command per non-empty line (upstream
/// `subscribeCommandFromPostRequest`).
pub(crate) fn subscribe_commands_from_post_body(body: &[u8]) -> Result<Vec<Message>, Error> {
    if body.len() > DEFAULT_MAX_BODY_SIZE {
        return Err(body_too_large());
    }
    let mut cmds = Vec::new();
    for line in body.split(|b| *b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let cmd = Message::from_json(line).map_err(|e| Error(format!("failed to parse command, cause: {e}")))?;
        cmds.push(cmd);
    }
    Ok(cmds)
}

/// What the request line and headers say about the subscribe commands (upstream
/// `subscribeCommandsFromRequest` without the body): the command of a GET, and
/// `None` for a POST, whose body has them. A POST whose `Content-Length` is over
/// [`DEFAULT_MAX_BODY_SIZE`] fails as reading its body would (D-096).
fn subscribe_commands_from_head(req: &Request, streams_channel: &str) -> Result<Option<Vec<Message>>, Error> {
    if req.method() == http::Method::GET {
        return match subscribe_command_from_get_request(req, streams_channel)? {
            Some(cmd) => Ok(Some(vec![cmd])),
            None => Err(Error("no channel provided".to_owned())),
        };
    }
    let announced = req.headers().get(http::header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    if announced.is_some_and(|len| len > DEFAULT_MAX_BODY_SIZE as u64) {
        return Err(body_too_large());
    }
    Ok(None)
}

/// An authenticated session and its connection.
type SseSession = (Arc<Session>, Arc<Connection>);

/// Builds and authenticates the session of a request (upstream `NewSSESession`):
/// `Ok(None)` when authentication was rejected.
fn new_sse_session(
    n: &Arc<Node>,
    c: &Config,
    writer: &SharedResponseWriter,
    req: &Request,
    info: &RequestInfo,
) -> Result<Option<SseSession>, Error> {
    let conn = Arc::new(Connection::streaming(writer.clone()));

    let unwrap_data = req.method() == http::Method::GET;
    let raw_param = param(req, RAW_PARAM).to_lowercase();
    let raw_data = matches!(raw_param.as_str(), "true" | "1" | "t" | "y");

    let comment_pings = raw_data || c.comment_pings;

    static ENCODERS: [std::sync::OnceLock<Arc<EventEncoder<true>>>; 8] = [const { std::sync::OnceLock::new() }; 8];
    let encoder = EventEncoder { unwrap_data, raw_data, comment_pings: c.comment_pings };
    let enc = ENCODERS[encoder.index()].get_or_init(|| Arc::new(encoder));

    let mut opts = vec![SessionOption::Encoder(enc.clone()), SessionOption::MaxPendingSize(c.max_pending_size)];

    if comment_pings && c.ping_interval > 0 {
        opts.push(SessionOption::PingInterval(crate::node::ping_interval_from_seconds(c.ping_interval)));
    }
    opts.extend(info.request_id_option());

    let session = Session::new(n, conn.clone(), &info.url, info.headers.clone(), &info.uid, opts);
    let res = n.authenticate(&session, &[]).map_err(|e| Error(e.0))?;

    match res {
        Some(res) if res.status == Status::Success => Ok(Some((session, conn))),
        // Rejected, or the session closed while authenticating (Go would get a
        // nil result here).
        _ => Ok(None),
    }
}

// ------------------------------------------------------------------ handler

pub use crate::server::SharedHeadersExtractor;

/// The CORS headers of the endpoint's responses (D-208): `GET` and `POST`,
/// with the `Last-Event-ID` of a reconnection and the default token header.
const CORS: server::Cors = server::Cors {
    allow_methods: "GET, POST, OPTIONS",
    allow_headers: concat!(server::cors_allow_headers!(), ", Last-Event-ID, X-JID"),
    expose_headers: None,
};

/// The SSE endpoint (upstream `SSEHandler`).
pub struct Handler {
    node: Arc<Node>,
    metrics: Option<Arc<dyn Instrumenter>>,
    shutdown: CancellationToken,
    extractor: Option<SharedHeadersExtractor>,
    config: Config,
    allowed_hosts: AllowedOrigins,
    /// How long reading a POST body may take ([`BODY_READ_TIMEOUT`]; shorter in tests).
    body_timeout: Duration,
    /// The response's write timeout ([`server::WRITE_TIMEOUT`]; shorter in tests).
    write_timeout: Duration,
}

/// Builds the SSE endpoint (upstream `SSEHandler(n, m, shutdownCtx,
/// headersExtractor, config, l)`). `shutdown` is cancelled on server shutdown
/// (upstream `ShutdownCtx`); open responses then get a `server_restart`
/// disconnect message.
pub fn sse_handler(
    node: Arc<Node>,
    metrics: Option<Arc<dyn Instrumenter>>,
    shutdown: CancellationToken,
    extractor: Option<SharedHeadersExtractor>,
    config: &Config,
) -> Handler {
    let allowed_hosts = AllowedOrigins::new(&config.allowed_origins);

    if let Some(m) = &metrics {
        m.register_gauge(METRICS_CLIENTS_NUM, "The number of active SSE clients");
    }

    Handler {
        node,
        metrics,
        shutdown,
        extractor,
        config: config.clone(),
        allowed_hosts,
        body_timeout: BODY_READ_TIMEOUT,
        write_timeout: server::WRITE_TIMEOUT,
    }
}

/// The SSE endpoint as a server handler: mount it at `config.path` (upstream
/// `wsServer.SetupHandler(config.SSE.Path, sseHandler)`).
pub fn handler(
    node: Arc<Node>,
    metrics: Option<Arc<dyn Instrumenter>>,
    shutdown: CancellationToken,
    extractor: Option<SharedHeadersExtractor>,
    config: &Config,
) -> impl server::Handler {
    Endpoint(Arc::new(sse_handler(node, metrics, shutdown, extractor, config)))
}

/// A session being streamed: disconnected from the node when dropped (upstream
/// `defer session.Disconnect("Closed", ws.CloseNormalClosure)`).
struct Active {
    session: Arc<Session>,
    conn: Arc<Connection>,
    ids: LogIds,
    metrics: Option<Arc<dyn Instrumenter>>,
}

/// The ids the records of a request name: `sid`, and `request_id` when the
/// request's `X-Request-ID` is not the session id (D-137).
struct LogIds {
    sid: String,
    request_id: String,
}

impl Drop for Active {
    fn drop(&mut self) {
        if let Some(m) = &self.metrics {
            m.gauge_decrement(METRICS_CLIENTS_NUM);
        }
        self.session.disconnect("Closed", CLOSE_NORMAL_CLOSURE);
    }
}

/// A session that failed to start streaming: disconnected when dropped.
struct SessionGuard(Option<Arc<Session>>);

impl Drop for SessionGuard {
    fn drop(&mut self) {
        if let Some(s) = self.0.take() {
            s.disconnect("Closed", CLOSE_NORMAL_CLOSURE);
        }
    }
}

/// A signed-in session whose subscriptions are still to be made: disconnected
/// when dropped (a blocking node call).
struct Started {
    session: Arc<Session>,
    conn: Arc<Connection>,
    ids: LogIds,
    /// The commands of a GET; `None` for a POST, whose body has them.
    cmds: Option<Vec<Message>>,
    guard: SessionGuard,
}

/// Runs a node call that may block (authentication, subscriptions, a
/// disconnect) off the async executor, on the node's command pool, as the
/// commands of a WebSocket session run: its seats bound the threads such calls
/// use at once, and a call waiting for an RPC gives its seat up. Before, each
/// call took a thread of Tokio's blocking pool, so a burst of requests starting
/// or ending at once (a reconnecting crowd, a shutdown, clients closed together
/// for not reading) started up to 512 threads. `Err` when the call panicked.
pub(crate) async fn node_call<R: Send + 'static>(
    f: impl FnOnce() -> R + Send + 'static,
) -> Result<R, tokio::sync::oneshot::error::RecvError> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    node::execute(Box::new(move || {
        let _ = tx.send(f());
    }));
    rx.await
}

/// [`node_call`] for a call whose result is not needed.
async fn blocking(f: impl FnOnce() + Send + 'static) {
    let _ = node_call(f).await;
}

/// For a request that ended (the client went away, or the server ended the
/// connection of a response that failed): when the response failed with a
/// write stall, the session finds out through a write of its own
/// ([`probe_writes`]), so it counts a write timeout and a failed send and
/// disconnects. `true` once it has, within the write timeout.
pub(crate) async fn report_write_timeout(session: &Arc<Session>, conn: &Arc<Connection>) -> bool {
    let (session, stalled) = (session.clone(), conn.clone());
    let probed = node_call(move || {
        let failed = stalled.timed_out();
        if failed {
            probe_writes(&session);
        }
        failed
    })
    .await;
    probed.unwrap_or(false) && tokio::time::timeout(server::WRITE_TIMEOUT, conn.context().cancelled()).await.is_ok()
}

/// Makes `session` write, so that it finds out how its connection's writes
/// fail: the write is a ping, and its failure is handled as that of any
/// write (counted, then the session disconnects). The ping only probes: a
/// connection whose writes fail sends nothing.
fn probe_writes(session: &Arc<Session>) {
    session.send_ping();
}

impl Handler {
    /// Serves one request until it completes, the client goes away (`request_done`
    /// is cancelled) or the session is closed; the writer is finished on return.
    /// Blocks the calling thread (which must not be a Tokio worker); the server
    /// uses [`handler`] instead.
    pub fn serve(&self, req: Request, w: Box<dyn ResponseWriter>, request_done: &CancellationToken) {
        let w = shared_writer(w);
        if let Some(active) = self.prepare(&req, &w) {
            server::runtime_handle().block_on(self.wait(&active, request_done));
            drop(active);
        }
        lock_writer(&w).finish();
    }

    /// [`Handler::serve`] for the async server: blocking node calls run on the
    /// node's command pool ([`node_call`]), the body read and the wait are async.
    async fn serve_async(
        self: Arc<Self>,
        req: Request,
        body: Incoming,
        w: Box<dyn ResponseWriter>,
        request_done: CancellationToken,
    ) {
        let w = shared_writer(w);
        match self.clone().prepare_async(req, body, w.clone()).await {
            Ok(Some(active)) => {
                self.wait(&active, &request_done).await;
                blocking(move || drop(active)).await;
            }
            Ok(None) => {}
            Err(_) => lock_writer(&w).write_header(500),
        }
        lock_writer(&w).finish();
    }

    /// Everything up to streaming for a request whose body is in memory: the
    /// checks of [`Handler::start`], the commands, the subscriptions. `None` when
    /// the response is complete.
    fn prepare(&self, req: &Request, w: &SharedResponseWriter) -> Option<Active> {
        let mut started = self.start(req, w)?;
        let cmds = match started.cmds.take() {
            Some(cmds) => cmds,
            None => self.body_commands(&started.ids, subscribe_commands_from_post_body(req.body()), w)?,
        };
        self.subscribe(started, &cmds, w)
    }

    /// [`Handler::prepare`] on the server: the body of a POST is read once the
    /// session is signed in, at most [`DEFAULT_MAX_BODY_SIZE`] bytes within the
    /// body timeout (D-097); other bodies, and those of requests answered before,
    /// are not read. `Err` when a blocking step panicked.
    async fn prepare_async(
        self: Arc<Self>,
        req: Request,
        body: Incoming,
        w: SharedResponseWriter,
    ) -> Result<Option<Active>, tokio::sync::oneshot::error::RecvError> {
        let (this, writer) = (self.clone(), w.clone());
        let started = node_call(move || this.start(&req, &writer)).await?;
        // The body of a request answered by now, or of a GET, is not read. It is
        // dropped only here, so a body that has arrived meanwhile is drained by
        // hyper and the connection stays open.
        let Some(mut started) = started else { return Ok(None) };
        let cmds = match started.cmds.take() {
            Some(cmds) => {
                drop(body);
                Ok(cmds)
            }
            None => self.read_commands(body).await,
        };
        // Leaving out the session (answered 400) disconnects it: a blocking call too.
        node_call(move || {
            let cmds = self.body_commands(&started.ids, cmds, &w)?;
            self.subscribe(started, &cmds, &w)
        })
        .await
    }

    /// The commands of a POST body, read with the size limit and the body timeout.
    async fn read_commands(&self, body: Incoming) -> Result<Vec<Message>, Error> {
        match server::read_body_within(body, Some(DEFAULT_MAX_BODY_SIZE as u64), self.body_timeout).await {
            Ok(body) => subscribe_commands_from_post_body(&body),
            Err(e) => Err(Error(e.to_string())),
        }
    }

    /// The commands of a POST body, or `None` once a failure to get them is
    /// answered (400).
    fn body_commands(
        &self,
        ids: &LogIds,
        cmds: Result<Vec<Message>, Error>,
        w: &SharedResponseWriter,
    ) -> Option<Vec<Message>> {
        match cmds {
            Ok(cmds) => Some(cmds),
            Err(e) => {
                log(Level::Error, "failed to build subscribe command", ids, &[error_attr(e)]);
                lock_writer(w).write_header(400);
                None
            }
        }
    }

    /// The checks and the sign-in, from the request line and headers alone
    /// (D-096): preflight, method, response headers, request id, the commands of
    /// a GET (or the announced size of a POST body), authentication. `None` when
    /// the response is complete.
    fn start(&self, req: &Request, w: &SharedResponseWriter) -> Option<Started> {
        let method = req.method();
        {
            let mut w = lock_writer(w);
            let origin = header(req, "Origin");
            write_cors_headers_with(w.headers_mut(), &origin, &self.allowed_hosts, &CORS);

            // Respond to preflight requests.
            if method == http::Method::OPTIONS {
                w.write_header(200);
                return None;
            }

            // SSE only supports GET and POST requests.
            if method != http::Method::GET && method != http::Method::POST {
                w.write_header(405);
                return None;
            }

            // A page on an origin that is not allowed, as a WebSocket upgrade (D-207).
            if self.allowed_hosts.refuses(&origin, &header(req, "Sec-Fetch-Site")) {
                crate::metrics::log(Level::Debug, "request origin not allowed", &[transport_attr()]);
                DisconnectReason::Origin.count(self.node.instrumenter().as_ref());
                w.write_header(403);
                return None;
            }

            let h = w.headers_mut();
            let set = |h: &mut http::HeaderMap, name: &'static str, value: &str| {
                if let Ok(v) = http::HeaderValue::from_str(value) {
                    h.insert(name, v);
                }
            };
            set(h, "x-anycable-version", crate::version::ANYCABLE_COMPAT);
            set(h, "x-cabby-version", crate::version::CABBY);
            if matches!(req.version(), http::Version::HTTP_10 | http::Version::HTTP_11 | http::Version::HTTP_09) {
                // An endpoint MUST NOT generate an HTTP/2 message containing
                // connection-specific header fields (RFC 7540).
                set(h, "connection", "keep-alive");
            }
            set(h, "content-type", "text/event-stream; charset=utf-8");
            set(h, "x-content-type-options", "nosniff");
            set(h, "x-accel-buffering", "no");
            set(h, "cache-control", "private, no-cache, no-store, must-revalidate, max-age=0");
            set(h, "pragma", "no-cache");
            set(h, "expire", "0");
        }

        let status = |code: u16| lock_writer(w).write_header(code);

        let extractor = self.extractor.as_deref().map(|e| e as &dyn HeadersExtractor);
        let info = match RequestInfo::for_session(&http_request(req), extractor, self.config.request_id_as_session_id) {
            Ok(info) => info,
            Err(_) => {
                status(400);
                return None;
            }
        };
        let ids = LogIds { sid: info.uid.clone(), request_id: info.request_id.clone() };

        let cmds = match subscribe_commands_from_head(req, self.config.streams_channel()) {
            Ok(cmds) => cmds,
            Err(e) => {
                log(Level::Error, "failed to build subscribe command", &ids, &[error_attr(e)]);
                status(400);
                return None;
            }
        };

        // Finally, a session can be established.
        let (session, conn) = match new_sse_session(&self.node, &self.config, w, req, &info) {
            Ok(Some(s)) => s,
            Ok(None) => {
                log(Level::Error, "authentication failed", &ids, &[]);
                status(401);
                return None;
            }
            Err(e) => {
                log(Level::Error, "failed to establish sesssion", &ids, &[error_attr(e)]);
                status(400);
                return None;
            }
        };

        // Accepted, then closed by a remote disconnect that arrived meanwhile
        // (D-213): the response carries what the session got, its welcome and
        // the remote disconnect, and ends, without subscriptions.
        if session.is_closed() {
            log(Level::Debug, "session closed while authenticating", &ids, &[]);
            respond_closed(&conn, w, 200, CLOSED_SESSION_WAIT);
            return None;
        }

        // The session leaves the node when done, also when a subscription fails.
        let guard = SessionGuard(Some(session.clone()));
        Some(Started { session, conn, ids, cmds, guard })
    }

    /// Subscribes a started session and starts the response. `None` when the
    /// response is complete.
    fn subscribe(&self, started: Started, cmds: &[Message], w: &SharedResponseWriter) -> Option<Active> {
        let Started { session, conn, ids, mut guard, .. } = started;
        let status = |code: u16| lock_writer(w).write_header(code);

        // Closed meanwhile (a remote disconnect, the server stopping), before
        // a command or after the last: the response carries what the session
        // got, and ends.
        let closed = || {
            let closed = session.is_closed();
            if closed {
                log(Level::Debug, "session closed while subscribing", &ids, &[]);
                respond_closed(&conn, w, 200, CLOSED_SESSION_WAIT);
            }
            closed
        };
        for cmd in cmds {
            if closed() {
                return None;
            }
            match self.node.try_subscribe(&session, cmd) {
                // Refused by a per-connection limit and disconnected by its
                // overrun (D-200): the rest of the batch is not subscribed,
                // and the response carries what the session sent.
                Err(Refusal::Overrun) => {
                    log(Level::Debug, "session closed by its rate limits", &ids, &[]);
                    respond_closed(&conn, w, 429, CLOSED_SESSION_WAIT);
                    return None;
                }
                // Refused by a per-connection limit: the client got
                // `reject_subscription`, and the request goes on with its
                // other subscriptions (D-200).
                Err(_) => {}
                Ok(Ok(Some(res))) if res.status == Status::Success => {}
                // Its result skipped, the session closed during the call:
                // answered as closed, before the next command or after the
                // last.
                Ok(Ok(None)) if session.is_closed() => {}
                Ok(Ok(Some(_))) => {
                    log(Level::Debug, "subscription rejected", &ids, &[]);
                    status(400);
                    return None;
                }
                Ok(Ok(None)) => {
                    log(
                        Level::Error,
                        "failed to subscribe",
                        &ids,
                        &[Attr::new("error", LogValue::String("<nil>".into()))],
                    );
                    status(400);
                    return None;
                }
                Ok(Err(e)) => {
                    log(Level::Error, "failed to subscribe", &ids, &[error_attr(e)]);
                    status(400);
                    return None;
                }
            }
        }
        if closed() {
            return None;
        }

        {
            let mut w = lock_writer(w);
            w.write_header(200);
            w.flush();
        }

        conn.established();
        // After what waited for the response (history included).
        lock_writer(w).live_stream(self.config.max_pending_size > 0);
        log(Level::Debug, "session established", &ids, &[]);

        if let Some(m) = &self.metrics {
            m.gauge_increment(METRICS_CLIENTS_NUM);
        }
        guard.0 = None;
        Some(Active { session, conn, ids, metrics: self.metrics.clone() })
    }

    /// Streams until the request ends or the session closes; on server shutdown
    /// the client gets a `server_restart` disconnect message first.
    async fn wait(&self, active: &Active, request_done: &CancellationToken) {
        let conn_done = active.conn.context();
        let ids = &active.ids;
        let mut shutdown_received = false;
        loop {
            tokio::select! {
                () = self.shutdown.cancelled(), if !shutdown_received => {
                    shutdown_received = true;
                    log(Level::Debug, "server shutdown", ids, &[]);
                    let session = active.session.clone();
                    blocking(move || {
                        session.disconnect_with_message(
                            &DisconnectMessage::new(SERVER_RESTART_REASON, true),
                            SERVER_RESTART_REASON,
                        );
                    })
                    .await;
                }
                () = request_done.cancelled() => {
                    if report_write_timeout(&active.session, &active.conn).await {
                        return;
                    }
                    log(Level::Debug, "request terminated", ids, &[]);
                    let session = active.session.clone();
                    blocking(move || session.disconnect_now("Closed", CLOSE_NORMAL_CLOSURE)).await;
                    return;
                }
                () = conn_done.cancelled() => {
                    log(Level::Debug, "session completed", ids, &[]);
                    return;
                }
            }
        }
    }
}

/// The response of a session closed while it was authenticated or while
/// its subscriptions were made (`200`, D-213, D-200), or by the overrun of
/// its rate limits (`429`, D-200): `status`, with what the session sent. The remote disconnect's event comes before its
/// close, but a session closed from another thread (the hub's) may not have
/// it yet: the response ends once the close reaches `conn`, or after
/// `limit`. It starts first, so that what the session could not add to a
/// full backlog, and its close, go on (the writable handler).
fn respond_closed(conn: &Connection, w: &SharedResponseWriter, status: u16, limit: Duration) {
    lock_writer(w).write_header(status);
    conn.established();
    conn.wait_closed(limit);
}

/// [`Handler`] on the HTTP server: the body of a POST (its commands) is read once
/// the request is signed in, up to [`DEFAULT_MAX_BODY_SIZE`] and within the body
/// timeout (a larger, unreadable or late body is answered 400, as upstream's
/// `MaxBytesReader` and read errors are); other bodies are never read. The
/// response streams through a
/// [`ChannelResponseWriter`](crate::server::ChannelResponseWriter), and the client
/// going away ends the request.
struct Endpoint(Arc<Handler>);

impl server::Handler for Endpoint {
    fn call(&self, req: server::Request) -> ResponseFuture {
        let handler = self.0.clone();
        let (writer, client_gone, response) = server::channel_response_for(&req, handler.write_timeout);
        let conn = server::conn_info(&req);
        let (parts, body) = req.into_parts();
        let mut req = http::Request::from_parts(parts, Vec::new());
        req.extensions_mut().insert(conn);
        server::runtime_handle().spawn(handler.serve_async(req, body, Box::new(writer), client_gone));
        Box::pin(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records the body writes of a response, one entry per write.
    struct Writes {
        headers: http::HeaderMap,
        writes: Arc<Mutex<Vec<String>>>,
        nonblocking: bool,
    }

    /// A [`Writes`] writer (`nonblocking` or not), and its writes.
    fn recorded(nonblocking: bool) -> (Arc<Mutex<Vec<String>>>, SharedResponseWriter) {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let w =
            shared_writer(Box::new(Writes { headers: http::HeaderMap::new(), writes: writes.clone(), nonblocking }));
        (writes, w)
    }

    /// How long the tests let a closed session's response wait.
    const CLOSED_WAIT: Duration = Duration::from_secs(5);

    impl server::ResponseWriter for Writes {
        fn nonblocking(&self) -> bool {
            self.nonblocking
        }
        fn headers_mut(&mut self) -> &mut http::HeaderMap {
            &mut self.headers
        }
        fn write_header(&mut self, _status: u16) {}
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.writes.lock().unwrap().push(String::from_utf8_lossy(data).into_owned());
            Ok(data.len())
        }
        fn flush(&mut self) {}
    }

    #[tokio::test]
    async fn the_endpoint_queues_one_chunk_per_event() {
        use crate::node::Connection as _;
        use http_body_util::BodyExt;
        let (mut w, _gone, response) = server::channel_response();
        w.flush();
        let conn = Connection::streaming(shared_writer(Box::new(w)));
        conn.established();
        let reply = cabby_core::common::Reply { message: Some("one\r\ntwo".into()), ..Default::default() };
        let encoder = EventEncoder::<true> { unwrap_data: true, ..Default::default() };
        let frame = Arc::new(encoder.encode(&reply).unwrap());
        assert!(conn.try_write_frame(&frame, Duration::ZERO).unwrap());
        let chunk = response.await.into_body().frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(chunk, "data: one\ndata: two\n\n");
        assert_eq!(frame.payload.as_ptr(), chunk.as_ptr());
    }

    /// Pins D-213: a session closed from another thread (the hub's) while
    /// it was authenticated has not sent its remote disconnect yet when the
    /// handler sees it closed. The response waits for the session's close,
    /// and so carries the welcome and the disconnect.
    #[test]
    fn deviation_d213_a_session_closed_from_another_thread_ends_with_its_disconnect() {
        let (writes, w) = recorded(false);
        let conn = Arc::new(Connection::with_writer(w.clone()));
        conn.write(b"welcome", Instant::now()).unwrap();
        let responded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hub = {
            let (conn, responded) = (conn.clone(), responded.clone());
            std::thread::spawn(move || {
                crate::node::test_support::wait_until("the response waits, or ends", || {
                    conn.state().waiting == 1 || responded.load(std::sync::atomic::Ordering::SeqCst)
                });
                conn.write(b"disconnect", Instant::now()).unwrap();
                conn.close(CLOSE_NORMAL_CLOSURE, "Closed remotely");
            })
        };
        let started = Instant::now();
        respond_closed(&conn, &w, 200, CLOSED_WAIT);
        let waited = started.elapsed();
        let sent = writes.lock().unwrap().concat();
        responded.store(true, std::sync::atomic::Ordering::SeqCst);
        hub.join().unwrap();
        assert_eq!("welcome\n\ndisconnect\n\n", sent);
        assert!(waited < CLOSED_WAIT / 2, "woken by the close, not the limit: {waited:?}");
    }

    /// Pins D-213 for a session whose backlog is full: the disconnect event
    /// it could not add waits for the response to start (its writable
    /// handler), and so does its close. The response starts, then waits, so
    /// it ends with the event, without waiting out its limit.
    #[test]
    fn deviation_d213_a_closed_session_with_a_full_backlog_ends_with_its_disconnect() {
        let (writes, w) = recorded(true);
        let conn = Arc::new(Connection::with_writer(w.clone()));
        assert!(conn.try_write(&[Bytes::from(vec![b'x'; server::MAX_BUFFERED])]).unwrap(), "the backlog, full");
        let disconnect = || Bytes::from_static(b"disconnect");
        let parked = Arc::downgrade(&conn);
        node::Connection::set_writable_handler(
            &*conn,
            Box::new(move || {
                if let Some(conn) = parked.upgrade() {
                    conn.try_write(&[disconnect()]).unwrap();
                    conn.close(CLOSE_NORMAL_CLOSURE, "Closed remotely");
                }
            }),
        );
        assert!(!conn.try_write(&[disconnect()]).unwrap(), "refused, parked");

        let started = Instant::now();
        respond_closed(&conn, &w, 200, CLOSED_WAIT);
        let waited = started.elapsed();
        assert!(writes.lock().unwrap().concat().ends_with("x\n\ndisconnect\n\n"));
        assert!(waited < CLOSED_WAIT / 2, "not the limit: {waited:?}");
    }

    /// The wait of a closed session's response gives its Tokio worker up
    /// (as other synchronous waits do): the session's close, a task of the
    /// same one-worker runtime, runs meanwhile.
    #[test]
    fn a_closed_sessions_response_waits_without_holding_its_tokio_worker() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let (writes, w) = recorded(false);
        let conn = Arc::new(Connection::with_writer(w.clone()));
        conn.write(b"welcome", Instant::now()).unwrap();
        let waited = rt.block_on(async {
            let responding = {
                let conn = conn.clone();
                tokio::spawn(async move {
                    let started = Instant::now();
                    respond_closed(&conn, &w, 200, CLOSED_WAIT);
                    started.elapsed()
                })
            };
            let conn = conn.clone();
            tokio::spawn(async move {
                while conn.state().waiting == 0 && !conn.is_done() {
                    tokio::task::yield_now().await;
                }
                conn.write(b"disconnect", Instant::now()).unwrap();
                conn.close(CLOSE_NORMAL_CLOSURE, "Closed remotely");
            });
            responding.await.unwrap()
        });
        assert_eq!("welcome\n\ndisconnect\n\n", writes.lock().unwrap().concat());
        assert!(waited < CLOSED_WAIT / 2, "not the limit: {waited:?}");
    }

    #[test]
    fn data_lines_split_on_every_terminator() {
        let enc = Encoder { unwrap_data: true, ..Default::default() };
        let encode = |s: &str| {
            let reply = cabby_core::common::Reply { message: Some(s.into()), ..Default::default() };
            enc.encode(&reply).unwrap().payload
        };
        assert_eq!(encode("a\r\nb\rc\nd"), "data: a\ndata: b\ndata: c\ndata: d");
        assert_eq!(encode(""), "data: ");
        assert_eq!(encode("x\r"), "data: x\ndata: ");
    }

    #[test]
    fn get_identifiers_are_go_json_maps() {
        assert_eq!(r#"{"channel":"room_1"}"#, identifier_json(&[("channel", "room_1")]));
        assert_eq!(
            r#"{"channel":"$pubsub","stream_name":"chat_1"}"#,
            identifier_json(&[("channel", "$pubsub"), ("stream_name", "chat_1")])
        );
    }

    /// Accepts every subscription (`streams` is the stream of every
    /// subscription) and every connection, or none; counts sign-ins and keeps
    /// the session ids they were for.
    struct App {
        sign_in: bool,
        sign_ins: std::sync::atomic::AtomicUsize,
        /// The names of the threads sign-ins and subscriptions ran on.
        threads: Mutex<Vec<String>>,
        sids: Mutex<Vec<String>>,
    }

    impl App {
        fn new(sign_in: bool) -> Self {
            Self {
                sign_in,
                sign_ins: std::sync::atomic::AtomicUsize::new(0),
                threads: Mutex::new(Vec::new()),
                sids: Mutex::default(),
            }
        }

        fn record_thread(&self) {
            let name = std::thread::current().name().unwrap_or_default().to_owned();
            self.threads.lock().unwrap().push(name);
        }
    }

    impl cabby_core::common::Controller for App {
        fn start(&self) -> Result<(), cabby_core::common::ControllerError> {
            Ok(())
        }
        fn shutdown(&self) -> Result<(), cabby_core::common::ControllerError> {
            Ok(())
        }
        fn authenticate(
            &self,
            sid: &str,
            _env: Option<&cabby_core::common::SessionEnv>,
        ) -> cabby_core::common::Outcome<cabby_core::common::ConnectResult> {
            self.sign_ins.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.record_thread();
            self.sids.lock().unwrap().push(sid.to_owned());
            let result = if self.sign_in {
                cabby_core::common::ConnectResult {
                    identifier: "ids".into(),
                    transmissions: vec![r#"{"type":"welcome"}"#.into()],
                    ..Default::default()
                }
            } else {
                cabby_core::common::ConnectResult { status: Status::Failure, ..Default::default() }
            };
            cabby_core::common::Outcome { result: Some(result), error: None }
        }
        fn subscribe(
            &self,
            _sid: &str,
            _env: Option<&cabby_core::common::SessionEnv>,
            _ids: &str,
            _channel: &str,
        ) -> cabby_core::common::Outcome<cabby_core::common::CommandResult> {
            self.record_thread();
            cabby_core::common::Outcome {
                result: Some(cabby_core::common::CommandResult {
                    streams: vec!["s1".into()],
                    transmissions: vec![r#"{"type":"confirm_subscription"}"#.into()],
                    ..Default::default()
                }),
                error: None,
            }
        }
        fn unsubscribe(
            &self,
            _sid: &str,
            _env: Option<&cabby_core::common::SessionEnv>,
            _ids: &str,
            _channel: &str,
        ) -> cabby_core::common::Outcome<cabby_core::common::CommandResult> {
            cabby_core::common::Outcome { result: None, error: None }
        }
        fn perform(
            &self,
            _sid: &str,
            _env: Option<&cabby_core::common::SessionEnv>,
            _ids: &str,
            _channel: &str,
            _data: &str,
        ) -> cabby_core::common::Outcome<cabby_core::common::CommandResult> {
            cabby_core::common::Outcome { result: None, error: None }
        }
        fn disconnect(
            &self,
            _sid: &str,
            _env: Option<&cabby_core::common::SessionEnv>,
            _ids: &str,
            _subscriptions: &[String],
        ) -> Result<(), cabby_core::common::ControllerError> {
            Ok(())
        }
    }

    /// The endpoint mounted at `/events` on a started server, for a node whose
    /// application confirms subscriptions to stream `s1` ([`App`]); `prepare`
    /// runs on the node before it starts.
    fn served(prepare: impl FnOnce(&Arc<Node>)) -> (Arc<Node>, Arc<server::HttpServer>, std::net::SocketAddr) {
        let node = Node::new(node::Config::new(), vec![node::NodeOption::Controller(Arc::new(App::new(true)))]);
        let subscriber = Arc::new(node::LegacySubscriber::new(node.clone()));
        node.set_broker(Arc::new(cabby_core::broker::Legacy::new(subscriber)));
        prepare(&node);
        node.start().unwrap();

        let srv = server::HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        srv.setup_handler("/events", handler(node.clone(), None, srv.shutdown_token(), None, &Config::new()));
        srv.start().unwrap();
        let addr = srv.local_addr().unwrap();
        (node, srv, addr)
    }

    /// Pins D-178: a request whose stream the pub/sub cannot carry is answered
    /// 400, as one whose subscription the application rejects.
    #[test]
    fn deviation_d178_a_stream_pubsub_cannot_carry_is_answered_400() {
        use std::io::{BufRead, BufReader, Write};

        let (node, _srv, addr) = served(|node| crate::pubsub::refuse_stream(node, "s1"));
        let mut s = std::net::TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        write!(s, "GET /events?stream=s1 HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let mut status = String::new();
        BufReader::new(s).read_line(&mut status).unwrap();
        assert!(status.to_lowercase().starts_with("http/1.1 400"), "{status}");
        assert_eq!(0, node.hub().streams_size());
    }

    /// The mounted endpoint over a real socket: headers on an early 400, then a
    /// streamed response with protocol events, a broadcast, and cleanup when the
    /// client goes away.
    #[test]
    fn serves_on_the_http_server() {
        use std::io::{BufRead, BufReader, Write};

        let (node, srv, addr) = served(|_| {});

        let open = |target: &str| {
            let mut s = std::net::TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            write!(s, "GET {target} HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
            let mut r = BufReader::new(s);
            let mut head = Vec::new();
            loop {
                let mut line = String::new();
                r.read_line(&mut line).unwrap();
                if line.trim_end().is_empty() {
                    break;
                }
                head.push(line.trim_end().to_lowercase());
            }
            (head, r)
        };

        let (head, _) = open("/events");
        assert!(head[0].starts_with("http/1.1 400"), "{head:?}");
        assert!(head.contains(&"connection: keep-alive".to_owned()), "{head:?}");
        assert!(head.contains(&"content-type: text/event-stream; charset=utf-8".to_owned()), "{head:?}");

        let (head, mut r) = open("/events?stream=s1");
        assert!(head[0].starts_with("http/1.1 200"), "{head:?}");
        let mut read_until = |needle: &str| {
            let mut seen = String::new();
            while !seen.contains(needle) {
                let mut line = String::new();
                assert!(r.read_line(&mut line).unwrap() > 0, "EOF before {needle:?}: {seen}");
                seen.push_str(&line);
            }
        };
        read_until("event: welcome\ndata: {\"type\":\"welcome\"}");
        read_until("event: confirm_subscription");
        let deadline = Instant::now() + Duration::from_secs(5);
        while node.size() != 1 {
            assert!(Instant::now() < deadline, "session not registered");
            std::thread::sleep(Duration::from_millis(10));
        }
        node.broadcast(&cabby_core::common::StreamMessage {
            stream: "s1".into(),
            data: r#"{"a":1}"#.into(),
            ..Default::default()
        });
        read_until(r#"data: {"a":1}"#);
        drop(r);

        // The client is gone: the session leaves once the next write fails or the
        // server shuts down.
        srv.shutdown_token().cancel();
        let deadline = Instant::now() + Duration::from_secs(5);
        while node.size() != 0 {
            assert!(Instant::now() < deadline, "session not removed");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn get(target: &str, headers: &[(&str, &str)]) -> Request {
        let mut b = http::Request::builder().method("GET").uri(target);
        for (k, v) in headers {
            b = b.header(*k, *v);
        }
        b.body(Vec::new()).unwrap()
    }

    /// A GET request's public and signed streams are subscribed through the
    /// configured streams channel (`[streams] pubsub_channel`); an empty
    /// channel disables them while other subscriptions keep their channel.
    #[test]
    fn get_requests_subscribe_streams_through_the_configured_channel() {
        let identifier = |target: &str, pubsub_channel: &str| {
            let config = Config { pubsub_channel: pubsub_channel.to_owned(), ..Config::new() };
            subscribe_command_from_get_request(&get(target, &[]), config.streams_channel()).unwrap().unwrap().identifier
        };
        assert_eq!(r#"{"channel":"streams","stream_name":"s1"}"#, identifier("/?stream=s1", "streams"));
        assert_eq!(r#"{"channel":"streams","signed_stream_name":"x"}"#, identifier("/?signed_stream=x", "streams"));
        assert_eq!(r#"{"channel":"$pubsub","stream_name":"s1"}"#, identifier("/?stream=s1", "$pubsub"));
        let disabled = Config { pubsub_channel: String::new(), ..Config::new() };
        assert!(subscribe_command_from_get_request(&get("/?stream=s1", &[]), disabled.streams_channel()).is_err());
        assert!(
            subscribe_command_from_get_request(&get("/?signed_stream=x", &[]), disabled.streams_channel()).is_err()
        );
        assert_eq!(
            r#"{"channel":"Turbo::StreamsChannel","signed_stream_name":"t"}"#,
            identifier("/?turbo_signed_stream_name=t", "")
        );
        assert_eq!(r#"{"channel":"room"}"#, identifier("/?channel=room", ""));
    }

    /// Pins D-231: with `--no_pubsub_channel`, SSE GET requests naming
    /// `stream` or `signed_stream` are answered 400 without calling the app,
    /// while `channel` subscriptions keep working.
    #[test]
    fn deviation_d231_disabled_pubsub_channel_rejects_stream_params() {
        use std::io::BufRead;
        let mut config = Config::new();
        config.pubsub_channel.clear();
        let endpoint = Served::new(App::new(true), &config, BODY_READ_TIMEOUT);
        for target in ["/events?stream=s1", "/events?signed_stream=tok"] {
            let (mut stream, sent) = endpoint.send(&format!("GET {target} HTTP/1.1"));
            assert_eq!(400, answered_without_the_body(&mut stream, sent).status, "{target}");
        }
        let (stream, _) = endpoint.send("GET /events?channel=room HTTP/1.1");
        let mut reader = std::io::BufReader::new(stream);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).unwrap();
        assert!(status_line.starts_with("HTTP/1.1 200"), "{status_line}");
        read_until(&mut reader, "confirm_subscription");
    }

    #[test]
    fn last_event_id_and_history_since() {
        let req = get("/?channel=room_1&history_since=1700", &[("Last-Event-ID", "12/ep/stream/x")]);
        let cmd = subscribe_command_from_get_request(&req, SIGNED_STREAM_CHANNEL).unwrap().unwrap();
        assert_eq!(r#"{"channel":"room_1"}"#, cmd.identifier);
        assert_eq!(1700, cmd.history.since);
        let pos = &cmd.history.streams["stream/x"];
        assert_eq!((12, "ep"), (pos.offset, pos.epoch.as_str()));

        let req = get("/?channel=room_1", &[("Last-Event-ID", "x/ep/stream")]);
        assert!(subscribe_command_from_get_request(&req, SIGNED_STREAM_CHANNEL).is_err());

        let req = get("/?channel=room_1", &[("Last-Event-ID", "2/ep")]);
        let cmd = subscribe_command_from_get_request(&req, SIGNED_STREAM_CHANNEL).unwrap().unwrap();
        assert!(cmd.history.streams.is_empty());

        let req = get("/?channel=room_1&channel=room_2", &[]);
        let cmd = subscribe_command_from_get_request(&req, SIGNED_STREAM_CHANNEL).unwrap().unwrap();
        assert_eq!(r#"{"channel":"room_1"}"#, cmd.identifier);

        let req = get("/", &[]);
        assert!(subscribe_command_from_get_request(&req, SIGNED_STREAM_CHANNEL).unwrap().is_none());
    }

    /// M6 (independent review): an `EventSource` sends the last event id of a
    /// non-ASCII stream as raw UTF-8; Go reads header values as bytes, so the
    /// history position is kept. Before, such a value was ignored.
    #[test]
    fn last_event_id_of_a_non_ascii_stream() {
        let mut req = get("/?stream=caf%C3%A9", &[]);
        req.headers_mut().insert("last-event-id", http::HeaderValue::from_bytes("1/EPOCH/café".as_bytes()).unwrap());
        let cmd = subscribe_command_from_get_request(&req, SIGNED_STREAM_CHANNEL).unwrap().unwrap();
        let pos = &cmd.history.streams["café"];
        assert_eq!((1, "EPOCH"), (pos.offset, pos.epoch.as_str()));
    }

    /// The offset of a `Last-Event-ID` is digits only (Go `strconv.ParseUint`):
    /// a sign is invalid syntax.
    #[test]
    fn last_event_id_offset_is_digits_only() {
        for offset in ["+5", "-5", " 5", ""] {
            let mut req = get("/?stream=s", &[]);
            let id = format!("{offset}/EPOCH/s");
            req.headers_mut().insert("last-event-id", http::HeaderValue::from_str(&id).unwrap());
            assert_eq!(
                format!(
                    "failed to parse last event id: {id}, cause: strconv.ParseUint: parsing {offset:?}: invalid syntax"
                ),
                subscribe_command_from_get_request(&req, SIGNED_STREAM_CHANNEL).unwrap_err().0
            );
        }
    }

    /// Pins D-149: a `Last-Event-ID` whose stream part is not valid UTF-8
    /// fails the request (Go keeps the bytes, a position for no stream of the
    /// subscription); the other parts reach Go's outcome: an offset that is
    /// not UTF-8 doesn't parse, an epoch that is not UTF-8 matches no epoch
    /// (here U+FFFD).
    #[test]
    fn deviation_d149_a_last_event_id_stream_must_be_valid_utf8() {
        let with_last_id = |id: &[u8]| {
            let mut req = get("/?stream=s", &[]);
            req.headers_mut().insert("last-event-id", http::HeaderValue::from_bytes(id).unwrap());
            subscribe_command_from_get_request(&req, SIGNED_STREAM_CHANNEL)
        };
        assert_eq!(
            "header \"Last-Event-ID\" names a stream that is not valid UTF-8",
            with_last_id(b"1/EPOCH/s\xff").unwrap_err().0
        );
        let err = with_last_id(b"1\xff/EPOCH/s").unwrap_err();
        assert!(
            err.0.starts_with("failed to parse last event id: 1\u{FFFD}/EPOCH/s, cause: strconv.ParseUint"),
            "{}",
            err.0
        );
        let cmd = with_last_id(b"1/EP\xffOCH/s").unwrap().unwrap();
        assert_eq!((1, "EP\u{FFFD}OCH"), (cmd.history.streams["s"].offset, cmd.history.streams["s"].epoch.as_str()));
    }

    /// Pins D-120: the parameter that names the subscription (identifier,
    /// channel, public, signed or Turbo stream) must be valid UTF-8 once decoded
    /// (Go keeps the bytes; it writes each invalid byte of a JSON-encoded name as
    /// `\ufffd`). Parameters that are not consulted are not checked; the encoded
    /// U+FFFD is a name.
    #[test]
    fn deviation_d120_a_subscription_name_must_be_valid_utf8() {
        for (param, value) in [
            ("identifier", "%ff"),
            ("channel", "%fe"),
            ("stream", "%ff"),
            ("signed_stream", "a%C3"),
            ("turbo_signed_stream_name", "%ff"),
        ] {
            let err =
                subscribe_command_from_get_request(&get(&format!("/?{param}={value}"), &[]), SIGNED_STREAM_CHANNEL)
                    .unwrap_err();
            assert_eq!(format!("query parameter \"{param}\" is not valid UTF-8"), err.0);
        }
        let cmd = subscribe_command_from_get_request(&get("/?channel=room&stream=%ff", &[]), SIGNED_STREAM_CHANNEL)
            .unwrap()
            .unwrap();
        assert_eq!(r#"{"channel":"room"}"#, cmd.identifier);
        let cmd = subscribe_command_from_get_request(&get("/?stream=%EF%BF%BD", &[]), SIGNED_STREAM_CHANNEL)
            .unwrap()
            .unwrap();
        assert_eq!("{\"channel\":\"$pubsub\",\"stream_name\":\"\u{FFFD}\"}", cmd.identifier);
    }

    /// Pins D-122 for the SSE parameters that are parsed: a `history_since` that
    /// is not valid UTF-8 is converted lossily and fails to parse, as Go's bytes
    /// do (the error quotes U+FFFD where Go quotes the bytes); `raw` is not a
    /// true value either way.
    #[test]
    fn deviation_d122_parsed_parameters_that_are_not_utf8_are_decoded_lossily() {
        let err = subscribe_command_from_get_request(&get("/?stream=s&history_since=%ff", &[]), SIGNED_STREAM_CHANNEL)
            .unwrap_err();
        assert_eq!(
            "failed to parse history since value: \u{FFFD}, cause: strconv.ParseInt: parsing \"\u{FFFD}\": invalid syntax",
            err.0
        );
        assert_eq!("\u{FFFD}", param(&get("/?raw=%ff", &[]), "raw"));
    }

    /// A type, stream or epoch with a line terminator cannot be written as one
    /// field: the event has no `event:` or no `id:` field, and its data (where
    /// the JSON escapes the terminator) stays one `data:` field.
    #[test]
    fn deviation_d098_event_names_and_ids_are_single_lines() {
        use cabby_core::common::Reply;
        let frame = |r: &Reply| String::from_utf8(Encoder::default().encode(r).unwrap().payload.to_vec()).unwrap();
        let data = |r: &Reply| {
            let mut json = Vec::new();
            r.write_json(&mut json);
            format!("data: {}", String::from_utf8(json).unwrap())
        };

        let typed = |kind: &str| Reply { kind: kind.into(), ..Default::default() };
        assert_eq!("event: confirm\ndata: {\"type\":\"confirm\"}", frame(&typed("confirm")));
        for kind in ["a\nb", "a\rb", "a\r\nb", "x\n\ndata: y"] {
            let r = typed(kind);
            assert_eq!(data(&r), frame(&r), "{kind:?}");
            assert!(!frame(&r).contains(['\r', '\n']), "{kind:?}");
        }

        let stream = |stream_id: &str, epoch: &str| Reply {
            identifier: "c".into(),
            message: Some(serde_json::json!(1)),
            stream_id: stream_id.into(),
            epoch: epoch.into(),
            offset: 2,
            ..Default::default()
        };
        let r = stream("s", "ep");
        assert_eq!(format!("{}\nid: 2/ep/s", data(&r)), frame(&r));
        for (stream_id, epoch) in [("s\nx", "ep"), ("s\r\ndata: x", "ep"), ("s", "e\rp")] {
            let r = stream(stream_id, epoch);
            assert_eq!(data(&r), frame(&r), "{stream_id:?} {epoch:?}");
            assert!(!frame(&r).contains(['\r', '\n']), "{stream_id:?} {epoch:?}");
        }
    }

    /// The endpoint on a server bound to port 0 over a node with an [`App`]; POST
    /// bodies may take `body_timeout`.
    struct Served {
        node: Arc<Node>,
        metrics: Arc<crate::metrics::Metrics>,
        app: Arc<App>,
        srv: Arc<server::HttpServer>,
        addr: std::net::SocketAddr,
    }

    impl Served {
        fn new(app: App, config: &Config, body_timeout: Duration) -> Self {
            let app = Arc::new(app);
            let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
            let node = Node::new(
                node::Config::new(),
                vec![node::NodeOption::Controller(app.clone()), node::NodeOption::Instrumenter(metrics.clone())],
            );
            let subscriber = Arc::new(node::LegacySubscriber::new(node.clone()));
            node.set_broker(Arc::new(cabby_core::broker::Legacy::new(subscriber)));
            node.start().unwrap();
            let srv = server::HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
            let mut h = sse_handler(node.clone(), None, srv.shutdown_token(), None, config);
            h.body_timeout = body_timeout;
            srv.setup_handler("/events", Endpoint(Arc::new(h)));
            let addr = crate::server::tests::support::start(&srv);
            Self { node, metrics, app, srv, addr }
        }

        fn signing_in(sign_in: bool) -> Self {
            Self::new(App::new(sign_in), &Config::new(), BODY_READ_TIMEOUT)
        }

        /// Sends a request head with `Host` and the given lines, and nothing else.
        fn send(&self, head: &str) -> (std::net::TcpStream, Instant) {
            use std::io::Write;
            let mut stream = crate::server::tests::support::connect(self.addr);
            write!(stream, "{head}\r\nHost: x\r\n\r\n").unwrap();
            (stream, Instant::now())
        }

        fn wait_for_sessions(&self, n: usize) {
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.node.size() != n {
                assert!(Instant::now() < deadline, "{} sessions, not {n}", self.node.size());
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    impl Drop for Served {
        fn drop(&mut self) {
            self.srv.shutdown();
        }
    }

    /// Well under [`BODY_READ_TIMEOUT`]: an answer that does not wait for a body.
    const PROMPTLY: Duration = Duration::from_secs(1);

    /// Reads the response to a request whose announced body was not sent: it is
    /// the final response (no `100 Continue`: the body was never polled), and it
    /// comes promptly.
    fn answered_without_the_body(
        stream: &mut std::net::TcpStream,
        sent: Instant,
    ) -> crate::server::tests::support::RawResponse {
        let resp = crate::server::tests::support::read_response(stream);
        assert!(sent.elapsed() < PROMPTLY, "answered after {:?}", sent.elapsed());
        assert_ne!(100, resp.status, "the body was polled");
        resp
    }

    /// Reads SSE lines until `needle` has been read.
    fn read_until(r: &mut impl std::io::BufRead, needle: &str) {
        let mut seen = String::new();
        while !seen.contains(needle) {
            let mut line = String::new();
            assert!(r.read_line(&mut line).unwrap() > 0, "EOF before {needle:?}: {seen}");
            seen.push_str(&line);
        }
    }

    /// A request with a method the endpoint rejects is answered without waiting
    /// for the body its headers announce.
    #[test]
    fn deviation_d096_a_rejected_method_is_answered_without_its_body() {
        let endpoint = Served::signing_in(true);
        for method in ["PUT", "DELETE", "PATCH"] {
            let (mut stream, sent) =
                endpoint.send(&format!("{method} /events HTTP/1.1\r\nContent-Length: 10\r\nExpect: 100-continue"));
            assert_eq!(405, answered_without_the_body(&mut stream, sent).status, "{method}");
        }
        assert_eq!(0, endpoint.app.sign_ins.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// A preflight from an origin that is not allowed is answered 200 without
    /// `Access-Control-Allow-Origin` (the request it announces gets 403, D-207),
    /// and without waiting for the body its headers announce.
    #[test]
    fn deviation_d096_a_preflight_is_answered_without_its_body() {
        let mut config = Config::new();
        config.allowed_origins = "example.com".into();
        let endpoint = Served::new(App::new(true), &config, BODY_READ_TIMEOUT);
        let (mut stream, sent) = endpoint.send(
            "OPTIONS /events HTTP/1.1\r\nOrigin: http://other.example\r\nContent-Length: 10\r\nExpect: 100-continue",
        );
        let resp = answered_without_the_body(&mut stream, sent);
        assert_eq!(200, resp.status);
        assert_eq!(None, resp.header("access-control-allow-origin"));
        assert_eq!(Some("Origin"), resp.header("vary"));
    }

    /// Pins D-186 on SSE (CORS hosts from `allowed_origins`).
    #[test]
    fn deviation_d186_cors_credentials_only_for_listed_origins() {
        crate::server::tests::support::assert_cors_credentials_only_for_listed_origins("/events", |origins| {
            let mut config = Config::new();
            config.allowed_origins = origins.to_owned();
            let endpoint = Served::new(App::new(true), &config, BODY_READ_TIMEOUT);
            (endpoint.addr, endpoint)
        });
    }

    /// Pins D-207 on SSE: a GET, and a POST with a `text/plain` body (which a
    /// page sends without a preflight), from an origin `allowed_origins` does
    /// not allow, or without `Origin` but marked `Sec-Fetch-Site: cross-site`,
    /// are answered 403 before sign-in, without waiting for the body, and
    /// counted as `origin`. Requests from an allowed origin, or with no
    /// `Origin` otherwise, stream as before.
    #[test]
    fn deviation_d207_a_request_from_a_disallowed_origin_is_refused() {
        let mut config = Config::new();
        config.allowed_origins = "https://a.example".into();
        let endpoint = Served::new(App::new(true), &config, BODY_READ_TIMEOUT);
        let sign_ins = || endpoint.app.sign_ins.load(std::sync::atomic::Ordering::SeqCst);
        let post = "POST /events HTTP/1.1\r\nContent-Type: text/plain\r\nContent-Length: 10\r\nExpect: 100-continue";
        for (head, refused) in [
            ("GET /events?stream=s1 HTTP/1.1", "Origin: https://other.example"),
            (post, "Origin: https://other.example"),
            ("GET /events?stream=s1 HTTP/1.1", "Sec-Fetch-Site: cross-site"),
        ] {
            let (mut stream, sent) = endpoint.send(&format!("{head}\r\n{refused}\r\nCookie: session=1"));
            let resp = answered_without_the_body(&mut stream, sent);
            assert_eq!(403, resp.status, "{head} {refused}");
            assert_eq!(None, resp.header("access-control-allow-origin"), "{head}");
        }
        assert_eq!(0, sign_ins());
        assert_eq!(0, endpoint.node.size());
        let (series, rejected) = crate::node::test_support::counts(&endpoint.metrics);
        assert!(series.contains(&("origin", 3)) && rejected == 3, "{series:?} {rejected}");

        for origin in ["Origin: https://a.example\r\n", "", "Sec-Fetch-Site: same-origin\r\n"] {
            let (stream, _) = endpoint.send(&format!("GET /events?stream=s1 HTTP/1.1\r\n{origin}Cookie: session=1"));
            let mut r = std::io::BufReader::new(stream);
            let mut status = String::new();
            std::io::BufRead::read_line(&mut r, &mut status).unwrap();
            assert!(status.starts_with("HTTP/1.1 200"), "{origin:?}: {status}");
            read_until(&mut r, "event: confirm_subscription");
        }
        assert_eq!(3, sign_ins());
    }

    /// Pins D-208 on SSE: a preflight lets a page on an allowed origin send a
    /// GET with `Last-Event-ID` and the token header, and a POST with a JSON
    /// body.
    #[test]
    fn deviation_d208_a_preflight_allows_what_a_page_sends() {
        use crate::server::tests::support::assert_preflight_allows;
        let mut config = Config::new();
        config.allowed_origins = "https://a.example".into();
        let endpoint = Served::new(App::new(true), &config, BODY_READ_TIMEOUT);
        let origin = "https://a.example";
        assert_preflight_allows(endpoint.addr, "/events", origin, "GET", &["Last-Event-ID", "X-JID"]);
        assert_preflight_allows(endpoint.addr, "/events", origin, "POST", &["Content-Type", "X-JID"]);
    }

    /// Sign-in needs no body: a failed one is answered 401 without waiting for
    /// the body, for a POST (whose body would have the commands) and a GET.
    #[test]
    fn deviation_d096_a_failed_sign_in_is_answered_without_its_body() {
        let endpoint = Served::signing_in(false);
        for target in ["POST /events", "GET /events?stream=s1"] {
            let (mut stream, sent) =
                endpoint.send(&format!("{target} HTTP/1.1\r\nContent-Length: 10\r\nExpect: 100-continue"));
            let resp = answered_without_the_body(&mut stream, sent);
            assert_eq!(401, resp.status, "{target}");
            assert!(resp.body.is_empty(), "{target}");
        }
        assert_eq!(2, endpoint.app.sign_ins.load(std::sync::atomic::Ordering::SeqCst));
        endpoint.wait_for_sessions(0);
    }

    /// Sign-in comes before the body is read: a POST with commands that cannot
    /// be parsed and a failed sign-in is answered 401 (Go: 400).
    #[test]
    fn deviation_d096_sign_in_is_checked_before_the_body() {
        use std::io::Write;
        let endpoint = Served::signing_in(false);
        let (mut stream, _) = endpoint.send("POST /events HTTP/1.1\r\nContent-Length: 5");
        stream.write_all(b"nope\n").unwrap();
        assert_eq!(401, crate::server::tests::support::read_response(&mut stream).status);
    }

    /// A POST body announced over the limit is answered 400 before sign-in, as Go
    /// answers it once its read of the body fails, and the body is not read.
    #[test]
    fn deviation_d096_a_body_announced_over_the_limit_is_answered_before_sign_in() {
        let endpoint = Served::signing_in(true);
        let (mut stream, sent) = endpoint.send(&format!(
            "POST /events HTTP/1.1\r\nContent-Length: {}\r\nExpect: 100-continue",
            DEFAULT_MAX_BODY_SIZE + 1
        ));
        assert_eq!(400, answered_without_the_body(&mut stream, sent).status);
        assert_eq!(0, endpoint.app.sign_ins.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// The session id the application signs in for a GET with
    /// `X-Request-ID: <request_id>`.
    fn signed_in_sid(config: &Config, request_id: &str) -> String {
        let endpoint = Served::new(App::new(false), config, BODY_READ_TIMEOUT);
        let (mut stream, _) = endpoint.send(&format!("GET /events?stream=s1 HTTP/1.1\r\nX-Request-ID: {request_id}"));
        assert_eq!(401, crate::server::tests::support::read_response(&mut stream).status);
        endpoint.app.sids.lock().unwrap().pop().expect("a sign-in")
    }

    /// Pins D-137: by default an SSE session's id is generated, also when the
    /// request has a valid `X-Request-ID`; with `request_id_as_session_id` the
    /// header is the session id.
    #[test]
    fn deviation_d137_the_session_id_is_generated_by_default() {
        let sid = signed_in_sid(&Config::new(), "req-sse-1");
        assert_eq!(21, sid.len(), "{sid}");
        assert_ne!("req-sse-1", sid);
        let config = Config { request_id_as_session_id: true, ..Config::new() };
        assert_eq!("req-sse-1", signed_in_sid(&config, "req-sse-1"));
    }

    /// A GET has its command in the query: its body is never read, and the
    /// response streams although the announced body never arrives.
    #[test]
    fn deviation_d096_a_get_does_not_read_its_body() {
        let endpoint = Served::signing_in(true);
        let (stream, sent) =
            endpoint.send("GET /events?stream=s1 HTTP/1.1\r\nContent-Length: 10\r\nExpect: 100-continue");
        let mut r = std::io::BufReader::new(stream);
        let mut status = String::new();
        std::io::BufRead::read_line(&mut r, &mut status).unwrap();
        assert!(status.starts_with("HTTP/1.1 200"), "{status}");
        read_until(&mut r, "event: confirm_subscription");
        assert!(sent.elapsed() < PROMPTLY, "streaming after {:?}", sent.elapsed());
        endpoint.wait_for_sessions(1);
    }

    /// A signed-in POST whose body stalls is answered 400 when the body timeout
    /// passes, and its session leaves the node.
    #[test]
    fn deviation_d097_a_stalled_body_is_answered_at_the_deadline() {
        use std::io::Write;
        let timeout = Duration::from_millis(300);
        let endpoint = Served::new(App::new(true), &Config::new(), timeout);
        let (mut stream, _) = endpoint.send("POST /events HTTP/1.1\r\nContent-Length: 100\r\nExpect: 100-continue");
        // Signed in: the body is read now.
        assert_eq!(100, crate::server::tests::support::read_response(&mut stream).status);
        let reading = Instant::now();
        stream.write_all(br#"{"command":"#).unwrap();
        let resp = crate::server::tests::support::read_response(&mut stream);
        let elapsed = reading.elapsed();
        assert_eq!(400, resp.status);
        assert!(elapsed >= timeout && elapsed < timeout + PROMPTLY, "answered after {elapsed:?}");
        assert_eq!(1, endpoint.app.sign_ins.load(std::sync::atomic::Ordering::SeqCst));
        endpoint.wait_for_sessions(0);
    }

    /// A body that arrives in parts, all within the body timeout, is read: the
    /// response streams.
    #[test]
    fn deviation_d097_a_slow_body_within_the_deadline_is_served() {
        use std::io::Write;
        let endpoint = Served::new(App::new(true), &Config::new(), Duration::from_millis(900));
        let body = "{\"command\":\"subscribe\",\"identifier\":\"chat_1\"}\n";
        let (mut stream, _) = endpoint.send(&format!("POST /events HTTP/1.1\r\nContent-Length: {}", body.len()));
        for part in [&body[..10], &body[10..30], &body[30..]] {
            std::thread::sleep(Duration::from_millis(150));
            stream.write_all(part.as_bytes()).unwrap();
        }
        let mut r = std::io::BufReader::new(stream);
        let mut status = String::new();
        std::io::BufRead::read_line(&mut r, &mut status).unwrap();
        assert!(status.starts_with("HTTP/1.1 200"), "{status}");
        read_until(&mut r, "event: welcome");
        read_until(&mut r, "event: confirm_subscription");
        endpoint.wait_for_sessions(1);
    }

    /// The node calls of a request (sign-in, subscriptions) run on the node's
    /// command pool, as a WebSocket session's commands do: a burst of requests
    /// is served by its seats, not by a thread each. Before, they ran on Tokio's
    /// blocking pool, which started a thread per call running at once (up to
    /// 512).
    #[test]
    fn node_calls_of_a_request_run_on_the_command_pool() {
        let endpoint = Served::signing_in(true);
        let (stream, _) = endpoint.send("GET /events?stream=s1 HTTP/1.1");
        let mut r = std::io::BufReader::new(stream);
        read_until(&mut r, "event: confirm_subscription");
        let threads = endpoint.app.threads.lock().unwrap().clone();
        assert_eq!(vec!["cabby-command".to_owned(); 2], threads);
    }

    /// Pins D-131: an SSE response carries `x-cabby-version` (Cabby's version)
    /// next to `x-anycable-version`, which is unchanged.
    #[test]
    fn deviation_d131_responses_carry_the_cabby_version() {
        let endpoint = Served::signing_in(true);
        let (mut stream, _) = endpoint.send("GET /events?stream=s HTTP/1.1");
        let resp = crate::server::tests::support::read_response(&mut stream);
        assert_eq!(200, resp.status);
        assert_eq!(Some("1.6.23"), resp.header("x-anycable-version"));
        assert_eq!(Some(env!("CARGO_PKG_VERSION")), resp.header("x-cabby-version"));
    }

    /// Pins D-120 over a socket: a GET whose stream is not valid UTF-8 once
    /// decoded is answered 400 before sign-in, as the other GETs whose command
    /// cannot be built are; the encoded U+FFFD subscribes.
    #[test]
    fn deviation_d120_a_get_naming_a_stream_that_is_not_utf8_is_answered_400() {
        let endpoint = Served::signing_in(true);
        for target in ["/events?stream=%ff", "/events?stream=%fe"] {
            let (mut stream, _) = endpoint.send(&format!("GET {target} HTTP/1.1"));
            assert_eq!(400, crate::server::tests::support::read_response(&mut stream).status, "{target}");
        }
        assert_eq!(0, endpoint.app.sign_ins.load(std::sync::atomic::Ordering::SeqCst));
        let (stream, _) = endpoint.send("GET /events?stream=%EF%BF%BD HTTP/1.1");
        let mut r = std::io::BufReader::new(stream);
        read_until(&mut r, "event: confirm_subscription");
        endpoint.wait_for_sessions(1);
    }

    /// Waits (bounded, without sleeping) until `cond` holds.
    fn spin_until(what: &str, cond: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::yield_now();
        }
    }

    /// Closing a connection (TTL, disconnect, shutdown) does not wait for a
    /// write blocked on a client that reads nothing: `close` returns while the
    /// write waits for queue space, the write then ends without queuing its
    /// event, later writes are dropped, and the handler finishes the response
    /// at once. The client gets the events written before the close, whole.
    /// D-031: before, `close` waited up to the write timeout.
    #[test]
    fn deviation_d031_close_does_not_wait_for_a_blocked_write() {
        let (w, _gone, resp) =
            crate::server::channel_response_with_limits(4, Duration::from_secs(60), false, None, None);
        let writer = shared_writer(Box::new(w));
        let conn = Arc::new(Connection::with_writer(writer.clone()));
        conn.established();
        conn.write(b"data: one", Instant::now()).expect("the first event fills the queue");

        let (wrote_tx, wrote) = std::sync::mpsc::channel();
        {
            let conn = conn.clone();
            std::thread::spawn(move || {
                let _ = wrote_tx.send(conn.write(b"data: two", Instant::now()));
            });
        }
        // The blocked write holds the response writer while it waits for room.
        spin_until("the second write to wait", || writer.try_lock().is_err());

        let (closed_tx, closed) = std::sync::mpsc::channel();
        {
            let conn = conn.clone();
            std::thread::spawn(move || {
                conn.close(CLOSE_NORMAL_CLOSURE, "");
                let _ = closed_tx.send(());
            });
        }
        closed.recv_timeout(Duration::from_secs(5)).expect("close returns while the write waits");
        assert!(conn.is_done());
        assert!(conn.context().is_cancelled());
        assert_eq!(
            Ok(()),
            wrote.recv_timeout(Duration::from_secs(5)).expect("the waiting write ends once the connection is closed"),
            "a write ended by the close is dropped like a write after it"
        );
        assert_eq!(Ok(()), conn.write(b"data: three", Instant::now()));

        lock_writer(&writer).finish();
        let body = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            use http_body_util::BodyExt;
            resp.await.into_body().collect().await.unwrap().to_bytes()
        });
        assert_eq!("data: one\n\n", String::from_utf8_lossy(&body));
    }

    fn text(s: &str) -> Arc<SentFrame> {
        Arc::new(SentFrame::text(s.as_bytes().to_vec()))
    }

    /// A session's events waiting for a client that reads nothing are limited
    /// by `max_pending_size` (the WebSocket setting): past it the session is
    /// disconnected as too slow and counted, as a WebSocket client is.
    #[test]
    fn a_client_that_falls_max_pending_size_behind_is_disconnected() {
        let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let node = Node::new(
            node::Config::new(),
            vec![
                node::NodeOption::Controller(Arc::new(App::new(true))),
                node::NodeOption::Instrumenter(metrics.clone()),
            ],
        );
        let subscriber = Arc::new(node::LegacySubscriber::new(node.clone()));
        node.set_broker(Arc::new(cabby_core::broker::Legacy::new(subscriber)));
        node.start().unwrap();

        // The client never reads: the response takes 16 bytes.
        let (w, _gone, _resp) =
            crate::server::channel_response_with_limits(16, Duration::from_secs(60), false, None, None);
        let writer = shared_writer(Box::new(w));
        {
            let mut w = lock_writer(&writer);
            w.write_header(200);
            w.flush();
        }
        let req = get("/events?stream=s1", &[]);
        let info = RequestInfo::new(&http_request(&req), None).unwrap();
        let config = Config { max_pending_size: 300, ..Config::new() };
        let (session, conn) = new_sse_session(&node, &config, &writer, &req, &info).unwrap().expect("signed in");
        conn.established();

        // About 60 bytes each: the first is refused and kept, the others wait.
        let message = format!(r#"{{"message":"{}"}}"#, "x".repeat(40));
        for _ in 0..3 {
            session.send_json_transmission(&message);
        }
        assert!(!session.is_closed(), "fewer than max_pending_size bytes wait");
        for _ in 0..20 {
            session.send_json_transmission(&message);
        }
        assert!(session.is_closed(), "disconnected as too slow");
        let slow = metrics.counter(node::METRICS_DISCONNECTED_SLOW_CLIENTS).expect("the counter");
        assert_eq!(1, slow.value());
    }

    /// A node with a sign-in that accepts everyone, and its metrics.
    fn node_with_metrics() -> (Arc<Node>, Arc<crate::metrics::Metrics>) {
        let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let node = Node::new(
            node::Config::new(),
            vec![
                node::NodeOption::Controller(Arc::new(App::new(true))),
                node::NodeOption::Instrumenter(metrics.clone()),
            ],
        );
        let subscriber = Arc::new(node::LegacySubscriber::new(node.clone()));
        node.set_broker(Arc::new(cabby_core::broker::Legacy::new(subscriber)));
        node.start().unwrap();
        (node, metrics)
    }

    /// The endpoint with the D-202 tests' write timeout and
    /// `max_pending_size` over a node with metrics, on a server with
    /// `stream_stall_timeout`, run by `test` as a
    /// [`StreamEndpoint`](server::tests::support::StreamEndpoint) for stream `s1`.
    fn with_stall_test_endpoint(
        stream_stall_timeout: Option<Duration>,
        max_pending_size: u64,
        test: impl FnOnce(&server::tests::support::StreamEndpoint),
    ) {
        let (node, metrics) = node_with_metrics();
        let srv = server::HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        if let Some(timeout) = stream_stall_timeout {
            srv.set_stream_stall_timeout(timeout);
        }
        let config = Config { max_pending_size, ..Config::new() };
        let mut h = sse_handler(node.clone(), None, srv.shutdown_token(), None, &config);
        h.write_timeout = server::tests::support::STALL_TEST_WRITE_TIMEOUT;
        srv.setup_handler("/events", Endpoint(Arc::new(h)));
        test(&server::tests::support::StreamEndpoint {
            addr: server::tests::support::start(&srv),
            target: "/events?stream=s1",
            sessions: &|| node.size(),
            connections: &|| srv.open_connections(),
            publish: &|data: &str| {
                node.broadcast(&cabby_core::common::StreamMessage {
                    stream: "s1".into(),
                    data: format!(r#"{{"p":"{data}"}}"#),
                    ..Default::default()
                });
            },
            metrics: &metrics,
        });
        srv.shutdown();
    }

    /// Pins D-202 on SSE.
    #[test]
    fn deviation_d202_a_stopped_reader_is_disconnected_at_the_pending_limit() {
        with_stall_test_endpoint(None, crate::ws::DEFAULT_MAX_PENDING_SIZE, |endpoint| {
            endpoint.assert_a_stopped_reader_is_disconnected_at_the_pending_limit()
        });
    }

    /// Pins D-202 on SSE.
    #[test]
    fn deviation_d202_a_stopped_reader_is_disconnected_at_the_stream_stall_timeout() {
        let timeout = server::tests::support::STALL_TEST_STREAM_STALL_TIMEOUT;
        with_stall_test_endpoint(Some(timeout), crate::ws::DEFAULT_MAX_PENDING_SIZE, |endpoint| {
            endpoint.assert_a_stopped_reader_is_disconnected_at(timeout)
        });
    }

    /// Pins D-202 on SSE: with no pending limit and no
    /// `stream_stall_timeout`, a stream has the stall limit of a finished
    /// response.
    #[test]
    fn deviation_d202_without_a_pending_limit_a_stopped_reader_is_disconnected_at_the_stall_limit() {
        with_stall_test_endpoint(None, 0, |endpoint| {
            endpoint.assert_a_stopped_reader_is_disconnected_at(
                server::tests::support::STALL_TEST_WRITE_TIMEOUT * server::STALL_WRITE_TIMEOUTS,
            )
        });
    }

    /// Pins D-202 on SSE.
    #[test]
    fn deviation_d202_a_slow_reader_is_kept() {
        with_stall_test_endpoint(None, crate::ws::DEFAULT_MAX_PENDING_SIZE, |endpoint| {
            endpoint.assert_a_slow_reader_is_kept()
        });
    }

    /// Before the response starts (the subscriptions of the request are still
    /// being made), the connection keeps at most what the response's queue
    /// takes ([`server::MAX_BUFFERED`]); the session keeps the rest, up to
    /// `max_pending_size`, past which it is disconnected as too slow.
    #[test]
    fn events_before_the_response_starts_are_limited_by_max_pending_size() {
        let (node, metrics) = node_with_metrics();
        let (w, _gone, _resp) = crate::server::channel_response_with_limits(
            server::MAX_BUFFERED,
            Duration::from_secs(60),
            false,
            None,
            None,
        );
        let writer = shared_writer(Box::new(w));
        let req = get("/events?stream=s1", &[]);
        let info = RequestInfo::new(&http_request(&req), None).unwrap();
        let config = Config { max_pending_size: 300_000, ..Config::new() };
        let (session, _conn) = new_sse_session(&node, &config, &writer, &req, &info).unwrap().expect("signed in");

        let message = format!(r#"{{"message":"{}"}}"#, "x".repeat(100_000));
        // About 100,000 bytes each: the connection takes eleven (1 MiB), the
        // twelfth is refused and kept, the others wait in the session's queue.
        for _ in 0..14 {
            session.send_json_transmission(&message);
        }
        assert!(!session.is_closed(), "fewer than max_pending_size bytes wait in the session");
        for _ in 0..2 {
            session.send_json_transmission(&message);
        }
        assert!(session.is_closed(), "disconnected as too slow");
        let slow = metrics.counter(node::METRICS_DISCONNECTED_SLOW_CLIENTS).expect("the counter");
        assert_eq!(1, slow.value());
    }

    /// The events the session kept before the response started go out once it
    /// starts, after those the connection kept, in order.
    #[test]
    fn events_kept_before_the_response_starts_follow_it_in_order() {
        use http_body_util::BodyExt;
        let (node, _metrics) = node_with_metrics();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (w, _gone, resp) = crate::server::channel_response_with_limits(
            server::MAX_BUFFERED,
            Duration::from_secs(60),
            false,
            None,
            None,
        );
        let writer = shared_writer(Box::new(w));
        let req = get("/events?stream=s1", &[]);
        let info = RequestInfo::new(&http_request(&req), None).unwrap();
        let (session, conn) = new_sse_session(&node, &Config::new(), &writer, &req, &info).unwrap().expect("signed in");
        // The connection keeps the first eleven, the session the others.
        let padding = "x".repeat(100_000);
        for i in 0..16 {
            let padding = if i < 11 { padding.as_str() } else { "" };
            session.send_json_transmission(&format!(r#"{{"message":"m{i:02}:{padding}"}}"#));
        }
        assert!(!session.is_closed());
        {
            let mut w = lock_writer(&writer);
            w.write_header(200);
            w.flush();
        }
        conn.established();

        let mut body = rt.block_on(resp).into_body();
        let mut got = String::new();
        while !got.contains("m15:") {
            let frame = rt.block_on(async { tokio::time::timeout(Duration::from_secs(5), body.frame()).await });
            let frame = frame.expect("the events in time").expect("a frame").expect("data");
            got.push_str(&String::from_utf8_lossy(&frame.into_data().unwrap()));
        }
        let positions: Vec<usize> = (0..16).map(|i| got.find(&format!("m{i:02}:")).expect("every event")).collect();
        assert!(positions.is_sorted(), "{positions:?}");
        session.disconnect("test", CLOSE_NORMAL_CLOSURE);
    }

    /// D-141: over the server's response writer, an SSE connection takes
    /// events without waiting for the client: once the response's queue is
    /// full an event is refused at once (`Ok(false)`), and the writable
    /// handler (the session's) runs when the client has read. The refused
    /// event goes out then, whole and after the first. Before, the write
    /// waited for the client on a thread, up to the write timeout.
    #[test]
    fn deviation_d141_events_to_a_client_that_does_not_read_are_refused_at_once() {
        use crate::node::Connection as _;
        use http_body_util::BodyExt;
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (w, _gone, resp) =
            crate::server::channel_response_with_limits(16, Duration::from_secs(60), false, None, None);
        let writer = shared_writer(Box::new(w));
        let conn = Arc::new(Connection::with_writer(writer.clone()));
        assert!(conn.nonblocking(), "a channel response never makes a write wait");
        let (tx, writable) = std::sync::mpsc::channel();
        let tx = Mutex::new(tx);
        conn.set_writable_handler(Box::new(move || {
            let _ = tx.lock().unwrap().send(());
        }));
        {
            let mut w = lock_writer(&writer);
            w.write_header(200);
            w.flush();
        }
        conn.established();
        // 16 bytes with the blank line: the queue is full.
        assert_eq!(Ok(true), conn.try_write_frame(&text("data: one, two"), Duration::from_secs(60)));
        let (res_tx, res) = std::sync::mpsc::channel();
        {
            let conn = conn.clone();
            std::thread::spawn(move || {
                let _ = res_tx.send(conn.try_write_frame(&text("data: three"), Duration::from_secs(60)));
            });
        }
        assert_eq!(Ok(false), res.recv_timeout(Duration::from_secs(5)).expect("refused without waiting"));

        let mut body = rt.block_on(resp).into_body();
        // The event and its blank line, shared with the frame: two chunks.
        let mut first = Vec::new();
        while first.len() < 16 {
            let frame = rt.block_on(body.frame()).expect("a frame").expect("data");
            first.extend_from_slice(&frame.into_data().unwrap());
        }
        assert_eq!("data: one, two\n\n", String::from_utf8_lossy(&first));
        writable.recv_timeout(Duration::from_secs(5)).expect("the writable handler runs once the client read");
        assert_eq!(Ok(true), conn.try_write_frame(&text("data: three"), Duration::from_secs(60)));
        conn.close(CLOSE_NORMAL_CLOSURE, "");
        assert_eq!(Ok(true), conn.try_write_frame(&text("data: four"), Duration::from_secs(60)), "dropped once closed");
        lock_writer(&writer).finish();
        let rest = rt.block_on(body.collect()).unwrap().to_bytes();
        assert_eq!("data: three\n\n", String::from_utf8_lossy(&rest));
    }
}
