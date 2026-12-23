//! Durable Streams read API (upstream package `ds`, see `ds/DESIGN.md` upstream):
//! catch-up reads, long-poll and SSE over the broker's stream history.
//!
//! * Catch-up (`GET /ds/<stream>?offset=...`): history from the broker as a JSON
//!   array, with `Stream-Next-Offset`, `Stream-Cursor`, `Stream-Up-To-Date`,
//!   `Cache-Control` and an `ETag` (`304 Not Modified` on a match).
//! * Long-poll (`live=long-poll`): history if there is any, otherwise the session
//!   subscribes, reads the history again, and the first message the client does
//!   not have is the response ([`PollConnection`]); `204` after `poll_interval`,
//!   `410` on shutdown.
//! * SSE (`live=sse`): the session subscribes, then the history is written as a
//!   `data` event plus a `control` event, then live messages for up to `sse_ttl`:
//!   each message's data event is encoded once for all sessions of the stream, and
//!   each session writes it with a control event carrying its own cursor
//!   (`SseDataEncoder` over an `SseStream`, D-090).
//!
//! Live reads install the subscription before they read the history and hold live
//! messages until the history is written; messages the history delivered are
//! dropped (`Watermark`, D-089). A client that follows the offsets it gets
//! receives every message once, in order.
//! * `HEAD`: the tail offset.
//!
//! Requests are authenticated like any session (unless `skip_auth`), and the
//! stream is authorized with the streams controller (signed stream names).
//!
//! As in [`crate::sse`], setup runs on the node's command pool and the live wait
//! is async. Long-poll sessions have no pings: upstream's long-poll encoder encodes
//! pings as nothing, so they would never reach the client.

use std::collections::VecDeque;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use bytes::Bytes;
use cabby_core::broker::Broker;
use cabby_core::common::{Message, PING_TYPE, Status, StreamMessage};
use cabby_core::encoders::{EncodeError, EncodedMessageJson, Encoder as NodeEncoder, FrameType, SentFrame, no_frame};
use cabby_core::logger::{Attr, Level, LogValue, Logger};
use cabby_core::streams::StreamsController;
use cabby_core::{log_debug, log_error};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::metrics::Instrumenter;
use crate::node::{
    CLOSE_ABNORMAL_CLOSURE, CLOSE_GOING_AWAY, CLOSE_INTERNAL_SERVER_ERR, CLOSE_NORMAL_CLOSURE, Connection,
    ConnectionError, DisconnectReason, Node, Session, SessionOption,
};
use crate::server::{
    self, AllowedOrigins, HeadersExtractor, HttpRequest, RequestInfo, ResponseFuture, ResponseWriter,
    SharedResponseWriter, lock_writer, query_param, query_param_utf8, shared_writer, write_cors_headers_with,
};
use crate::sse;

/// Response header with the next offset to read from (opaque to clients).
pub const STREAM_OFFSET_HEADER: &str = "Stream-Next-Offset";
/// Response header with the CDN-collapsing cursor.
pub const STREAM_CURSOR_HEADER: &str = "Stream-Cursor";
/// Response header present when the response ends at the current end of the stream.
pub const STREAM_UP_TO_DATE_HEADER: &str = "Stream-Up-To-Date";
/// Request header for writer coordination (write side, unsupported).
pub const STREAM_SEQ_HEADER: &str = "Stream-Seq";
/// Request header for the stream TTL (write side, unsupported).
pub const STREAM_TTL_HEADER: &str = "Stream-TTL";
/// Request header for the stream expiry (write side, unsupported).
pub const STREAM_EXPIRES_AT_HEADER: &str = "Stream-Expires-At";

pub const OFFSET_QUERY_PARAM: &str = "offset";
/// Values: [`LONG_POLL_MODE`], [`SSE_MODE`].
pub const LIVE_QUERY_PARAM: &str = "live";
pub const CURSOR_QUERY_PARAM: &str = "cursor";
/// Signed stream name query parameter (stream authorization).
pub const SIGNED_STREAM_PARAM: &str = "signed";
/// Signed stream name header (stream authorization).
pub const SIGNED_STREAM_HEADER: &str = "x-signed";

/// The CORS headers of the endpoint's responses (D-208): reads (`GET`,
/// `HEAD`) with the headers a client sends (the signed stream name, the
/// `Last-Event-ID` of an SSE reconnection, `If-None-Match`, the default token
/// header), and the cursor headers and `ETag` readable by a page's script.
const CORS: server::Cors = server::Cors {
    allow_methods: "GET, HEAD, OPTIONS",
    allow_headers: concat!(server::cors_allow_headers!(), ", X-Signed, Last-Event-ID, If-None-Match, X-JID"),
    expose_headers: Some("Stream-Next-Offset, Stream-Cursor, Stream-Up-To-Date, ETag"),
};

pub const LONG_POLL_MODE: &str = "long-poll";
pub const SSE_MODE: &str = "sse";

/// Reserved offset: read from the start of the stream.
pub const START_OFFSET: &str = "-1";
/// Reserved offset: read from the current tail.
pub const NOW_OFFSET: &str = "now";

// Metric names (upstream unexported constants).
pub const METRICS_REQUESTS_TOTAL: &str = "ds_requests_total";
pub const METRICS_POLL_TOTAL: &str = "ds_poll_requests_total";
pub const METRICS_SSE_TOTAL: &str = "ds_sse_requests_total";
pub const METRICS_POLL_NUM: &str = "ds_poll_clients_num";
pub const METRICS_SSE_NUM: &str = "ds_sse_clients_num";

/// A DS operation failed (Go `error`), compared by message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DsError(pub String);

/// Durable Streams settings (upstream `ds.Config`, TOML table `[ds]`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(default)]
pub struct Config {
    pub enabled: bool,
    /// Mount path of the HTTP handler.
    pub path: String,
    /// Skip client authentication (stream authorization still applies).
    pub skip_auth: bool,
    /// Long-poll timeout in seconds.
    pub poll_interval: i64,
    /// Maximum lifetime of an SSE connection in seconds.
    pub sse_ttl: i64,
    /// Comment-ping interval for `live=sse` in seconds; 0: the global ping interval
    /// (if changed) or `sse::DEFAULT_PING_INTERVAL`.
    pub sse_ping_interval: i64,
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
    /// The channel a stream is subscribed through (`[streams]
    /// pubsub_channel`, not part of the TOML section; empty disables live
    /// reads).
    #[serde(skip, default = "default_pubsub_channel")]
    pub pubsub_channel: String,
}

fn default_pubsub_channel() -> String {
    PUBSUB_CHANNEL.to_owned()
}

cabby_core::toml_section!(Config, "ds.Config" {
    "enabled" => enabled,
    "path" => path,
    "skip_auth" => skip_auth,
    "poll_interval" => poll_interval,
    "sse_ttl" => sse_ttl,
    "sse_ping_interval" => sse_ping_interval,
});

impl Config {
    /// Upstream `NewConfig()`.
    pub fn new() -> Self {
        Self {
            enabled: false,
            path: "/ds".to_owned(),
            poll_interval: 10,
            sse_ttl: 60,
            max_pending_size: crate::ws::DEFAULT_MAX_PENDING_SIZE,
            pubsub_channel: PUBSUB_CHANNEL.to_owned(),
            ..Default::default()
        }
    }

    /// The channel a stream is subscribed through ([`Config::pubsub_channel`]).
    pub fn streams_channel(&self) -> &str {
        &self.pubsub_channel
    }

    /// Renders the settings as an annotated TOML section body (upstream `ToToml`).
    pub fn to_toml(&self) -> String {
        let ping = crate::sse::DEFAULT_PING_INTERVAL;
        let mut out = String::new();
        out.push_str("# Enable Durable Streams support\n");
        out.push_str(if self.enabled { "enabled = true\n" } else { "# enabled = true\n" });
        out.push_str("# Skip authentication (only authorize per-stream access)\n");
        out.push_str(if self.skip_auth { "skip_auth = true\n" } else { "# skip_auth = true\n" });
        out.push_str("# Durable Streams mount path\n");
        out.push_str(&format!("path = {}\n", cabby_core::toml_config::toml_quote(&self.path)));
        out.push_str("# Poll interval for live=poll mode (in seconds)\n");
        out.push_str(&format!("poll_interval = {}\n", self.poll_interval));
        out.push_str("# Max time to live for a SSE connection (in seconds)\n");
        out.push_str(&format!("sse_ttl = {}\n", self.sse_ttl));
        out.push_str("# Keepalive interval for comment-based pings in live=sse mode (in seconds)\n");
        out.push_str(&format!("# Defaults to the global ping_interval (if changed) or {ping}\n"));
        if self.sse_ping_interval > 0 {
            out.push_str(&format!("sse_ping_interval = {}\n", self.sse_ping_interval));
        } else {
            out.push_str(&format!("# sse_ping_interval = {ping}\n"));
        }
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`).
    pub fn decode_toml(&mut self, toml: &str) -> Result<(), DsError> {
        cabby_core::toml_config::decode(self, toml).map_err(|e| DsError(e.0))?;
        Ok(())
    }
}

/// Records of the handler before a session exists (upstream `l.With("transport", "ds")`).
fn log(level: Level, msg: &str, attrs: &[Attr]) {
    if !crate::metrics::log_enabled(level) {
        return;
    }
    let mut all = Vec::with_capacity(attrs.len() + 1);
    all.push(Attr::new("transport", LogValue::String("ds".into())));
    all.extend_from_slice(attrs);
    crate::metrics::log(level, msg, &all);
}

/// The session's logger (upstream `session.Log.With("ds", path)`, where
/// `session.Log` is the node's logger with the session id), with the request id
/// the server did not take as the session id (D-137).
fn session_logger(sid: &str, request_id: &str, path: &str) -> Logger {
    let log = Logger::default().with("context", "node").with("sid", sid);
    let log = if request_id.is_empty() { log } else { log.with("request_id", request_id) };
    log.with("ds", path)
}

fn attr(key: &str, value: impl std::fmt::Display) -> Attr {
    Attr::new(key, LogValue::String(value.to_string()))
}

// ------------------------------------------------------------------ offsets

/// Separates the offset and the epoch in an encoded offset.
const OFFSET_SEPARATOR: &str = "::";

/// Encodes an offset and a broker epoch into one opaque offset (`<offset>::<epoch>`,
/// `"0"` without an epoch).
pub fn encode_offset(offset: u64, epoch: &str) -> String {
    // Empty stream.
    if epoch.is_empty() {
        return "0".to_owned();
    }
    format!("{offset}{OFFSET_SEPARATOR}{epoch}")
}

/// Decodes an opaque offset into `(offset, epoch)`; the reserved offsets `""`, `"0"`,
/// `"-1"` and `"now"` decode as `(0, "")`.
pub fn decode_offset(offset: &str) -> Result<(u64, String), DsError> {
    if offset.is_empty() || offset == "0" || offset == START_OFFSET || offset == NOW_OFFSET {
        return Ok((0, String::new()));
    }

    let mut parts = offset.split(OFFSET_SEPARATOR);
    let number = sse::parse_uint(parts.next().unwrap_or_default()).map_err(DsError)?;
    let epoch = parts.next().unwrap_or_default().to_owned();
    Ok((number, epoch))
}

/// The messages' data as a JSON array (raw bytes, in order).
pub fn encode_json_batch(batch: &[StreamMessage]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(batch_size(batch));
    buf.push(b'[');
    for (i, msg) in batch.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        buf.extend_from_slice(msg.data.as_bytes());
    }
    buf.push(b']');
    buf
}

/// A batch as an SSE `data` event. A line terminator in the messages' data
/// starts another `data:` field, so the client gets the batch with its line
/// terminators as LF (D-099).
pub fn encode_sse_data_event(messages: &[StreamMessage]) -> Vec<u8> {
    let mut out = Vec::with_capacity(batch_size(messages) + 17);
    write_data_batch(&mut out, messages);
    out
}

fn batch_size(messages: &[StreamMessage]) -> usize {
    messages.iter().map(|m| m.data.len() + 1).sum::<usize>() + 2
}

fn write_data_batch(out: &mut Vec<u8>, messages: &[StreamMessage]) {
    out.extend_from_slice(b"event: data\ndata:[");
    for (i, m) in messages.iter().enumerate() {
        if i != 0 {
            out.push(b',');
        }
        sse::write_sse_data(out, m.data.as_bytes());
    }
    out.push(b']');
}

/// Reserve both events up front. Appending even a small control event to
/// a full history buffer would otherwise double its capacity.
pub(crate) fn history_events(messages: &[StreamMessage], offset: &str, cursor: &str) -> Bytes {
    let mut out = Vec::with_capacity(batch_size(messages) + offset.len() + cursor.len() + 128);
    write_data_batch(&mut out, messages);
    out.extend_from_slice(b"\n\n");
    write_control_event(&mut out, offset, cursor, true);
    out.extend_from_slice(b"\n\n");
    out.into()
}

/// Appends the `control` event payload. Go marshals a `map[string]interface{}`,
/// so the keys are sorted: `streamCursor`, `streamNextOffset`, `upToDate`.
fn write_control_json(out: &mut Vec<u8>, offset: &str, cursor: &str, up_to_date: bool) {
    out.push(b'{');
    if !cursor.is_empty() {
        out.extend_from_slice(br#""streamCursor":"#);
        cabby_core::gojson::write(out, cursor);
        out.push(b',');
    }
    out.extend_from_slice(br#""streamNextOffset":"#);
    cabby_core::gojson::write(out, offset);
    if up_to_date {
        out.extend_from_slice(br#","upToDate":true"#);
    }
    out.push(b'}');
}

/// Appends an SSE `control` event (without the blank line that ends it).
fn write_control_event(out: &mut Vec<u8>, offset: &str, cursor: &str, up_to_date: bool) {
    out.extend_from_slice(b"event: control\ndata:");
    write_control_json(out, offset, cursor, up_to_date);
}

/// The `control` event payload.
#[cfg(test)]
fn control_json(offset: &str, cursor: &str, up_to_date: bool) -> String {
    let mut out = Vec::new();
    write_control_json(&mut out, offset, cursor, up_to_date);
    String::from_utf8(out).expect("JSON is UTF-8")
}

/// An SSE `control` event with the next offset, the cursor and the up-to-date flag.
pub fn encode_sse_control_event(offset: &str, cursor: &str, up_to_date: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(96);
    write_control_event(&mut out, offset, cursor, up_to_date);
    out
}

/// Appends the SSE `data` event of one live message (an array, as catch-up data),
/// without the blank line that ends it.
fn write_data_event(out: &mut Vec<u8>, reply: &cabby_core::common::Reply) {
    out.extend_from_slice(b"event: data\ndata:[");
    reply.write_message_json(out);
    out.push(b']');
}

// ------------------------------------------------------------------ request parameters

/// A parsed DS read request (upstream `StreamParams`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StreamParams {
    /// The stream name in AnyCable (currently the path).
    pub name: String,
    pub signed_name: String,
    pub cursor: String,
    pub offset: u64,
    pub epoch: String,
    /// `""`, [`LONG_POLL_MODE`] or [`SSE_MODE`].
    pub live_mode: String,
    pub path: String,
    pub raw_offset: String,
}

/// The decoded path of a request target (Go `r.URL.Path`): `%XX` escapes are
/// decoded; a target with an invalid escape keeps its raw path. A path that is
/// not valid UTF-8 once decoded names no stream (D-104).
fn url_path(target: &str) -> Result<String, DsError> {
    let mut path = target.split(['?', '#']).next().unwrap_or_default();
    // An absolute URL (`http://host/path`): the path follows the authority. In an
    // origin-form target (`/path`), a `://` is part of the path, as in Go.
    if !path.starts_with('/')
        && let Some((_, rest)) = path.split_once("://")
    {
        path = rest.find('/').map_or("", |i| &rest[i..]);
    }
    String::from_utf8(server::percent_decode(path)).map_err(|_| DsError("stream name is not valid UTF-8".to_owned()))
}

/// Parses and validates a request against the mount path (upstream `StreamParamsFromReq`).
pub fn stream_params_from_req(req: &HttpRequest, c: &Config) -> Result<StreamParams, DsError> {
    // The stream name is the URL path below the mount path.
    let path = url_path(&req.target)?;
    let stream_path = path.strip_prefix(c.path.as_str()).unwrap_or(&path);
    let stream_path = stream_path.strip_prefix('/').unwrap_or(stream_path);

    if stream_path.is_empty() {
        return Err(DsError("stream is missing in the URL".to_owned()));
    }

    let mut offset_str = query_param(&req.target, OFFSET_QUERY_PARAM);
    let live_mode = query_param(&req.target, LIVE_QUERY_PARAM);
    let cursor = query_param(&req.target, CURSOR_QUERY_PARAM);

    if live_mode != LONG_POLL_MODE && live_mode != SSE_MODE && !live_mode.is_empty() {
        return Err(DsError("invalid live mode".to_owned()));
    }

    if offset_str.is_empty() && !live_mode.is_empty() {
        return Err(DsError("offset is missing for live mode".to_owned()));
    }

    // Catch-up reads start from the beginning by default.
    if offset_str.is_empty() {
        offset_str = START_OFFSET.to_owned();
    }

    let (offset, epoch) = decode_offset(&offset_str)?;

    // A signed stream name must be valid UTF-8 once decoded, as the path (D-120).
    let mut signed_name = query_param_utf8(&req.target, SIGNED_STREAM_PARAM).map_err(|e| DsError(e.to_string()))?;
    if signed_name.is_empty() {
        signed_name = req.header(SIGNED_STREAM_HEADER).to_owned();
    }

    Ok(StreamParams {
        name: stream_path.to_owned(),
        path: stream_path.to_owned(),
        signed_name,
        cursor,
        offset,
        epoch,
        raw_offset: offset_str,
        live_mode,
    })
}

/// The subscription identifier of a stream (upstream unexported
/// `subscribeIdentifier`).
#[derive(Serialize)]
struct SubscribeIdentifier<'a> {
    channel: &'a str,
    stream_name: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    signed_stream_name: &'a str,
}

/// Upstream `pubsubChannel`.
const PUBSUB_CHANNEL: &str = "$pubsub";

impl StreamParams {
    /// The subscribe command authorizing and subscribing to the stream through
    /// `channel` (the streams channel, [`Config::streams_channel`]).
    pub fn to_subscribe_command(&self, channel: &str) -> Message {
        let identifier =
            SubscribeIdentifier { channel, stream_name: &self.name, signed_stream_name: &self.signed_name };
        Message {
            command: "subscribe".to_owned(),
            identifier: cabby_core::gojson::to_string(&identifier),
            ..Default::default()
        }
    }
}

/// `Cache-Control` of successful catch-up and long-poll reads (DS spec §10.1,
/// upstream unexported `readCacheControl`).
pub fn read_cache_control(c: &Config, req: &HttpRequest, sp: &StreamParams) -> String {
    // The tail offset changes with each append, so it must not be cached.
    if sp.raw_offset == NOW_OFFSET {
        return "no-store".to_owned();
    }

    let visibility = if is_shared_cacheable(c, req) { "public" } else { "private" };

    format!("{visibility}, max-age=60, stale-while-revalidate=300")
}

/// Whether access is fully determined by the URL, so shared caches (CDNs) may store
/// the response: authentication is skipped and no signed name comes in a header
/// (upstream unexported `isSharedCacheable`).
fn is_shared_cacheable(c: &Config, req: &HttpRequest) -> bool {
    if !c.skip_auth {
        return false;
    }
    !query_param(&req.target, SIGNED_STREAM_PARAM).is_empty() || req.header(SIGNED_STREAM_HEADER).is_empty()
}

/// `"<base64(path)>:<requested offset>:<next offset>"` (upstream unexported `streamETag`).
fn stream_etag(sp: &StreamParams, next_offset: &str) -> String {
    let path = base64::engine::general_purpose::STANDARD.encode(sp.path.as_bytes());
    format!("\"{path}:{}:{next_offset}\"", sp.raw_offset)
}

/// Whether an `If-None-Match` value matches `etag` (upstream unexported `etagMatches`).
pub fn etag_matches(if_none_match: &str, etag: &str) -> bool {
    if if_none_match.is_empty() {
        return false;
    }
    if_none_match.split(',').map(str::trim).any(|c| c == "*" || c.strip_prefix("W/").unwrap_or(c) == etag)
}

/// The history to return for the requested offset (upstream unexported
/// `fetchHistory`): everything for the start offsets, nothing for `now`,
/// otherwise the messages after the offset in its epoch.
fn fetch_history(brk: &dyn Broker, sp: &StreamParams) -> Result<Vec<StreamMessage>, DsError> {
    let broker_error = |e: cabby_core::broker::BrokerError| DsError(e.message);

    if sp.raw_offset == START_OFFSET || sp.raw_offset == "0" {
        return brk.history_since(&sp.path, 0).map(Option::unwrap_or_default).map_err(broker_error);
    }

    if sp.raw_offset == NOW_OFFSET {
        return Ok(Vec::new());
    }

    if sp.epoch.is_empty() {
        return Err(DsError("no epoch in the offset".to_owned()));
    }

    brk.history_from(&sp.path, &sp.epoch, sp.offset).map_err(broker_error)
}

// ------------------------------------------------------------------ stream

/// Cursor epoch for CDN collapsing (2024-10-09 00:00:00 UTC, upstream `cursorEpoch`).
const CURSOR_EPOCH_UNIX: u64 = 1_728_432_000;

/// Cursor interval in seconds (upstream `cursorInterval`).
const CURSOR_INTERVAL: u64 = 20;

/// A durable stream connection: the node session plus the request (upstream `Stream`).
pub struct Stream {
    pub session: Option<Arc<Session>>,
    pub params: StreamParams,
    pub conn: Option<Arc<dyn Connection>>,
    next_cursor: Mutex<Option<String>>,
}

impl Stream {
    /// `&Stream{Params: params}`.
    pub fn new(params: StreamParams) -> Self {
        Self { session: None, params, conn: None, next_cursor: Mutex::new(None) }
    }

    /// The CDN-collapsing cursor (DS spec §8.1): the current 20-second interval since
    /// 2024-10-09, strictly greater than the client's cursor; memoized per stream.
    pub fn next_cursor(&self) -> String {
        let mut next = self.next_cursor.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(c) = next.as_ref() {
            return c.clone();
        }

        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        let since_epoch = now.as_secs_f64() - CURSOR_EPOCH_UNIX as f64;
        let mut current = (since_epoch / CURSOR_INTERVAL as f64) as i64;

        // A client cursor at or past the current interval: return a strictly
        // greater one (1 to 60 intervals ahead) to keep cursors progressing.
        // Cursors too large to advance that far are ignored, as in AnyCable 1.6.23.
        if !self.params.cursor.is_empty()
            && let Ok(client) = self.params.cursor.parse::<i64>()
            && client >= current
            && client <= i64::MAX - 61
        {
            let jitter = (now.as_nanos() % 60) as i64;
            current = client + 1 + jitter;
        }

        let cursor = current.to_string();
        *next = Some(cursor.clone());
        cursor
    }
}

// ------------------------------------------------------------------ encoders

const DS_NOOP_ENCODER_ID: &str = "dsnull";
const DS_POLL_ENCODER_ID: &str = "dspoll";
const DS_SSE_ENCODER_ID: &str = "dsse";
const DS_SSE_DATA_ENCODER_ID: &str = "dssedata";

fn unsupported() -> EncodeError {
    EncodeError("unsupported".to_owned())
}

/// The data reply with offset information a DS encoder encodes, if `msg` is one:
/// other messages (typed replies, pings, disconnects) and replies without an
/// offset and epoch are skipped.
fn data_reply(msg: &dyn EncodedMessageJson) -> Option<&cabby_core::common::Reply> {
    let reply = msg.as_reply().filter(|r| r.kind.is_empty())?;
    (reply.offset != 0 && !reply.epoch.is_empty()).then_some(reply)
}

/// Prefix shared by both live modes. A data reply always has an epoch.
fn live_payload(reply: &cabby_core::common::Reply) -> Vec<u8> {
    use std::io::Write as _;
    let size = reply.message.as_ref().and_then(|m| m.as_str()).map_or(0, str::len);
    let mut payload = Vec::with_capacity(128 + reply.epoch.len() + size);
    writeln!(payload, "{}{OFFSET_SEPARATOR}{}", reply.offset, reply.epoch).unwrap();
    payload
}

/// Encoder of one-shot (catch-up) sessions: encodes nothing (upstream `NoopEncoder`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoopEncoder;

impl NodeEncoder for NoopEncoder {
    fn id(&self) -> String {
        DS_NOOP_ENCODER_ID.to_owned()
    }

    #[inline]
    fn id_str(&self) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(DS_NOOP_ENCODER_ID)
    }

    fn encode(&self, _msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        Err(no_frame())
    }

    fn encode_transmission(&self, _raw: &str) -> Result<SentFrame, EncodeError> {
        Err(no_frame())
    }

    fn decode(&self, _raw: &[u8]) -> Result<Message, EncodeError> {
        Err(unsupported())
    }

    fn encode_optional(&self, _msg: &dyn EncodedMessageJson) -> Result<Option<SentFrame>, EncodeError> {
        Ok(None)
    }

    fn encode_transmission_optional(&self, _raw: &str) -> Result<Option<SentFrame>, EncodeError> {
        Ok(None)
    }
}

/// Long-poll encoder: data replies become `<offset>\n<json>` (upstream `PollEncoder`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PollEncoder;

impl NodeEncoder for PollEncoder {
    fn id(&self) -> String {
        DS_POLL_ENCODER_ID.to_owned()
    }

    #[inline]
    fn id_str(&self) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(DS_POLL_ENCODER_ID)
    }

    fn encode(&self, msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        self.encode_optional(msg)?.ok_or_else(no_frame)
    }

    fn encode_transmission(&self, _raw: &str) -> Result<SentFrame, EncodeError> {
        Err(no_frame())
    }

    fn decode(&self, _raw: &[u8]) -> Result<Message, EncodeError> {
        Err(unsupported())
    }

    fn encode_optional(&self, msg: &dyn EncodedMessageJson) -> Result<Option<SentFrame>, EncodeError> {
        let Some(reply) = data_reply(msg) else { return Ok(None) };
        let mut payload = live_payload(reply);
        reply.write_message_json(&mut payload);
        Ok(Some(SentFrame::text(payload)))
    }

    fn encode_transmission_optional(&self, _raw: &str) -> Result<Option<SentFrame>, EncodeError> {
        Ok(None)
    }
}

/// SSE encoder: data replies become a `data` event plus a `control` event; pings
/// become comments (upstream `SSEEncoder`).
///
/// Its frames carry its cursor and up-to-date flag, so its ID includes them: the
/// hub shares a frame only between sessions whose encoders write the same one
/// (D-090; upstream's ID is `dsse` for every cursor). The endpoint's live
/// sessions use `SseDataEncoder` and `SseStream` instead, which encode the
/// data once for every session of a stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SseEncoder {
    pub cursor: String,
    pub up_to_date: bool,
}

impl NodeEncoder for SseEncoder {
    fn id(&self) -> String {
        format!("{DS_SSE_ENCODER_ID}:{}:{}", u8::from(self.up_to_date), self.cursor)
    }

    fn encode(&self, msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        self.encode_optional(msg)?.ok_or_else(no_frame)
    }

    fn encode_transmission(&self, _raw: &str) -> Result<SentFrame, EncodeError> {
        Err(no_frame())
    }

    fn decode(&self, _raw: &[u8]) -> Result<Message, EncodeError> {
        Err(unsupported())
    }

    fn encode_optional(&self, msg: &dyn EncodedMessageJson) -> Result<Option<SentFrame>, EncodeError> {
        if msg.get_type() == PING_TYPE {
            return Ok(Some(SentFrame::text(sse::COMMENT_PING.as_bytes().to_vec())));
        }

        let Some(reply) = data_reply(msg) else { return Ok(None) };

        // A data event, then a control event.
        let mut payload = Vec::with_capacity(160);
        write_data_event(&mut payload, reply);
        payload.extend_from_slice(b"\n\n");
        write_control_event(&mut payload, &encode_offset(reply.offset, &reply.epoch), &self.cursor, self.up_to_date);

        Ok(Some(SentFrame::text(payload)))
    }

    fn encode_transmission_optional(&self, _raw: &str) -> Result<Option<SentFrame>, EncodeError> {
        Ok(None)
    }
}

/// Encoder of the endpoint's live SSE sessions: the part of an event that is the
/// same for every session, `<offset>\n<data event>`, so the hub encodes a message
/// once for all of them; [`SseStream`] writes it with the session's control event
/// (D-090). Pings become comments, as with [`SseEncoder`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct SseDataEncoder;

impl NodeEncoder for SseDataEncoder {
    fn id(&self) -> String {
        DS_SSE_DATA_ENCODER_ID.to_owned()
    }

    #[inline]
    fn id_str(&self) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(DS_SSE_DATA_ENCODER_ID)
    }

    fn encode(&self, msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        self.encode_optional(msg)?.ok_or_else(no_frame)
    }

    fn encode_transmission(&self, _raw: &str) -> Result<SentFrame, EncodeError> {
        Err(no_frame())
    }

    fn decode(&self, _raw: &[u8]) -> Result<Message, EncodeError> {
        Err(unsupported())
    }

    fn encode_optional(&self, msg: &dyn EncodedMessageJson) -> Result<Option<SentFrame>, EncodeError> {
        if msg.get_type() == PING_TYPE {
            return Ok(Some(SentFrame::text(sse::COMMENT_PING.as_bytes().to_vec())));
        }

        let Some(reply) = data_reply(msg) else { return Ok(None) };

        let mut payload = live_payload(reply);
        write_data_event(&mut payload, reply);
        payload.extend_from_slice(b"\n\n");
        Ok(Some(SentFrame::text(payload)))
    }

    fn encode_transmission_optional(&self, _raw: &str) -> Result<Option<SentFrame>, EncodeError> {
        Ok(None)
    }
}

/// The offset and the rest of a `<offset>\n<rest>` frame ([`PollEncoder`],
/// [`SseDataEncoder`]); `None` for other frames (pings).
pub(crate) fn split_frame(frame: &[u8]) -> Option<(&str, &[u8])> {
    let pos = frame.iter().position(|b| *b == b'\n')?;
    let offset = std::str::from_utf8(&frame[..pos]).ok()?;
    Some((offset, &frame[pos + 1..]))
}

// ------------------------------------------------------------------ live delivery

/// What the client of a live request has, to compare live messages with (D-089).
///
/// The live subscription is installed before the history is read, so a live
/// message can also be in the history, and the stream's epoch can change in
/// between.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Watermark {
    /// The epoch and offset of the last message the client has: the last of the
    /// history, else its offset (the tail for `now`); `None` without one.
    position: Option<(String, u64)>,
    /// The epoch of `position` is not the one the stream had before the
    /// subscription: a live message of another epoch may be older or newer than
    /// the position. Cleared by the first message delivered.
    strict: bool,
}

/// What to do with a live message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Admit {
    /// Write it: it follows the client's position.
    Deliver,
    /// Drop it: the client has it.
    Skip,
    /// End the response without it: it is of another epoch and may be older than
    /// the position. The client's next request reads from its position.
    End,
}

impl Watermark {
    /// Compares a live message with the position, which moves to it when it is
    /// delivered.
    fn admit(&mut self, epoch: &str, offset: u64) -> Admit {
        match &mut self.position {
            Some((e, o)) if *e == epoch => {
                if offset <= *o {
                    return Admit::Skip;
                }
                *o = offset;
            }
            Some(_) if self.strict => return Admit::End,
            // A later epoch (the stream's messages reach the hub in order), or the
            // client's first message.
            position => *position = Some((epoch.to_owned(), offset)),
        }
        self.strict = false;
        Admit::Deliver
    }
}

/// `(offset, epoch)` of an encoded `<offset>::<epoch>`.
pub(crate) fn frame_position(offset: &str) -> Option<(u64, &str)> {
    let (offset, epoch) = offset.split_once(OFFSET_SEPARATOR)?;
    Some((offset.parse().ok()?, epoch))
}

/// The live frames of a request: held from before the subscription until the
/// history is written, then compared with the watermark (D-089).
#[derive(Debug, Default)]
struct LiveGate {
    /// The frames written while held, in order (shared with the other
    /// sessions they were written to, not copied).
    held: Option<Vec<Bytes>>,
    /// Bytes of the held frames.
    held_bytes: u64,
    mark: Watermark,
}

impl LiveGate {
    fn held() -> Self {
        Self { held: Some(Vec::new()), ..Self::default() }
    }

    /// Whether frames are held.
    fn is_held(&self) -> bool {
        self.held.is_some()
    }

    /// Keeps `frame` while held (see [`LiveGate::is_held`]).
    fn hold(&mut self, frame: Bytes) {
        if let Some(held) = &mut self.held {
            self.held_bytes += frame.len() as u64;
            held.push(frame);
        }
    }

    /// Opens at `mark`; returns the frames held, to be written now.
    fn open(&mut self, mark: Watermark) -> Vec<Bytes> {
        self.mark = mark;
        self.held_bytes = 0;
        self.held.take().unwrap_or_default()
    }

    /// What to do with a frame at `offset`; an offset without an epoch is not
    /// compared.
    fn admit(&mut self, offset: &str) -> Admit {
        match frame_position(offset) {
            Some((offset, epoch)) => self.mark.admit(epoch, offset),
            None => Admit::Deliver,
        }
    }
}

// ------------------------------------------------------------------ SSE stream

/// The connection of a live SSE session: writes each [`SseDataEncoder`] frame as
/// its data event and a control event with this session's cursor (D-090); other
/// frames (pings) as they are. Frames are held until [`SseStream::release`], and
/// the frames of messages the client has are dropped (D-089).
///
/// Over the server's response writer it is non-blocking, as its
/// [`sse::Connection`] is (D-141): a frame is compared with the watermark once,
/// when the stream takes it, so an event the response then refuses is kept
/// (`ready`) and written before any later frame, once the client has read. The
/// stream takes a frame only while nothing is kept, and none while it holds
/// them: the session keeps those, within its pending size limit, and is woken
/// at release. So it keeps at most one event. Written synchronously (other
/// writers), held frames are kept and all written at release.
struct SseStream {
    conn: Arc<sse::Connection>,
    cursor: String,
    up_to_date: bool,
    gate: Mutex<SseGate>,
    /// The session's writable handler (see [`Connection::set_writable_handler`]).
    writable: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

#[derive(Debug, Default)]
struct SseGate {
    live: LiveGate,
    /// Events taken but not yet accepted by the response, in order, each as
    /// the parts [`sse::Connection::try_write`] writes.
    ready: VecDeque<LiveEvent>,
    /// A frame was refused while held: the session is woken at release.
    refused: bool,
}

#[derive(Debug)]
enum LiveEvent {
    Ping(Bytes),
    Data([Bytes; 2]),
}

impl LiveEvent {
    fn parts(&self) -> &[Bytes] {
        match self {
            Self::Ping(ping) => std::slice::from_ref(ping),
            Self::Data(chunks) => chunks,
        }
    }
}

/// The hub delivers a broadcast to its subscribers on the same thread.
/// Most have the same 20-second cursor. Keep just the last control event,
/// keyed by every field, never a reference to the (possibly large) data.
fn live_control(offset: &str, cursor: &str, up_to_date: bool) -> Bytes {
    #[derive(Default)]
    struct Control {
        offset: String,
        cursor: String,
        up_to_date: bool,
        bytes: Bytes,
    }
    thread_local! {
        static LAST: std::cell::RefCell<Control> = std::cell::RefCell::default();
    }
    LAST.with_borrow_mut(|last| {
        if last.offset == offset && last.cursor == cursor && last.up_to_date == up_to_date && !last.bytes.is_empty() {
            return last.bytes.clone();
        }
        let mut out = Vec::with_capacity(offset.len() + cursor.len() + 96);
        write_control_event(&mut out, offset, cursor, up_to_date);
        out.extend_from_slice(b"\n\n");
        let bytes = Bytes::from(out);
        if bytes.len() <= 512 {
            offset.clone_into(&mut last.offset);
            cursor.clone_into(&mut last.cursor);
            last.up_to_date = up_to_date;
            last.bytes = bytes.clone();
        }
        bytes
    })
}

impl SseStream {
    fn new(conn: Arc<sse::Connection>, cursor: String) -> Arc<Self> {
        let stream = Arc::new(Self {
            conn,
            cursor,
            up_to_date: false,
            gate: Mutex::new(SseGate { live: LiveGate::held(), ..SseGate::default() }),
            writable: Mutex::new(None),
        });
        // The kept events go out when the response can take them, with or
        // without a session waiting.
        let me = Arc::downgrade(&stream);
        stream.conn.set_writable_handler(Box::new(move || {
            if let Some(stream) = me.upgrade() {
                stream.on_writable();
            }
        }));
        stream
    }

    /// Writes the frames held and then every frame as it comes, compared with
    /// `mark`, and wakes the session if it was refused a frame meanwhile: call
    /// it once the history is written. Does not wait for the client.
    fn release(&self, mark: Watermark) {
        let (flushed, refused) = {
            let mut gate = lock(&self.gate);
            for frame in gate.live.open(mark) {
                if let Some(event) = self.event(&mut gate.live, frame) {
                    gate.ready.push_back(event);
                }
            }
            (self.flush(&mut gate), std::mem::take(&mut gate.refused))
        };
        self.end_if_failed(&flushed);
        if refused {
            self.on_writable();
        }
    }

    /// As for live writes, a failed write ends the response.
    fn end_if_failed(&self, flushed: &Result<bool, ConnectionError>) {
        if flushed.is_err() {
            self.conn.close(CLOSE_ABNORMAL_CLOSURE, "");
        }
    }

    /// What to write for a frame: its data event (shared with the other
    /// sessions of the stream) and this session's control event, or the frame
    /// as it is (pings); `None` when the client has it or the response ends
    /// here.
    fn event(&self, live: &mut LiveGate, frame: Bytes) -> Option<LiveEvent> {
        let Some((offset, data)) = split_frame(&frame) else {
            let ping = if frame == sse::COMMENT_PING {
                Bytes::from_static(b": ping\n\n")
            } else {
                Bytes::from([&frame[..], b"\n\n"].concat())
            };
            return Some(LiveEvent::Ping(ping));
        };
        match live.admit(offset) {
            Admit::Deliver => {}
            Admit::Skip => return None,
            Admit::End => {
                // The stream ends, as at its TTL; the client reconnects with its offset.
                self.conn.close(CLOSE_NORMAL_CLOSURE, "");
                return None;
            }
        }
        let control = live_control(offset, &self.cursor, self.up_to_date);
        Some(LiveEvent::Data([frame.slice_ref(data), control]))
    }

    /// Writes the kept events: `Ok(false)` while the response refuses one.
    fn flush(&self, gate: &mut SseGate) -> Result<bool, ConnectionError> {
        while let Some(event) = gate.ready.front() {
            if !self.conn.send_parts(event.parts())? {
                return Ok(false);
            }
            gate.ready.pop_front();
        }
        Ok(true)
    }

    /// Takes a frame: `Ok(false)` (not taken) while kept events wait for the
    /// client, or while frames are held unless `hold` (a synchronous write).
    fn deliver(&self, frame: Bytes, hold: bool) -> Result<bool, ConnectionError> {
        let mut gate = lock(&self.gate);
        if gate.live.is_held() && !hold {
            gate.refused = true;
            return Ok(false);
        }
        if gate.live.is_held() {
            gate.live.hold(frame);
            return Ok(true);
        }
        if !self.flush(&mut gate)? {
            return Ok(false);
        }
        let Some(event) = self.event(&mut gate.live, frame) else { return Ok(true) };
        if !self.conn.send_parts(event.parts())? {
            gate.ready.push_back(event);
        }
        Ok(true)
    }

    /// The response can take more: the kept events go first, then the session
    /// resumes.
    fn on_writable(&self) {
        let flushed = self.flush(&mut lock(&self.gate));
        if matches!(flushed, Ok(false)) {
            // Refused again: the response calls back.
            return;
        }
        self.end_if_failed(&flushed);
        let handler = lock(&self.writable).clone();
        if let Some(handler) = handler {
            handler();
        }
    }
}

impl Connection for SseStream {
    fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        self.deliver(Bytes::copy_from_slice(msg), true).map(|_| ())
    }

    fn write_binary(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
        self.conn.write_binary(msg, deadline)
    }

    fn write_ping(&self, deadline: Instant) -> Result<(), ConnectionError> {
        self.conn.write_ping(deadline)
    }

    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        self.conn.read()
    }

    fn close(&self, code: i32, reason: &str) {
        self.conn.close(code, reason);
    }

    fn closing(&self) {
        Connection::closing(&*self.conn);
    }

    fn nonblocking(&self) -> bool {
        Connection::nonblocking(&*self.conn)
    }

    fn try_write_frame(&self, frame: &Arc<SentFrame>, _timeout: Duration) -> Result<bool, ConnectionError> {
        match frame.frame_type {
            FrameType::Text => self.deliver(frame.payload.clone(), false),
            FrameType::Binary => self.write_binary(&frame.payload, Instant::now()).map(|()| true),
            FrameType::Close => {
                self.close(frame.close_code, &frame.close_reason);
                Ok(true)
            }
        }
    }

    fn set_writable_handler(&self, handler: Box<dyn Fn() + Send + Sync>) {
        *lock(&self.writable) = Some(Arc::from(handler));
    }
}

// ------------------------------------------------------------------ poll connection

/// Builds the `ETag` of a data response from its next offset.
pub type ETagFn = Arc<dyn Fn(&str) -> String + Send + Sync>;

/// Long-poll connection: turns the first encoded message into a response body and
/// headers, then is done (upstream `PollConnection`). Closing it sends the status
/// matching the close code.
///
/// The endpoint holds its messages while it reads the history after subscribing,
/// and drops those the client has (D-089).
pub struct PollConnection {
    writer: SharedResponseWriter,
    state: Mutex<PollState>,
    ctx: CancellationToken,
    /// `Cache-Control` of data responses (upstream field `CacheControl`).
    pub cache_control: Mutex<String>,
    /// `ETag` of data responses (upstream field `ETag`).
    pub etag: Mutex<Option<ETagFn>>,
}

/// A long-poll data response: the offset headers' value and the body.
struct DataResponse {
    offset: String,
    body: Vec<u8>,
}

#[derive(Debug, Default)]
struct PollState {
    /// A response was written or the connection closed (upstream field `done`).
    done: bool,
    /// Open unless the endpoint holds the messages.
    gate: LiveGate,
    /// The most bytes the gate holds before the poll is answered `204` (0: no
    /// limit).
    hold_limit: u64,
    /// The session is being authenticated, or was and is not accepted yet
    /// ([`PollConnection::accepted`]): a normal close then refuses it.
    authenticating: bool,
    /// First write failure, returned again if the session retries after
    /// `try_write_frame` failed.
    failed: Option<String>,
}

fn lock<T: ?Sized>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn set_header(h: &mut http::HeaderMap, name: &'static str, value: &str) {
    if let Ok(v) = http::HeaderValue::from_str(value) {
        h.insert(name, v);
    }
}

/// The HTTP status for a close code: WebSocket close codes the node uses map to
/// statuses, anything else is a status already (upstream unexported `wsCodeToHTTP`).
fn ws_code_to_http(code: i32, reason: &str) -> u16 {
    match code {
        CLOSE_NORMAL_CLOSURE if reason == "Auth Failed" => 401,
        CLOSE_NORMAL_CLOSURE => 200,
        CLOSE_GOING_AWAY => 410,
        CLOSE_ABNORMAL_CLOSURE => 400,
        CLOSE_INTERNAL_SERVER_ERR => 500,
        other => u16::try_from(other).unwrap_or(500),
    }
}

impl PollConnection {
    /// Upstream `NewPollConnection(w)`.
    pub fn new(writer: Box<dyn ResponseWriter>) -> Self {
        Self::with_writer(shared_writer(writer))
    }

    /// A connection writing to a writer the handler shares.
    pub fn with_writer(writer: SharedResponseWriter) -> Self {
        Self {
            writer,
            state: Mutex::new(PollState::default()),
            ctx: CancellationToken::new(),
            cache_control: Mutex::new(String::new()),
            etag: Mutex::new(None),
        }
    }

    /// Runs `authenticate`, the session's authentication: until the session
    /// is [accepted](PollConnection::accepted), a normal close refuses it
    /// ([`PollState::authenticating`]), also one that the session's writer
    /// delivers after `authenticate` returned.
    fn authenticating<T>(&self, authenticate: impl FnOnce() -> T) -> T {
        lock(&self.state).authenticating = true;
        authenticate()
    }

    /// Accepts the authenticated session, unless a close answered the
    /// request meanwhile (it was refused then): whether it was accepted. A
    /// normal close is answered as such again.
    fn accepted(&self) -> bool {
        let mut st = lock(&self.state);
        st.authenticating = false;
        !st.done
    }

    /// Cancelled once a response was written or the connection closed.
    pub fn context(&self) -> CancellationToken {
        self.ctx.clone()
    }

    /// Whether a response was written or the connection closed (upstream unexported
    /// `done` field).
    pub fn is_done(&self) -> bool {
        lock(&self.state).done
    }

    /// Always `None` (upstream `Descriptor()`).
    pub fn descriptor(&self) -> Option<std::net::TcpStream> {
        None
    }

    /// Holds the messages written from now on, until [`PollConnection::release`]:
    /// past `limit` bytes (0: no limit), the poll is answered `204` and what it
    /// held is dropped.
    fn hold(&self, limit: u64) {
        let mut st = lock(&self.state);
        st.gate = LiveGate::held();
        st.hold_limit = limit;
    }

    /// Answers with the first held message the client does not have, if any;
    /// later messages are compared with `mark` too.
    fn release(&self, mark: Watermark) {
        let data = {
            let mut st = lock(&self.state);
            let mut data = None;
            for frame in st.gate.open(mark) {
                if st.done {
                    break;
                }
                // As for live writes, the error ends the response.
                data = self.respond(&mut st, &frame).ok().flatten();
            }
            data
        };
        if let Some(data) = data {
            let _ = self.send(data);
        }
    }

    /// Decides the response to a message under the state lock: `Some` data
    /// response to write once the lock is released (so a close never waits for
    /// the write; `done` is set already, so the close has no effect), or
    /// `None` when the message is skipped or the response is a status.
    fn respond(&self, st: &mut PollState, msg: &[u8]) -> Result<Option<DataResponse>, ConnectionError> {
        let Some(pos) = msg.iter().position(|b| *b == b'\n') else {
            let err = "invalid poll message format: missing newline separator".to_owned();
            st.done = true;
            st.failed = Some(err.clone());
            self.ctx.cancel();
            return Err(ConnectionError(err));
        };
        let offset = String::from_utf8_lossy(&msg[..pos]).into_owned();
        match st.gate.admit(&offset) {
            Admit::Deliver => {}
            Admit::Skip => return Ok(None),
            // As when the poll interval elapses: the client polls again.
            Admit::End => {
                self.close_with(st, 204, "No content");
                return Ok(None);
            }
        }
        st.done = true;

        let mut body = Vec::with_capacity(msg.len() + 1);
        body.push(b'[');
        body.extend_from_slice(&msg[pos + 1..]);
        body.push(b']');
        Ok(Some(DataResponse { offset, body }))
    }

    /// Writes a data response [`PollConnection::respond`] decided.
    fn send(&self, data: DataResponse) -> Result<(), ConnectionError> {
        let _cancel = self.ctx.clone().drop_guard();
        let cache_control = lock(&self.cache_control).clone();
        let etag = lock(&self.etag).clone();

        let mut w = lock_writer(&self.writer);
        let h = w.headers_mut();
        set_header(h, STREAM_OFFSET_HEADER, &data.offset);
        set_header(h, STREAM_UP_TO_DATE_HEADER, "true");
        if !cache_control.is_empty() {
            set_header(h, "cache-control", &cache_control);
        }
        if let Some(etag) = etag {
            set_header(h, "etag", &etag(&data.offset));
        }
        if let Err(e) = w.write_bytes(data.body.into()) {
            let err = e.to_string();
            lock(&self.state).failed = Some(err.clone());
            return Err(ConnectionError(err));
        }
        w.flush();
        Ok(())
    }

    /// Answers a data response's `status` (`200`, `304`) with the headers
    /// `set_headers` sets, unless the poll was answered or closed already:
    /// whether it answered now.
    fn answer(&self, status: u16, set_headers: impl FnOnce(&mut http::HeaderMap)) -> bool {
        let mut st = lock(&self.state);
        if st.done {
            return false;
        }
        set_headers(lock_writer(&self.writer).headers_mut());
        self.close_with(&mut st, i32::from(status), "");
        true
    }

    /// Writes the status for `code` unless the response is decided already;
    /// whether it wrote it.
    fn close_with(&self, st: &mut PollState, code: i32, reason: &str) -> bool {
        if st.done {
            return false;
        }
        st.done = true;
        let _cancel = self.ctx.clone().drop_guard();

        let status = ws_code_to_http(code, reason);

        let mut w = lock_writer(&self.writer);
        // Only data responses may be cached (204 No Content, errors, etc. must not);
        // 304 Not Modified keeps the headers of the data response it stands for.
        if status != 200 && status != 304 {
            set_header(w.headers_mut(), "cache-control", "no-store");
        }
        w.write_header(status);
        true
    }
}

impl PollConnection {
    fn deliver(&self, msg: &[u8], shared: Option<&Bytes>) -> Result<(), ConnectionError> {
        let data = {
            let mut st = lock(&self.state);
            if st.done {
                return match &st.failed {
                    Some(err) => Err(ConnectionError(err.clone())),
                    None => Ok(()),
                };
            }
            if st.gate.is_held() {
                st.gate.hold(shared.cloned().unwrap_or_else(|| Bytes::copy_from_slice(msg)));
                if st.hold_limit > 0 && st.gate.held_bytes > st.hold_limit {
                    // As when the poll interval elapses: the client polls again.
                    st.gate = LiveGate::default();
                    self.close_with(&mut st, 204, "No content");
                }
                return Ok(());
            }
            self.respond(&mut st, msg)?
        };
        data.map_or(Ok(()), |data| self.send(data))
    }
}

impl Connection for PollConnection {
    /// Writes `[<body>]` with the offset headers of an encoded `<offset>\n<body>`
    /// message (see [`PollEncoder`]); only the first write or close counts.
    fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        self.deliver(msg, None)
    }

    // The poll decides at most one body. The response queue is empty
    // until that write, so it cannot have to wait for the client to read.
    fn nonblocking(&self) -> bool {
        true
    }

    fn try_write_frame(&self, frame: &Arc<SentFrame>, _timeout: Duration) -> Result<bool, ConnectionError> {
        match frame.frame_type {
            FrameType::Text => self.deliver(&frame.payload, Some(&frame.payload))?,
            FrameType::Binary => return Err(ConnectionError("unsupported".into())),
            FrameType::Close => self.close(frame.close_code, &frame.close_reason),
        }
        Ok(true)
    }

    fn write_binary(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("unsupported".to_owned()))
    }

    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }

    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("unsupported".to_owned()))
    }

    /// Writes the status for `code` (WebSocket close codes map to HTTP
    /// statuses). A session closed normally before its authentication
    /// returns, by a remote disconnect that arrived meanwhile (D-213), is
    /// refused (`401`).
    fn close(&self, code: i32, reason: &str) {
        let mut st = lock(&self.state);
        let code = if st.authenticating && code == CLOSE_NORMAL_CLOSURE { 401 } else { code };
        self.close_with(&mut st, code, reason);
    }
}

// ------------------------------------------------------------------ handler

pub use crate::server::SharedHeadersExtractor;

/// The Durable Streams HTTP endpoint (upstream `DSHandler`).
pub struct Handler {
    node: Arc<Node>,
    broker: Arc<dyn Broker>,
    streams: Arc<StreamsController>,
    metrics: Option<Arc<dyn Instrumenter>>,
    shutdown: CancellationToken,
    extractor: Option<SharedHeadersExtractor>,
    config: Config,
    allowed_hosts: AllowedOrigins,
    /// The response's write timeout ([`server::WRITE_TIMEOUT`]; shorter in tests).
    write_timeout: Duration,
}

/// Builds the endpoint (upstream `DSHandler(n, brk, st, m, shutdownCtx,
/// headersExtractor, c, l)`); fails without a streams controller. `shutdown` is
/// cancelled on server shutdown (upstream `ShutdownCtx`).
pub fn ds_handler(
    node: Arc<Node>,
    broker: Arc<dyn Broker>,
    streams: Option<Arc<StreamsController>>,
    metrics: Option<Arc<dyn Instrumenter>>,
    shutdown: CancellationToken,
    extractor: Option<SharedHeadersExtractor>,
    config: &Config,
) -> Result<Handler, DsError> {
    let Some(streams) = streams else {
        return Err(DsError("streams controller is required".to_owned()));
    };

    let allowed_hosts = AllowedOrigins::new(&config.allowed_origins);

    if let Some(m) = &metrics {
        m.register_counter(
            METRICS_REQUESTS_TOTAL,
            "The total number of durable streams GET reads that passed authorization (HEAD is not counted)",
        );
        m.register_counter(METRICS_POLL_TOTAL, "The total number of durable streams long-poll requests");
        m.register_counter(METRICS_SSE_TOTAL, "The total number of durable streams SSE requests");
        m.register_gauge(METRICS_POLL_NUM, "The number of active durable streams long-poll clients");
        m.register_gauge(METRICS_SSE_NUM, "The number of active durable streams SSE clients");
    }

    Ok(Handler {
        node,
        broker,
        streams,
        metrics,
        shutdown,
        extractor,
        config: config.clone(),
        allowed_hosts,
        write_timeout: server::WRITE_TIMEOUT,
    })
}

/// The endpoint as a server handler: mount it at `<config.path>/*` (upstream
/// `wsServer.SetupHandler(config.DS.Path + "/*", dsHandler)`).
pub fn handler(
    node: Arc<Node>,
    broker: Arc<dyn Broker>,
    streams: Option<Arc<StreamsController>>,
    metrics: Option<Arc<dyn Instrumenter>>,
    shutdown: CancellationToken,
    extractor: Option<SharedHeadersExtractor>,
    config: &Config,
) -> Result<impl server::Handler, DsError> {
    Ok(endpoint(Arc::new(ds_handler(node, broker, streams, metrics, shutdown, extractor, config)?)))
}

/// A built endpoint as a server handler: what [`handler`] mounts (tests serve
/// a handler they also inspect through the server this way).
pub fn endpoint(handler: Arc<Handler>) -> impl server::Handler {
    Endpoint(handler)
}

/// The session of a request: disconnected from the node when dropped (upstream
/// `defer stream.Session.Disconnect("done", ws.CloseNormalClosure)`), after the
/// mode's gauge is decremented.
struct StreamGuard {
    session: Arc<Session>,
    gauge: Option<(Arc<dyn Instrumenter>, &'static str)>,
    log: Logger,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        if let Some((m, name)) = self.gauge.take() {
            m.gauge_decrement(name);
        }
        log_debug!(self.log, "session completed");
        self.session.disconnect("done", CLOSE_NORMAL_CLOSURE);
    }
}

/// A live request waiting for data.
enum Live {
    LongPoll(Arc<PollConnection>),
    Sse(Arc<sse::Connection>),
}

struct Active {
    live: Live,
    guard: StreamGuard,
}

/// A session and its connections (upstream `NewDSSession`'s results).
struct DsSession {
    stream: Stream,
    poll: Arc<PollConnection>,
    sse: Option<(Arc<sse::Connection>, Arc<SseStream>)>,
}

/// Runs a blocking node call off the async executor, on the node's command
/// pool ([`sse::node_call`]).
async fn blocking(f: impl FnOnce() + Send + 'static) {
    let _ = sse::node_call(f).await;
}

impl Handler {
    /// Serves one request until it completes, the client goes away (`request_done`
    /// is cancelled), the TTL/poll interval elapses or the server shuts down; the
    /// writer is finished on return. Blocks the calling thread (which must not be
    /// a Tokio worker); the server uses [`handler`] instead.
    pub fn serve(&self, req: &HttpRequest, w: Box<dyn ResponseWriter>, request_done: &CancellationToken) {
        let w = shared_writer(w);
        if let Some(active) = self.prepare(req, &w) {
            server::runtime_handle().block_on(self.wait(&active, request_done));
            drop(active);
        }
        lock_writer(&w).finish();
    }

    /// [`Handler::serve`] for the async server.
    async fn serve_async(
        self: Arc<Self>,
        req: HttpRequest,
        w: Box<dyn ResponseWriter>,
        request_done: CancellationToken,
    ) {
        let w = shared_writer(w);
        let (this, writer) = (self.clone(), w.clone());
        match sse::node_call(move || this.prepare(&req, &writer)).await {
            Ok(Some(active)) => {
                self.wait(&active, &request_done).await;
                blocking(move || drop(active)).await;
            }
            Ok(None) => {}
            Err(_) => lock_writer(&w).write_header(500),
        }
        lock_writer(&w).finish();
    }

    /// Builds the session of a request and authenticates it (upstream `NewDSSession`).
    fn new_ds_session(
        &self,
        w: &SharedResponseWriter,
        info: &RequestInfo,
        sp: StreamParams,
    ) -> (Arc<PollConnection>, Result<DsSession, DsError>) {
        let stream = Stream::new(sp);
        let poll = Arc::new(PollConnection::with_writer(w.clone()));
        let mut conn: Arc<dyn Connection> = poll.clone();
        let mut sse_conn = None;

        static NOOP: LazyLock<Arc<NoopEncoder>> = LazyLock::new(|| Arc::new(NoopEncoder));
        static POLL: LazyLock<Arc<PollEncoder>> = LazyLock::new(|| Arc::new(PollEncoder));
        static SSE: LazyLock<Arc<SseDataEncoder>> = LazyLock::new(|| Arc::new(SseDataEncoder));
        let mut opts = match stream.params.live_mode.as_str() {
            // A one-off session that is not registered for broadcasts; it gives all
            // modes a common interface.
            "" => vec![SessionOption::Encoder(NOOP.clone()), SessionOption::Inactive],
            // Long-poll pings would be encoded as nothing (see the module docs).
            LONG_POLL_MODE => {
                vec![SessionOption::Encoder(POLL.clone()), SessionOption::PingInterval(Duration::ZERO)]
            }
            SSE_MODE => {
                let c = Arc::new(sse::Connection::with_writer(w.clone()));
                // The data is encoded once per message for every session of the
                // stream; the session's connection adds its cursor (D-090).
                let live = SseStream::new(c.clone(), stream.next_cursor());
                conn = live.clone();
                sse_conn = Some((c, live));
                let mut opts = vec![SessionOption::Encoder(SSE.clone())];
                if self.config.sse_ping_interval > 0 {
                    opts.push(SessionOption::PingInterval(crate::node::ping_interval_from_seconds(
                        self.config.sse_ping_interval,
                    )));
                }
                opts
            }
            other => return (poll, Err(DsError(format!("unsupported live mode: {other}")))),
        };

        opts.push(SessionOption::MaxPendingSize(self.config.max_pending_size));
        opts.extend(info.request_id_option());
        let session = Session::new(&self.node, conn.clone(), &info.url, info.headers.clone(), &info.uid, opts);

        if self.config.skip_auth {
            log_debug!(session_logger(&info.uid, &info.request_id, &stream.params.path), "skip authentication");
            self.node.authenticated(&session, &format!("ds::{}", session.get_id()));
        } else {
            match poll.authenticating(|| self.node.authenticate(&session, &[])) {
                Err(e) => {
                    // The session closes the connection with an internal error
                    // (`500`) from its writer; so does this, first, so that the
                    // status does not depend on which runs first.
                    poll.close(CLOSE_INTERNAL_SERVER_ERR, "Auth Error");
                    return (poll, Err(DsError(e.0)));
                }
                // Accepted, unless a remote disconnect closed it meanwhile
                // (D-213): it then reads nothing.
                Ok(Some(res)) if res.status == Status::Success && !session.is_closed() && poll.accepted() => {}
                // Rejected, or closed while authenticating (Go would get a nil result).
                Ok(_) => return (poll, Err(DsError("authentication rejected".to_owned()))),
            }
        }

        let mut stream = stream;
        stream.session = Some(session);
        stream.conn = Some(conn);
        (poll.clone(), Ok(DsSession { stream, poll, sse: sse_conn }))
    }

    /// Subscribes the session to its stream through the streams channel. A
    /// subscription that is not confirmed (rejected, or the session closed
    /// meanwhile) fails as an error does: no message would reach the session.
    fn subscribe(&self, session: &Arc<Session>, params: &StreamParams) -> Result<(), String> {
        match self.node.subscribe_unlimited(session, &params.to_subscribe_command(self.config.streams_channel())) {
            Ok(Some(res)) if res.status == Status::Success => Ok(()),
            Ok(Some(_)) => Err("subscription rejected".to_owned()),
            Ok(None) => Err("no subscription result".to_owned()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Everything up to the live wait. `None` when the response is complete.
    fn prepare(&self, req: &HttpRequest, w: &SharedResponseWriter) -> Option<Active> {
        {
            let mut w = lock_writer(w);
            write_cors_headers_with(w.headers_mut(), req.header("Origin"), &self.allowed_hosts, &CORS);

            // Respond to preflight requests.
            if req.method == "OPTIONS" {
                w.write_header(200);
                return None;
            }

            set_header(w.headers_mut(), "x-anycable-version", crate::version::ANYCABLE_COMPAT);
            set_header(w.headers_mut(), "x-cabby-version", crate::version::CABBY);
        }
        let status = |code: u16| lock_writer(w).write_header(code);

        let params = match stream_params_from_req(req, &self.config) {
            Ok(p) => p,
            Err(e) => {
                log(Level::Debug, "invalid stream request", &[attr("err", e)]);
                status(400);
                return None;
            }
        };

        // Only GET and HEAD read data.
        if req.method != "GET" && req.method != "HEAD" {
            log(Level::Debug, "non-read operations are not supported", &[]);
            status(405);
            return None;
        }

        // A page on an origin that is not allowed, as a WebSocket upgrade (D-207).
        if self.allowed_hosts.refuses(req.header("Origin"), req.header("Sec-Fetch-Site")) {
            log(Level::Debug, "request origin not allowed", &[]);
            DisconnectReason::Origin.count(self.node.instrumenter().as_ref());
            status(403);
            return None;
        }

        // Live reads need a streams pub/sub channel; reject cleanly when
        // `--no_pubsub_channel` cleared it (D-231).
        if !params.live_mode.is_empty() && self.config.streams_channel().is_empty() {
            log(Level::Debug, "live reads require a pubsub channel", &[]);
            status(400);
            return None;
        }

        // No authentication or live subscription needs a node session for
        // these reads. They still pass the origin and signed-stream checks.
        let (ds, slog) = if self.config.skip_auth && (params.live_mode.is_empty() || req.method == "HEAD") {
            let poll = Arc::new(PollConnection::with_writer(w.clone()));
            let slog = session_logger("", server::fetch_request_id(req), &params.path);
            (DsSession { stream: Stream::new(params), poll, sse: None }, slog)
        } else {
            let extractor = self.extractor.as_deref().map(|e| e as &dyn HeadersExtractor);
            let Ok(info) = RequestInfo::for_session(req, extractor, self.config.request_id_as_session_id) else {
                status(400);
                return None;
            };
            let (poll, ds) = self.new_ds_session(w, &info, params);
            match ds {
                Ok(ds) => {
                    let slog = session_logger(&info.uid, &info.request_id, &ds.stream.params.path);
                    (ds, slog)
                }
                Err(e) => {
                    log_debug!(Logger::default(), "unauthenticated", "err" => e.to_string());
                    poll.close(401, "Auth Failed");
                    return None;
                }
            }
        };
        let DsSession { stream, poll, sse: sse_conn } = ds;
        let sp = &stream.params;

        // Stream access check: the verified stream (e.g. of a signed stream name)
        // must be the requested one, since the data is read by the URL's name.
        let identifier = sp.to_subscribe_command(self.config.streams_channel()).identifier;
        let verified = match self.streams.verified_stream(&identifier) {
            // Its history is read without a subscription (D-251).
            Ok(_) if crate::pusher::users::is_reserved_stream(&sp.name) => Err("the stream is reserved".to_owned()),
            Ok((_, verified)) if verified == sp.name => Ok(()),
            Ok((_, verified)) => Err(format!("stream mismatch: requested {:?}, authorized {verified:?}", sp.name)),
            Err(e) => Err(e.message),
        };
        if let Err(e) = verified {
            log_debug!(slog, "unauthorized", "err" => e);
            poll.close(401, "unauthorized");
            // Make sure it is removed from the node.
            if let Some(session) = &stream.session {
                session.disconnect_for(DisconnectReason::AuthFailed, "unauthorized", 401);
            } else {
                DisconnectReason::AuthFailed.count(self.node.instrumenter().as_ref());
            }
            return None;
        }

        log_debug!(slog, "session established", "mode" => &sp.live_mode, "offset" => &sp.raw_offset);
        let mut guard = stream.session.as_ref().map(|session| StreamGuard {
            session: session.clone(),
            gauge: None,
            log: slog.clone(),
        });

        let tail = match self.broker.peak(&sp.name) {
            Ok(tail) => tail.unwrap_or_default(),
            Err(e) => {
                log_error!(slog, "failed to get stream metadata", "err" => e.message);
                poll.close(500, "");
                return None;
            }
        };

        if req.method == "HEAD" {
            poll.answer(200, |h| {
                set_header(h, "content-type", "application/json");
                set_header(h, "cache-control", "no-store");
                set_header(h, STREAM_OFFSET_HEADER, &encode_offset(tail.offset, &tail.epoch));
            });
            return None;
        }

        if let Some(m) = &self.metrics {
            m.counter_increment(METRICS_REQUESTS_TOTAL);
        }

        let live = match sse_conn {
            None => self.prepare_http(req, &stream, &poll, tail, &slog, guard.as_mut())?,
            Some((conn, live)) => {
                self.prepare_sse(w, &stream, stream.session.as_ref()?, &poll, (conn, live), tail, guard.as_mut()?)?
            }
        };
        Some(Active { live, guard: guard? })
    }

    /// Catch-up and long-poll reads (upstream unexported `handleHTTP` up to its wait).
    fn prepare_http(
        &self,
        req: &HttpRequest,
        s: &Stream,
        poll: &Arc<PollConnection>,
        tail: StreamMessage,
        slog: &Logger,
        guard: Option<&mut StreamGuard>,
    ) -> Option<Live> {
        let w = &poll.writer;
        {
            let mut w = lock_writer(w);
            let h = w.headers_mut();
            set_header(h, "content-type", "application/json");
            set_header(h, "x-content-type-options", "nosniff");
            set_header(h, STREAM_CURSOR_HEADER, &s.next_cursor());
        }

        let backlog = match fetch_history(self.broker.as_ref(), &s.params) {
            Ok(b) => b,
            Err(e) => {
                log_error!(slog, "failed to fetch history", "err" => e.to_string());
                // Either the offset is unreachable or the epoch has changed.
                self.count_history(&s.params, None);
                poll.close(410, "");
                return None;
            }
        };

        let cache_control = read_cache_control(&self.config, req, &s.params);

        if !backlog.is_empty() || s.params.live_mode != LONG_POLL_MODE {
            self.write_history(req, w, s, poll, &tail, &backlog, &cache_control, slog);
            return None;
        }

        let guard = guard?;
        if let Some(m) = &self.metrics {
            m.counter_increment(METRICS_POLL_TOTAL);
            m.gauge_increment(METRICS_POLL_NUM);
            guard.gauge = Some((m.clone(), METRICS_POLL_NUM));
        }

        // Set before the messages are released: the response may be written right away.
        *lock(&poll.cache_control) = cache_control.clone();
        if s.params.raw_offset != NOW_OFFSET {
            let params = s.params.clone();
            *lock(&poll.etag) = Some(Arc::new(move |next: &str| stream_etag(&params, next)));
        }

        // Live messages wait until the history is read again with the subscription
        // installed: what was published since the first read is in one or the
        // other (D-089).
        poll.hold(self.config.max_pending_size);
        if let Err(e) = self.subscribe(&guard.session, &s.params) {
            log_error!(slog, "failed to subscribe", "err" => e);
            self.count_history(&s.params, Some(0));
            poll.close(500, "");
            return None;
        }

        let (backlog, mark) = match self.read_after_subscribe(&s.params, &tail) {
            Ok(read) => read,
            Err(e) => {
                log_error!(slog, "failed to fetch history", "err" => e.to_string());
                self.count_history(&s.params, None);
                poll.close(410, "");
                return None;
            }
        };
        if !backlog.is_empty() {
            self.write_history(req, w, s, poll, &tail, &backlog, &cache_control, slog);
            return None;
        }

        self.count_history(&s.params, Some(0));
        poll.release(mark);
        Some(Live::LongPoll(poll.clone()))
    }

    /// Counts the history request of a read (D-145) with its outcome: `Some(n)`
    /// when `n` messages from history were written, `None` when it was answered
    /// `410`. A `now` read asks for no history.
    fn count_history(&self, sp: &StreamParams, sent: Option<usize>) {
        if sp.raw_offset != NOW_OFFSET {
            self.node.count_history_request(sent);
        }
    }

    /// The data response of a catch-up or long-poll read (`304` when the client
    /// has it).
    #[allow(clippy::too_many_arguments)]
    fn write_history(
        &self,
        req: &HttpRequest,
        w: &SharedResponseWriter,
        s: &Stream,
        poll: &PollConnection,
        tail: &StreamMessage,
        backlog: &[StreamMessage],
        cache_control: &str,
        slog: &Logger,
    ) {
        let tail = backlog.last().unwrap_or(tail);
        let next_offset = encode_offset(tail.offset, &tail.epoch);
        let etag = (s.params.raw_offset != NOW_OFFSET).then(|| stream_etag(&s.params, &next_offset));
        // The headers and status go out only if the poll was not closed
        // meanwhile (a disconnect answers it).
        let headers = |h: &mut http::HeaderMap| {
            set_header(h, "cache-control", cache_control);
            set_header(h, STREAM_OFFSET_HEADER, &next_offset);
            set_header(h, STREAM_UP_TO_DATE_HEADER, "true");
            if let Some(etag) = &etag {
                set_header(h, "etag", etag);
            }
        };

        if etag.as_deref().is_some_and(|etag| etag_matches(req.header("If-None-Match"), etag)) {
            log_debug!(slog, "not modified");
            self.count_history(&s.params, Some(0));
            poll.answer(304, headers);
            return;
        }

        log_debug!(slog, "write history", "len" => backlog.len());
        self.count_history(&s.params, Some(backlog.len()));
        if poll.answer(200, headers) {
            // Upstream ignores this error too.
            let _ = lock_writer(w).write_bytes(encode_json_batch(backlog).into());
        }
    }

    /// The history of a live read, read once the subscription is installed, and
    /// what live messages are compared with (D-089). `tail` was read before the
    /// subscription: for `now`, the history is what follows it, and none if the
    /// epoch changed since; when the stream had no entries then, everything it
    /// holds now.
    fn read_after_subscribe(
        &self,
        sp: &StreamParams,
        tail: &StreamMessage,
    ) -> Result<(Vec<StreamMessage>, Watermark), DsError> {
        let (backlog, client) = if sp.raw_offset == NOW_OFFSET && tail.epoch.is_empty() {
            (self.read_since_empty(sp), None)
        } else if sp.raw_offset == NOW_OFFSET {
            let client = Some((tail.epoch.clone(), tail.offset));
            match self.broker.history_from(&sp.path, &tail.epoch, tail.offset) {
                Ok(backlog) => (backlog, client),
                Err(_) => return Ok((Vec::new(), Watermark { position: client, strict: true })),
            }
        } else {
            let client = (!sp.epoch.is_empty()).then(|| (sp.epoch.clone(), sp.offset));
            (fetch_history(self.broker.as_ref(), sp)?, client)
        };
        let position = backlog.last().map(|m| (m.epoch.clone(), m.offset)).or(client);
        // Another epoch than before the subscription: the epoch changed meanwhile.
        let strict = position.as_ref().is_some_and(|(epoch, _)| *epoch != tail.epoch);
        Ok((backlog, Watermark { position, strict }))
    }

    /// For `now` on a stream that had no entries at the tail read: what it holds
    /// now was published since. The tail is read again first, and the history only
    /// when there is one: a broker that reports no tail for a stream with entries
    /// (the NATS broker never does) keeps its history out of a `now` read. A failed
    /// read gives nothing, as before.
    fn read_since_empty(&self, sp: &StreamParams) -> Vec<StreamMessage> {
        match self.broker.peak(&sp.path) {
            Ok(Some(_)) => self.broker.history_since(&sp.path, 0).ok().flatten().unwrap_or_default(),
            _ => Vec::new(),
        }
    }

    /// SSE reads (upstream unexported `handleSSE` up to its wait).
    #[allow(clippy::too_many_arguments)]
    fn prepare_sse(
        &self,
        w: &SharedResponseWriter,
        s: &Stream,
        session: &Arc<Session>,
        poll: &Arc<PollConnection>,
        (conn, live): (Arc<sse::Connection>, Arc<SseStream>),
        tail: StreamMessage,
        guard: &mut StreamGuard,
    ) -> Option<Live> {
        let slog = guard.log.clone();
        {
            let mut w = lock_writer(w);
            let h = w.headers_mut();
            // HTTP/1.1 only (the server speaks nothing else).
            set_header(h, "connection", "keep-alive");
            set_header(h, "content-type", "text/event-stream");
            set_header(h, "cache-control", "private, no-cache, no-store, must-revalidate, max-age=0");
            set_header(h, "x-content-type-options", "nosniff");
            set_header(h, "x-accel-buffering", "no");
        }

        if let Some(m) = &self.metrics {
            m.counter_increment(METRICS_SSE_TOTAL);
            m.gauge_increment(METRICS_SSE_NUM);
            guard.gauge = Some((m.clone(), METRICS_SSE_NUM));
        }

        // Subscribed before the history is read; the session's connection holds
        // live messages until the history is written (D-089).
        let subscribed = match self.subscribe(session, &s.params) {
            Ok(()) => true,
            Err(e) => {
                log_error!(slog, "failed to subscribe", "err" => e);
                false
            }
        };

        let (backlog, mark) = match self.read_after_subscribe(&s.params, &tail) {
            Ok(read) => read,
            Err(e) => {
                log_error!(slog, "failed to fetch history", "err" => e.to_string());
                self.count_history(&s.params, None);
                poll.close(410, "");
                return None;
            }
        };
        self.count_history(&s.params, Some(backlog.len()));
        let tail = backlog.last().unwrap_or(&tail);

        poll.close(200, "");
        lock_writer(w).flush();

        let offset = encode_offset(tail.offset, &tail.epoch);
        let cursor = s.next_cursor();

        if !backlog.is_empty() {
            log_debug!(slog, "write history", "len" => backlog.len());
            let mut w = lock_writer(w);
            let _ = w.write_bytes(history_events(&backlog, &offset, &cursor));
            w.flush();
        }

        conn.established();
        // After the history and what waited for it.
        lock_writer(w).live_stream(self.config.max_pending_size > 0);

        if !subscribed {
            return None;
        }

        live.release(mark);
        Some(Live::Sse(conn))
    }

    /// Waits for the live response to complete.
    async fn wait(&self, active: &Active, request_done: &CancellationToken) {
        let slog = &active.guard.log;
        match &active.live {
            Live::LongPoll(poll) => {
                let interval = Duration::from_secs(self.config.poll_interval.max(0) as u64);
                if wait_long_poll(poll, interval, &self.shutdown, request_done, slog).await {
                    active.guard.session.note_disconnect_reason(DisconnectReason::ServerRestart);
                }
            }
            Live::Sse(conn) => {
                let closed = conn.context();
                let ttl = if self.config.sse_ttl == 0 { 60 } else { self.config.sse_ttl.max(0) as u64 };
                tokio::select! {
                    () = self.shutdown.cancelled() => {
                        log_debug!(slog, "server shutdown");
                        active.guard.session.note_disconnect_reason(DisconnectReason::ServerRestart);
                        conn.close(CLOSE_GOING_AWAY, "Server shutdown");
                    }
                    () = request_done.cancelled() => {
                        if !sse::report_write_timeout(&active.guard.session, conn).await {
                            log_debug!(slog, "client disconnected");
                            // Closed synchronously, so no write happens after the handler returns.
                            conn.close(CLOSE_NORMAL_CLOSURE, "Client disconnected");
                        }
                    }
                    () = closed.cancelled() => {
                        log_debug!(slog, "connection closed");
                    }
                    () = tokio::time::sleep(Duration::from_secs(ttl)) => {
                        conn.close(200, "No content");
                    }
                }
            }
        }
        let _ = &active.guard;
    }
}

/// Waits for a long poll's response: the data the session writes, `204` once
/// `interval` elapses, or `410` on server shutdown (the wait then goes on
/// until the response is complete), unless the client goes away first.
/// Whether the response is the shutdown's `410`.
async fn wait_long_poll(
    poll: &PollConnection,
    interval: Duration,
    shutdown: &CancellationToken,
    request_done: &CancellationToken,
    slog: &Logger,
) -> bool {
    let flushed = poll.context();
    let timeout = tokio::time::sleep(interval);
    tokio::pin!(timeout);
    let (mut shutdown_received, mut gone, mut elapsed) = (false, false, false);
    loop {
        tokio::select! {
            () = shutdown.cancelled(), if !shutdown_received => {
                shutdown_received = true;
                log_debug!(slog, "server shutdown");
                gone = poll.close_with(&mut lock(&poll.state), 410, "Server shutdown");
            }
            () = &mut timeout, if !elapsed => {
                elapsed = true;
                poll.close(204, "No content");
                // Unless a data response decided just before is still being
                // written (the close then has no effect), the response is
                // complete; otherwise the wait goes on until it is.
                if flushed.is_cancelled() {
                    return gone;
                }
            }
            () = request_done.cancelled() => {
                log_debug!(slog, "polling request terminated");
                return gone;
            }
            () = flushed.cancelled() => {
                log_debug!(slog, "polling request fulfilled");
                return gone;
            }
        }
    }
}

/// [`Handler`] on the HTTP server: the response streams through a
/// [`ChannelResponseWriter`](crate::server::ChannelResponseWriter), and the client
/// going away ends the request.
struct Endpoint(Arc<Handler>);

impl server::Handler for Endpoint {
    fn call(&self, req: server::Request) -> ResponseFuture {
        let handler = self.0.clone();
        let (writer, client_gone, response) = server::channel_response_for(&req, handler.write_timeout);
        let conn = server::conn_info(&req);
        let (parts, _body) = req.into_parts();
        let request = HttpRequest::from_parts(&parts, &conn);
        server::runtime_handle().spawn(handler.serve_async(request, Box::new(writer), client_gone));
        Box::pin(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node;
    use cabby_core::common::{CommandResult, Outcome};

    #[test]
    fn decode_offset_errors_like_go() {
        assert_eq!(Err(DsError(r#"strconv.ParseUint: parsing "abc": invalid syntax"#.into())), decode_offset("abc"));
        assert_eq!(Err(DsError(r#"strconv.ParseUint: parsing "+1": invalid syntax"#.into())), decode_offset("+1::e"));
        assert_eq!(
            Err(DsError(r#"strconv.ParseUint: parsing "99999999999999999999": value out of range"#.into())),
            decode_offset("99999999999999999999")
        );
        assert_eq!(Ok((3, "e".to_owned())), decode_offset("3::e::x"));
    }

    #[test]
    fn control_events_have_sorted_keys() {
        assert_eq!(
            r#"event: control
data:{"streamCursor":"c","streamNextOffset":"1::e","upToDate":true}"#,
            String::from_utf8(encode_sse_control_event("1::e", "c", true)).unwrap()
        );
        assert_eq!(r#"{"streamNextOffset":"0"}"#, control_json("0", "", false));
    }

    #[test]
    fn subscribe_identifier_omits_an_empty_signed_name() {
        let sp = StreamParams { name: "a/b".into(), ..Default::default() };
        assert_eq!(r#"{"channel":"$pubsub","stream_name":"a/b"}"#, sp.to_subscribe_command(PUBSUB_CHANNEL).identifier);
        let sp = StreamParams { name: "a".into(), signed_name: "s".into(), ..Default::default() };
        assert_eq!(
            r#"{"channel":"$pubsub","stream_name":"a","signed_stream_name":"s"}"#,
            sp.to_subscribe_command(PUBSUB_CHANNEL).identifier
        );
    }

    #[test]
    fn stream_path_is_decoded_and_relative_to_the_mount_path() {
        let req = |target: &str| HttpRequest { method: "GET".into(), target: target.into(), ..Default::default() };
        let c = Config::new();
        assert_eq!("chat:1", stream_params_from_req(&req("/ds/chat:1"), &c).unwrap().path);
        assert_eq!("a/b c", stream_params_from_req(&req("/ds/a%2Fb%20c?offset=-1"), &c).unwrap().path);
        assert!(stream_params_from_req(&req("/ds/"), &c).is_err());
    }

    /// The stream is the path below the mount path: a `://` in an origin-form
    /// target is part of it; in an absolute-form target, the scheme and the
    /// authority are not (Go `r.URL.Path`).
    #[test]
    fn a_scheme_is_stripped_from_absolute_targets_only() {
        let req = |target: &str| HttpRequest { method: "GET".into(), target: target.into(), ..Default::default() };
        let c = Config::new();
        for (target, stream) in [
            ("/ds/https://example.com/feed", "https://example.com/feed"),
            ("/ds/https://example.com/feed?offset=-1", "https://example.com/feed"),
            ("/ds/x://y/feed", "x://y/feed"),
            ("/ds/feed", "feed"),
            ("http://host/ds/a://b", "a://b"),
            ("http://host/ds/feed?offset=-1", "feed"),
            ("/ds/a%3A%2F%2Fb", "a://b"),
        ] {
            let sp = stream_params_from_req(&req(target), &c).unwrap();
            assert_eq!((stream, stream), (sp.name.as_str(), sp.path.as_str()), "{target}");
        }
    }

    /// A path that is not valid UTF-8 once decoded is refused (Go keeps the
    /// bytes as the stream name); the encoded U+FFFD is a valid name.
    #[test]
    fn deviation_d104_a_stream_name_must_be_valid_utf8() {
        let req = |target: &str| HttpRequest { method: "GET".into(), target: target.into(), ..Default::default() };
        let c = Config::new();
        for target in ["/ds/%ff", "/ds/%fe", "/ds/a%C3", "/ds/%ff?offset=-1&live=sse"] {
            let err = stream_params_from_req(&req(target), &c).unwrap_err();
            assert_eq!("stream name is not valid UTF-8", err.0, "{target}");
        }
        assert_eq!("\u{FFFD}", stream_params_from_req(&req("/ds/%EF%BF%BD"), &c).unwrap().name);
        assert_eq!("café", stream_params_from_req(&req("/ds/caf%C3%A9"), &c).unwrap().name);
    }

    /// Pins D-120: a signed stream name (`?signed=`) that is not valid UTF-8
    /// once decoded is refused, as a path that is not (D-104); Go keeps the bytes.
    /// The encoded U+FFFD is a name.
    #[test]
    fn deviation_d120_a_signed_stream_name_must_be_valid_utf8() {
        let req = |target: &str| HttpRequest { method: "GET".into(), target: target.into(), ..Default::default() };
        let c = Config::new();
        for target in ["/ds/s?signed=%ff", "/ds/s?offset=-1&signed=a%C3"] {
            let err = stream_params_from_req(&req(target), &c).unwrap_err();
            assert_eq!("query parameter \"signed\" is not valid UTF-8", err.0, "{target}");
        }
        assert_eq!("\u{FFFD}", stream_params_from_req(&req("/ds/s?signed=%EF%BF%BD"), &c).unwrap().signed_name);
    }

    /// Pins D-122: the other parameters keep their lossy decoding (Go keeps the
    /// bytes, which are no offset, live mode or cursor either).
    #[test]
    fn deviation_d122_other_parameters_that_are_not_utf8_are_decoded_lossily() {
        let req = |target: &str| HttpRequest { method: "GET".into(), target: target.into(), ..Default::default() };
        let c = Config::new();
        let sp = stream_params_from_req(&req("/ds/s?offset=1::%ff&cursor=%fe"), &c).unwrap();
        assert_eq!((1, "\u{FFFD}", "\u{FFFD}"), (sp.offset, sp.epoch.as_str(), sp.cursor.as_str()));
        assert_eq!("invalid live mode", stream_params_from_req(&req("/ds/s?offset=-1&live=%ff"), &c).unwrap_err().0);
    }

    fn message(data: &str) -> StreamMessage {
        StreamMessage { stream: "s".into(), data: data.into(), ..Default::default() }
    }

    fn request(addr: std::net::SocketAddr, method: &str, target: &str) -> String {
        request_with(addr, method, target, "")
    }

    /// [`request`] with more header lines (each ending in `\r\n`).
    fn request_with(addr: std::net::SocketAddr, method: &str, target: &str, headers: &str) -> String {
        use std::io::{Read, Write};

        let mut s = std::net::TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        write!(s, "{method} {target} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{headers}\r\n").unwrap();
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        out.to_lowercase()
    }

    /// The endpoint on an HTTP server, with public streams and one message in `s`.
    struct Served {
        node: Arc<Node>,
        memory: Arc<cabby_core::broker::Memory>,
        /// The node's metrics.
        metrics: Arc<crate::metrics::Metrics>,
        addr: std::net::SocketAddr,
        _server: Arc<server::HttpServer>,
    }

    impl Served {
        /// Connections are authenticated by `controller`, or not at all.
        fn new(controller: Option<Arc<dyn cabby_core::common::Controller>>) -> Self {
            Self::with_session_ids(controller, false)
        }

        /// [`Served::new`] with the endpoint's `request_id_as_session_id`.
        fn with_session_ids(
            controller: Option<Arc<dyn cabby_core::common::Controller>>,
            request_id_as_session_id: bool,
        ) -> Self {
            Self::with_config(controller, |conf| conf.request_id_as_session_id = request_id_as_session_id)
        }

        /// [`Served::new`] with the endpoint's settings changed by `configure`.
        fn with_config(
            controller: Option<Arc<dyn cabby_core::common::Controller>>,
            configure: impl FnOnce(&mut Config),
        ) -> Self {
            Self::with_timeouts(controller, configure, server::WRITE_TIMEOUT, None)
        }

        /// [`Served::with_config`] with the responses' write timeout, on a
        /// server with `stream_stall_timeout`.
        fn with_timeouts(
            controller: Option<Arc<dyn cabby_core::common::Controller>>,
            configure: impl FnOnce(&mut Config),
            write_timeout: Duration,
            stream_stall_timeout: Option<Duration>,
        ) -> Self {
            let mut nconf = node::Config::new();
            nconf.disconnect_mode = node::DISCONNECT_MODE_NEVER.into();
            let mut sconf = cabby_core::streams::Config::new();
            sconf.public = true;
            let streams = Arc::new(StreamsController::for_config(&sconf));
            let mut conf = Config::new();
            conf.skip_auth = controller.is_none();
            conf.poll_interval = 5;
            configure(&mut conf);
            let controller = controller.unwrap_or_else(|| streams.clone());
            let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
            let node = Node::new(
                nconf,
                vec![node::NodeOption::Controller(controller), node::NodeOption::Instrumenter(metrics.clone())],
            );
            let subscriber = Arc::new(node::LegacySubscriber::new(node.clone()));
            let memory = Arc::new(cabby_core::broker::Memory::new(
                Some(subscriber as Arc<dyn cabby_core::broker::Broadcaster>),
                None,
                &cabby_core::broker::Config::new(),
                Arc::new(cabby_core::broker::SystemClock),
            ));
            memory.set_epoch("ep");
            node.set_broker(memory.clone());
            memory.start().unwrap();
            node.start().unwrap();
            memory.handle_broadcast(&message(r#"{"n":1}"#)).unwrap();

            let srv = server::HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
            if let Some(timeout) = stream_stall_timeout {
                srv.set_stream_stall_timeout(timeout);
            }
            let mut ep =
                ds_handler(node.clone(), memory.clone(), Some(streams), None, srv.shutdown_token(), None, &conf)
                    .unwrap();
            ep.write_timeout = write_timeout;
            srv.setup_handler("/ds/*", endpoint(Arc::new(ep)));
            srv.start().unwrap();
            let addr = srv.local_addr().unwrap();
            Self { node, memory, metrics, addr, _server: srv }
        }

        /// `[requests, rejected, messages]` of history (D-145).
        fn history_counters(&self) -> [u64; 3] {
            [node::METRICS_HISTORY_REQUESTS, node::METRICS_HISTORY_REJECTED, node::METRICS_HISTORY_MSG]
                .map(|name| self.metrics.counter(name).map_or_else(|| panic!("no counter {name}"), |c| c.value()))
        }
    }

    /// Pins D-186 on Durable Streams (CORS hosts from `allowed_origins`).
    #[test]
    fn deviation_d186_cors_credentials_only_for_listed_origins() {
        crate::server::tests::support::assert_cors_credentials_only_for_listed_origins("/ds/s1", |origins| {
            let endpoint = Served::with_config(None, |conf| conf.allowed_origins = origins.to_owned());
            (endpoint.addr, endpoint)
        });
    }

    /// Pins D-207 on Durable Streams: reads from an origin `allowed_origins`
    /// does not allow, or without `Origin` but marked `Sec-Fetch-Site:
    /// cross-site`, are answered 403 before sign-in, and counted as origin
    /// refusals (D-199). Reads from an allowed origin, or with no `Origin`
    /// otherwise, are served as before.
    #[test]
    fn deviation_d207_a_read_from_a_disallowed_origin_is_refused() {
        let app = Arc::new(Answering::new(Status::Success));
        let endpoint = Served::with_config(Some(app.clone()), |conf| conf.allowed_origins = "https://a.example".into());
        let (other, cross_site) = ("Origin: https://other.example\r\n", "Sec-Fetch-Site: cross-site\r\n");
        for (method, target, refused) in [
            ("GET", "/ds/s?offset=-1", other),
            ("HEAD", "/ds/s", other),
            ("GET", "/ds/s?offset=-1&live=sse", other),
            ("GET", "/ds/s?offset=-1", cross_site),
        ] {
            let resp = request_with(endpoint.addr, method, target, &format!("{refused}Cookie: session=1\r\n"));
            assert!(resp.starts_with("http/1.1 403"), "{method} {target} {refused:?}: {resp}");
            assert!(!resp.contains("access-control-allow-origin"), "{method} {target}: {resp}");
        }
        assert!(app.1.lock().unwrap().is_empty(), "no sign-in");
        let (series, rejected) = crate::node::test_support::counts(&endpoint.metrics);
        assert!(series.contains(&("origin", 4)) && rejected == 4, "counted as origin refusals (D-199): {series:?}");

        for headers in ["Origin: https://a.example\r\n", "", "Sec-Fetch-Site: same-site\r\n"] {
            let resp = request_with(endpoint.addr, "GET", "/ds/s?offset=-1", headers);
            assert!(resp.starts_with("http/1.1 200") && resp.contains(r#"[{"n":1}]"#), "{headers:?}: {resp}");
        }
        assert_eq!(3, app.1.lock().unwrap().len());
    }

    /// Pins D-208 on Durable Streams: a preflight lets a page on an allowed
    /// origin send a read with the headers a client sends (`X-Signed`,
    /// `Last-Event-ID`, `If-None-Match`, the token header), and the page's
    /// script can read the cursor headers of the response.
    #[test]
    fn deviation_d208_a_page_can_read_across_origins() {
        use crate::server::tests::support::{assert_preflight_allows, lists};
        let endpoint = Served::with_config(None, |conf| conf.allowed_origins = "https://a.example".into());
        let headers = ["X-Signed", "Last-Event-ID", "If-None-Match", "X-JID"];
        for method in ["GET", "HEAD"] {
            assert_preflight_allows(endpoint.addr, "/ds/s", "https://a.example", method, &headers);
        }
        let resp = request_with(endpoint.addr, "GET", "/ds/s?offset=-1", "Origin: https://a.example\r\n");
        assert!(resp.starts_with("http/1.1 200"), "{resp}");
        let exposed = resp.lines().find_map(|l| l.strip_prefix("access-control-expose-headers: "));
        for header in [STREAM_OFFSET_HEADER, STREAM_CURSOR_HEADER, STREAM_UP_TO_DATE_HEADER, "ETag"] {
            assert!(lists(exposed.map(str::trim), header), "{header} not in {exposed:?}");
        }
    }

    /// Pins D-145: a read from an offset is a history request, counted with
    /// the messages it returns (none for a `304`); one the broker cannot serve
    /// (an unknown epoch, answered `410`) is rejected. A `now` read and a
    /// `HEAD` request ask for no history; a long-poll that finds none counts
    /// one request without messages, and the live message it then gets is not
    /// from history.
    #[test]
    fn deviation_d145_reads_from_an_offset_count_as_history_requests() {
        let endpoint = Served::new(None);
        let (node, memory, addr) = (&endpoint.node, &endpoint.memory, endpoint.addr);
        let request = move |method: &str, target: &str| request(addr, method, target);

        assert!(request("HEAD", "/ds/s").starts_with("http/1.1 200"));
        assert!(request("GET", "/ds/s?offset=now").starts_with("http/1.1 200"));
        assert_eq!([0, 0, 0], endpoint.history_counters(), "no history asked for");

        let get = request("GET", "/ds/s?offset=-1");
        assert!(get.contains(r#"[{"n":1}]"#), "{get}");
        assert_eq!([1, 0, 1], endpoint.history_counters());

        let etag = get.lines().find_map(|l| l.strip_prefix("etag: ")).expect("an etag").trim().to_owned();
        let cached = request_with(addr, "GET", "/ds/s?offset=-1", &format!("If-None-Match: {etag}\r\n"));
        assert!(cached.starts_with("http/1.1 304"), "{cached}");
        assert_eq!([2, 0, 1], endpoint.history_counters(), "the client has the messages");

        let gone = request("GET", "/ds/s?offset=1::other");
        assert!(gone.starts_with("http/1.1 410"), "{gone}");
        assert_eq!([3, 1, 1], endpoint.history_counters());

        let pending = std::thread::spawn(move || request("GET", "/ds/s?offset=1::ep&live=long-poll"));
        let deadline = Instant::now() + Duration::from_secs(5);
        while node.hub().streams_size() != 1 {
            assert!(Instant::now() < deadline, "long-poll session not subscribed");
            std::thread::sleep(Duration::from_millis(10));
        }
        memory.handle_broadcast(&message(r#"{"n":2}"#)).unwrap();
        assert!(pending.join().unwrap().contains(r#"[{"n":2}]"#));
        assert_eq!([4, 1, 1], endpoint.history_counters(), "the long-poll found no history");
    }

    /// Answers every connection with a status, and no error (or with an
    /// error only, as a failed RPC call does); keeps the session ids it was
    /// asked for.
    struct Answering(Status, std::sync::Mutex<Vec<String>>, bool);

    impl Answering {
        fn new(status: Status) -> Self {
            Self(status, std::sync::Mutex::default(), false)
        }

        fn failing() -> Self {
            Self(Status::Error, std::sync::Mutex::default(), true)
        }
    }

    impl cabby_core::common::Controller for Answering {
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
        ) -> Outcome<cabby_core::common::ConnectResult> {
            self.1.lock().unwrap().push(sid.to_owned());
            if self.2 {
                return Outcome { result: None, error: Some(cabby_core::common::ControllerError::new("rpc failed")) };
            }
            let result =
                cabby_core::common::ConnectResult { status: self.0, identifier: "ids".into(), ..Default::default() };
            Outcome { result: Some(result), error: None }
        }
        fn subscribe(
            &self,
            _sid: &str,
            _env: Option<&cabby_core::common::SessionEnv>,
            _ids: &str,
            _channel: &str,
        ) -> Outcome<CommandResult> {
            Outcome { result: None, error: None }
        }
        fn unsubscribe(
            &self,
            _sid: &str,
            _env: Option<&cabby_core::common::SessionEnv>,
            _ids: &str,
            _channel: &str,
        ) -> Outcome<CommandResult> {
            Outcome { result: None, error: None }
        }
        fn perform(
            &self,
            _sid: &str,
            _env: Option<&cabby_core::common::SessionEnv>,
            _ids: &str,
            _channel: &str,
            _data: &str,
        ) -> Outcome<CommandResult> {
            Outcome { result: None, error: None }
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

    #[test]
    fn only_successful_authentication_is_served() {
        for (status, want) in [(Status::Success, "200"), (Status::Failure, "401"), (Status::Error, "401")] {
            let endpoint = Served::new(Some(Arc::new(Answering::new(status))));
            let get = request(endpoint.addr, "GET", "/ds/s?offset=-1");
            assert!(get.starts_with(&format!("http/1.1 {want}")), "{status:?}: {get}");
            assert_eq!(want == "200", get.contains(r#"[{"n":1}]"#), "{status:?}: {get}");
        }
    }

    /// An SSE read's messages waiting for a client that reads nothing are
    /// limited by `max_pending_size` (the WebSocket setting): past it the
    /// session is disconnected as too slow and counted, as a WebSocket client
    /// is, before the response's write timeout.
    #[test]
    fn an_sse_client_that_falls_max_pending_size_behind_is_disconnected() {
        use std::io::Write;
        let endpoint = Served::with_config(None, |conf| conf.max_pending_size = 64 * 1024);
        let (node, memory) = (&endpoint.node, &endpoint.memory);
        // A small receive buffer: what the client does not read stays on the server.
        let runtime = tokio::runtime::Builder::new_current_thread().enable_io().build().unwrap();
        let mut client = runtime.block_on(async {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.set_recv_buffer_size(16 * 1024).unwrap();
            socket.connect(endpoint.addr).await.unwrap().into_std().unwrap()
        });
        client.set_nonblocking(false).unwrap();
        write!(client, "GET /ds/s?offset=now&live=sse HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let deadline = Instant::now() + WAIT;
        while node.size() != 1 {
            assert!(Instant::now() < deadline, "SSE session not subscribed");
            std::thread::sleep(Duration::from_millis(10));
        }

        // At most 400 messages of 32 KiB (12.5 MiB); the client reads nothing.
        let data = format!(r#"{{"x":"{}"}}"#, "x".repeat(32 * 1024));
        for _ in 0..400 {
            memory.handle_broadcast(&message(&data)).unwrap();
            if node.size() == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while node.size() != 0 {
            assert!(Instant::now() < deadline, "the session stays");
            std::thread::sleep(Duration::from_millis(10));
        }
        let slow = endpoint.metrics.counter(node::METRICS_DISCONNECTED_SLOW_CLIENTS).expect("the counter");
        assert_eq!(1, slow.value(), "disconnected as too slow");
        drop(client);
    }

    /// The endpoint with the D-202 tests' write timeout, on a server with
    /// `stream_stall_timeout`, run by `test` as a
    /// [`StreamEndpoint`](server::tests::support::StreamEndpoint) of SSE reads.
    fn with_stall_test_endpoint(
        stream_stall_timeout: Option<Duration>,
        max_pending_size: u64,
        test: impl FnOnce(&server::tests::support::StreamEndpoint),
    ) {
        let served = Served::with_timeouts(
            None,
            |conf| conf.max_pending_size = max_pending_size,
            server::tests::support::STALL_TEST_WRITE_TIMEOUT,
            stream_stall_timeout,
        );
        test(&server::tests::support::StreamEndpoint {
            addr: served.addr,
            target: "/ds/s?offset=now&live=sse",
            sessions: &|| served.node.size(),
            connections: &|| served._server.open_connections(),
            publish: &|data: &str| served.memory.handle_broadcast(&message(&format!(r#"{{"p":"{data}"}}"#))).unwrap(),
            metrics: &served.metrics,
        });
    }

    /// Pins D-202 on Durable Streams SSE reads.
    #[test]
    fn deviation_d202_a_stopped_sse_reader_is_disconnected_at_the_pending_limit() {
        with_stall_test_endpoint(None, crate::ws::DEFAULT_MAX_PENDING_SIZE, |endpoint| {
            endpoint.assert_a_stopped_reader_is_disconnected_at_the_pending_limit()
        });
    }

    /// Pins D-202 on Durable Streams SSE reads.
    #[test]
    fn deviation_d202_a_stopped_sse_reader_is_disconnected_at_the_stream_stall_timeout() {
        let timeout = server::tests::support::STALL_TEST_STREAM_STALL_TIMEOUT;
        with_stall_test_endpoint(Some(timeout), crate::ws::DEFAULT_MAX_PENDING_SIZE, |endpoint| {
            endpoint.assert_a_stopped_reader_is_disconnected_at(timeout)
        });
    }

    /// Pins D-202 on Durable Streams SSE reads: with no pending limit and no
    /// `stream_stall_timeout`, a stream has the stall limit of a finished
    /// response.
    #[test]
    fn deviation_d202_without_a_pending_limit_a_stopped_sse_reader_is_disconnected_at_the_stall_limit() {
        with_stall_test_endpoint(None, 0, |endpoint| {
            endpoint.assert_a_stopped_reader_is_disconnected_at(
                server::tests::support::STALL_TEST_WRITE_TIMEOUT * server::STALL_WRITE_TIMEOUTS,
            )
        });
    }

    /// Pins D-202 on Durable Streams SSE reads.
    #[test]
    fn deviation_d202_a_slow_sse_reader_is_kept() {
        with_stall_test_endpoint(None, crate::ws::DEFAULT_MAX_PENDING_SIZE, |endpoint| {
            endpoint.assert_a_slow_reader_is_kept()
        });
    }

    /// The endpoint with streams routed through `routed` only (other channels
    /// are rejected) and the endpoint's `pubsub_channel` set to `configured`.
    fn served_with_streams_channel(routed: &str, configured: &str) -> Served {
        let mut sconf = cabby_core::streams::Config::new();
        sconf.public = true;
        let mut router = cabby_core::router::RouterController::new(Arc::new(node::NullController));
        router.route(routed, Arc::new(StreamsController::for_config(&sconf))).unwrap();
        let configured = configured.to_owned();
        Served::with_config(Some(Arc::new(router)), move |conf| {
            conf.skip_auth = true;
            conf.pubsub_channel = configured;
        })
    }

    /// A live read subscribes to its stream through the configured streams
    /// channel (`[streams] pubsub_channel`), and gets the messages published
    /// to it.
    #[test]
    fn a_live_read_subscribes_through_the_configured_streams_channel() {
        let endpoint = served_with_streams_channel("streams", "streams");
        let (node, memory, addr) = (endpoint.node.clone(), endpoint.memory.clone(), endpoint.addr);
        let pending = std::thread::spawn(move || request(addr, "GET", "/ds/s?offset=now&live=long-poll"));
        let deadline = Instant::now() + WAIT;
        while node.hub().streams_size() != 1 {
            assert!(Instant::now() < deadline, "long-poll session not subscribed");
            std::thread::sleep(Duration::from_millis(10));
        }
        memory.handle_broadcast(&message(r#"{"n":2}"#)).unwrap();
        let got = pending.join().unwrap();
        assert!(got.starts_with("http/1.1 200") && got.contains(r#"[{"n":2}]"#), "{got}");
    }

    /// Pins D-213's limit: a long poll whose session was accepted, then
    /// closed normally before any data (here by a remote disconnect that
    /// arrived later), is answered `200`, not refused.
    #[test]
    fn deviation_d213_an_accepted_long_poll_closed_normally_is_answered_200() {
        let mut sconf = cabby_core::streams::Config::new();
        sconf.public = true;
        let mut router = cabby_core::router::RouterController::new(Arc::new(Answering::new(Status::Success)));
        router.route("streams", Arc::new(StreamsController::for_config(&sconf))).unwrap();
        let endpoint = Served::with_config(Some(Arc::new(router)), |conf| conf.pubsub_channel = "streams".into());
        let (node, addr) = (endpoint.node.clone(), endpoint.addr);
        let pending = std::thread::spawn(move || request(addr, "GET", "/ds/s?offset=now&live=long-poll"));
        crate::node::test_support::wait_until("the long poll subscribed", || node.hub().streams_size() == 1);
        node.remote_disconnect(&cabby_core::common::RemoteDisconnectMessage {
            identifier: "ids".into(),
            reconnect: false,
        });
        let got = pending.join().unwrap();
        assert!(got.starts_with("http/1.1 200"), "{got}");
    }

    /// A live read whose subscription is rejected fails at once, as one whose
    /// subscription fails with an error: a long-poll is answered `500`, an SSE
    /// read ends after the history.
    #[test]
    fn a_live_read_whose_subscription_is_rejected_fails() {
        let endpoint = served_with_streams_channel("streams", "$pubsub");
        let started = Instant::now();
        let poll = request(endpoint.addr, "GET", "/ds/s?offset=now&live=long-poll");
        assert!(poll.starts_with("http/1.1 500"), "{poll}");
        let sse = request(endpoint.addr, "GET", "/ds/s?offset=-1&live=sse");
        assert!(sse.starts_with("http/1.1 200") && sse.contains(r#"{"n":1}"#), "{sse}");
        assert!(started.elapsed() < Duration::from_secs(4), "answered before the poll interval");
        assert_eq!(0, endpoint.node.hub().streams_size());
    }

    /// Pins D-231: with `--no_pubsub_channel` (`pubsub_channel = ""`), live
    /// Durable Streams reads are answered `400` without subscribing, while
    /// non-live history and `HEAD` reads still verify names and succeed.
    #[test]
    fn deviation_d231_disabled_pubsub_channel_rejects_live_reads_only() {
        let endpoint = served_with_streams_channel("streams", "");
        let history = request(endpoint.addr, "GET", "/ds/s?offset=-1");
        assert!(history.starts_with("http/1.1 200") && history.contains(r#"{"n":1}"#), "{history}");
        let head = request(endpoint.addr, "HEAD", "/ds/s");
        assert!(head.starts_with("http/1.1 200"), "{head}");
        let poll = request(endpoint.addr, "GET", "/ds/s?offset=now&live=long-poll");
        assert!(poll.starts_with("http/1.1 400"), "{poll}");
        let sse = request(endpoint.addr, "GET", "/ds/s?offset=-1&live=sse");
        assert!(sse.starts_with("http/1.1 400"), "{sse}");
        assert_eq!(0, endpoint.node.hub().streams_size());
    }

    /// Pins D-178: a live read of a stream the pub/sub cannot carry fails as
    /// one whose subscription is rejected: a long-poll is answered `500`.
    #[test]
    fn deviation_d178_a_live_read_of_a_stream_pubsub_cannot_carry_fails() {
        let endpoint = served_with_streams_channel("streams", "streams");
        crate::pubsub::refuse_stream(&endpoint.node, "s");
        let poll = request(endpoint.addr, "GET", "/ds/s?offset=now&live=long-poll");
        assert!(poll.starts_with("http/1.1 500"), "{poll}");
        assert_eq!(0, endpoint.node.hub().streams_size());
    }

    /// A read whose authentication fails with an error (the RPC call failed)
    /// is answered `500`, in every mode, every time.
    #[test]
    fn a_failed_authentication_is_answered_500() {
        let endpoint = Served::new(Some(Arc::new(Answering::failing())));
        for _ in 0..10 {
            for target in ["/ds/s?offset=-1", "/ds/s?offset=-1&live=long-poll", "/ds/s?offset=-1&live=sse"] {
                let got = request(endpoint.addr, "GET", target);
                assert!(got.starts_with("http/1.1 500"), "{target}: {got}");
            }
        }
    }

    /// The session id the application signs in for a catch-up read, a
    /// long-poll and an SSE read with `X-Request-ID: <request_id>`.
    fn signed_in_sids(request_id_as_session_id: bool, request_id: &str) -> Vec<String> {
        use std::io::{Read, Write};
        let app = Arc::new(Answering::new(Status::Failure));
        let endpoint = Served::with_session_ids(Some(app.clone()), request_id_as_session_id);
        for target in ["/ds/s?offset=-1", "/ds/s?offset=-1&live=long-poll", "/ds/s?offset=-1&live=sse"] {
            let mut s = std::net::TcpStream::connect(endpoint.addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            write!(s, "GET {target} HTTP/1.1\r\nHost: x\r\nX-Request-ID: {request_id}\r\nConnection: close\r\n\r\n")
                .unwrap();
            let mut out = String::new();
            let _ = s.read_to_string(&mut out);
            assert!(out.starts_with("HTTP/1.1 401"), "{target}: {out}");
        }
        std::mem::take(&mut *app.1.lock().unwrap())
    }

    /// Pins D-137: by default a Durable Streams session's id is generated, also
    /// when the request has a valid `X-Request-ID`, in every read mode; with
    /// `request_id_as_session_id` the header is the session id.
    #[test]
    fn deviation_d137_the_session_id_is_generated_by_default() {
        let sids = signed_in_sids(false, "req-ds-1");
        assert_eq!(3, sids.len());
        for sid in &sids {
            assert_eq!(21, sid.len(), "{sid}");
            assert_ne!("req-ds-1", sid);
        }
        assert_eq!(vec!["req-ds-1"; 3], signed_in_sids(true, "req-ds-1"));
    }

    /// The mounted endpoint over a real socket: HEAD, catch-up, a long-poll
    /// answered by a broadcast.
    #[test]
    fn serves_on_the_http_server() {
        let endpoint = Served::new(None);
        let (node, memory) = (&endpoint.node, &endpoint.memory);
        let addr = endpoint.addr;
        let request = move |method: &str, target: &str| request(addr, method, target);

        let head = request("HEAD", "/ds/s");
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert!(head.contains("stream-next-offset: 1::ep"), "{head}");

        let get = request("GET", "/ds/s?offset=-1");
        assert!(get.starts_with("http/1.1 200"), "{get}");
        assert!(get.contains(r#"[{"n":1}]"#), "{get}");

        let pending = std::thread::spawn(move || request("GET", "/ds/s?offset=1::ep&live=long-poll"));
        let deadline = Instant::now() + Duration::from_secs(5);
        while node.size() != 1 {
            assert!(Instant::now() < deadline, "long-poll session not registered");
            std::thread::sleep(Duration::from_millis(10));
        }
        // Subscribed once the hub knows the stream.
        while node.hub().streams_size() != 1 {
            assert!(Instant::now() < deadline, "long-poll session not subscribed");
            std::thread::sleep(Duration::from_millis(10));
        }
        memory.handle_broadcast(&message(r#"{"n":2}"#)).unwrap();
        let resp = pending.join().unwrap();
        assert!(resp.starts_with("http/1.1 200"), "{resp}");
        assert!(resp.contains("stream-next-offset: 2::ep"), "{resp}");
        assert!(resp.contains(r#"[{"n":2}]"#), "{resp}");
    }

    /// The endpoint never reads a request body: every request is answered
    /// without waiting for the body its headers announce (no `100 Continue`, so
    /// the body was never polled): a preflight, a method that is not a read, a
    /// failed sign-in, and a read.
    #[test]
    fn deviation_d096_requests_are_answered_without_their_body() {
        use crate::server::tests::support::{connect, read_response};
        use std::io::Write;

        let answer = |endpoint: &Served, head: &str| {
            let mut stream = connect(endpoint.addr);
            write!(stream, "{head}\r\nHost: x\r\nContent-Length: 10\r\nExpect: 100-continue\r\n\r\n").unwrap();
            let sent = Instant::now();
            let resp = read_response(&mut stream);
            assert!(sent.elapsed() < Duration::from_secs(1), "{head}: answered after {:?}", sent.elapsed());
            resp
        };

        let refusing = Served::new(Some(Arc::new(Answering::new(Status::Failure))));
        for (head, status) in [
            ("OPTIONS /ds/s HTTP/1.1", 200),
            ("POST /ds/s HTTP/1.1", 405),
            ("PUT /ds/s HTTP/1.1", 405),
            ("GET /ds/s?offset=-1 HTTP/1.1", 401),
            ("GET /ds/s?offset=-1&live=sse HTTP/1.1", 401),
        ] {
            assert_eq!(status, answer(&refusing, head).status, "{head}");
        }

        let open = Served::new(None);
        let resp = answer(&open, "GET /ds/s?offset=-1 HTTP/1.1");
        assert_eq!((200, br#"[{"n":1}]"#.to_vec()), (resp.status, resp.body));
    }

    /// A line terminator in the data of SSE history starts another `data:`
    /// field: a client joining the fields gets the batch, which is the JSON of
    /// the catch-up response.
    #[test]
    fn deviation_d099_sse_history_keeps_line_terminators_in_data_fields() {
        let batch = [message("{\n  \"n\": 1\r\n}"), message("{\"n\":\r2}")];
        let event = String::from_utf8(encode_sse_data_event(&batch)).unwrap();
        assert_eq!("event: data\ndata:[{\ndata:   \"n\": 1\ndata: },{\"n\":\ndata: 2}]", event);

        let fields: Vec<&str> = event.split('\n').skip(1).map(|l| l.strip_prefix("data:").unwrap()).collect();
        let data: Vec<&str> = fields.iter().map(|v| v.strip_prefix(' ').unwrap_or(v)).collect();
        let joined: serde_json::Value = serde_json::from_str(&data.join("\n")).unwrap();
        let catch_up: serde_json::Value = serde_json::from_slice(&encode_json_batch(&batch)).unwrap();
        assert_eq!(serde_json::json!([{"n": 1}, {"n": 2}]), joined);
        assert_eq!(catch_up, joined);

        // Data without line terminators is written as before.
        assert_eq!(
            b"event: data\ndata:[{\"n\":1},2]".to_vec(),
            encode_sse_data_event(&[message(r#"{"n":1}"#), message("2")])
        );
    }

    /// Over a socket, with the request line as written:
    /// `/ds/https://example.com/feed` reads the stream `https://example.com/feed`,
    /// as its encoded form does, not `feed`.
    #[test]
    fn a_target_with_a_scheme_in_its_path_reads_that_stream() {
        let endpoint = Served::new(None);
        for (stream, data) in [("feed", r#"{"from":"feed"}"#), ("https://example.com/feed", r#"{"from":"url"}"#)] {
            let msg = StreamMessage { stream: stream.into(), data: data.into(), ..Default::default() };
            endpoint.memory.handle_broadcast(&msg).unwrap();
        }
        for (target, body) in [
            ("/ds/https://example.com/feed?offset=-1", r#"[{"from":"url"}]"#),
            ("/ds/https%3A%2F%2Fexample.com%2Ffeed?offset=-1", r#"[{"from":"url"}]"#),
            ("/ds/feed?offset=-1", r#"[{"from":"feed"}]"#),
        ] {
            let resp = request(endpoint.addr, "GET", target);
            assert!(resp.starts_with("http/1.1 200"), "{target}: {resp}");
            assert!(resp.ends_with(body), "{target}: {resp}");
        }
    }

    /// Over a socket: a path that is not valid UTF-8 once decoded is answered
    /// 400 with no body, as the other invalid stream requests; the encoded
    /// U+FFFD reads its stream.
    #[test]
    fn deviation_d104_a_path_that_is_not_utf8_is_answered_400() {
        let endpoint = Served::new(None);
        let msg = StreamMessage { stream: "\u{FFFD}".into(), data: r#"{"n":9}"#.into(), ..Default::default() };
        endpoint.memory.handle_broadcast(&msg).unwrap();
        for target in ["/ds/%ff?offset=-1", "/ds/%fe?offset=-1"] {
            let resp = request(endpoint.addr, "GET", target);
            assert!(resp.starts_with("http/1.1 400"), "{target}: {resp}");
            assert!(resp.ends_with("\r\n\r\n"), "{target}: an empty body: {resp}");
        }
        let resp = request(endpoint.addr, "GET", "/ds/%EF%BF%BD?offset=-1");
        assert!(resp.starts_with("http/1.1 200") && resp.ends_with(r#"[{"n":9}]"#), "{resp}");
    }

    /// Pins D-120 over a socket: a signed stream name that is not valid UTF-8 is
    /// answered 400 with no body; a cursor that is not (D-122) is read lossily
    /// and the request is served.
    #[test]
    fn deviation_d120_a_signed_name_that_is_not_utf8_is_answered_400() {
        let endpoint = Served::new(None);
        let resp = request(endpoint.addr, "GET", "/ds/s?offset=-1&signed=%ff");
        assert!(resp.starts_with("http/1.1 400") && resp.ends_with("\r\n\r\n"), "{resp}");
        let resp = request(endpoint.addr, "GET", "/ds/s?offset=-1&cursor=%ff");
        assert!(resp.starts_with("http/1.1 200") && resp.ends_with(r#"[{"n":1}]"#), "{resp}");
    }

    /// Pins D-131: a Durable Streams response carries `x-cabby-version`
    /// (Cabby's version) next to `x-anycable-version`, which is unchanged.
    #[test]
    fn deviation_d131_responses_carry_the_cabby_version() {
        let endpoint = Served::new(None);
        let resp = request(endpoint.addr, "GET", "/ds/s?offset=-1");
        assert!(resp.starts_with("http/1.1 200"), "{resp}");
        assert!(resp.contains("\r\nx-anycable-version: 1.6.23\r\n"), "{resp}");
        assert!(resp.contains(&format!("\r\nx-cabby-version: {}\r\n", env!("CARGO_PKG_VERSION"))), "{resp}");
    }

    /// Pins D-213: a session closed by a remote disconnect while it was
    /// authenticated, whose close reaches the connection only after the
    /// authentication returned (from the thread that closed it), is refused;
    /// once accepted, a normal close answers `200`.
    #[test]
    fn deviation_d213_a_close_delivered_after_the_authentication_refuses_the_session() {
        let poll_on = |rec: &Arc<Rec>| {
            let poll = PollConnection::new(Box::new(RecWriter { rec: rec.clone(), headers: http::HeaderMap::new() }));
            poll.authenticating(|| ());
            poll
        };
        let status = |accept: bool| {
            let rec = Arc::new(Rec::default());
            let poll = poll_on(&rec);
            if accept {
                assert!(poll.accepted());
            }
            poll.close(CLOSE_NORMAL_CLOSURE, "");
            rec.wait("the status", |st| st.status.is_some()).status
        };
        assert_eq!([Some(401), Some(200)], [status(false), status(true)]);
        // Closed between the check of the session and its acceptance: it
        // stays refused.
        let rec = Arc::new(Rec::default());
        let poll = poll_on(&rec);
        poll.close(CLOSE_NORMAL_CLOSURE, "");
        assert!(!poll.accepted());
        assert_eq!(Some(401), rec.wait("the status", |st| st.status.is_some()).status);
    }

    #[test]
    fn close_codes_map_to_statuses() {
        assert_eq!(401, ws_code_to_http(CLOSE_NORMAL_CLOSURE, "Auth Failed"));
        assert_eq!(200, ws_code_to_http(CLOSE_NORMAL_CLOSURE, "done"));
        assert_eq!(410, ws_code_to_http(CLOSE_GOING_AWAY, ""));
        assert_eq!(400, ws_code_to_http(CLOSE_ABNORMAL_CLOSURE, ""));
        assert_eq!(500, ws_code_to_http(CLOSE_INTERNAL_SERVER_ERR, ""));
        assert_eq!(204, ws_code_to_http(204, ""));
    }

    // ------------------------------------------------------------ live requests

    use cabby_core::broker::{Broadcaster, BrokerError, Cacheable, Memory, PresenceInfoOptions};
    use cabby_core::common::{PresenceEvent, PresenceInfo, RemoteCommandMessage};
    use std::sync::Condvar;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Bound for every wait.
    const WAIT: Duration = Duration::from_secs(5);

    /// A response as the client sees it.
    #[derive(Debug, Default, Clone)]
    struct RecState {
        status: Option<u16>,
        headers: http::HeaderMap,
        body: Vec<u8>,
        finished: bool,
    }

    impl RecState {
        fn header(&self, name: &str) -> &str {
            self.headers.get(name).map_or("", |v| v.to_str().unwrap())
        }
    }

    /// A recorded response; waiters are woken on every change.
    #[derive(Default)]
    struct Rec {
        state: Mutex<RecState>,
        changed: Condvar,
    }

    impl Rec {
        fn update(&self, f: impl FnOnce(&mut RecState)) {
            f(&mut lock(&self.state));
            self.changed.notify_all();
        }

        /// Waits up to `timeout` until `done` holds; the state then, if it does.
        fn wait_up_to(&self, timeout: Duration, done: impl Fn(&RecState) -> bool) -> Option<RecState> {
            let deadline = Instant::now() + timeout;
            let mut st = lock(&self.state);
            while !done(&st) {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return None;
                }
                st = self.changed.wait_timeout(st, left).unwrap_or_else(PoisonError::into_inner).0;
            }
            Some(st.clone())
        }

        /// Waits (bounded) until `done` holds.
        fn wait(&self, what: &str, done: impl Fn(&RecState) -> bool) -> RecState {
            self.wait_up_to(WAIT, done).unwrap_or_else(|| {
                let st = lock(&self.state);
                panic!("timed out waiting for {what}: {:?} {:?}", st.status, String::from_utf8_lossy(&st.body))
            })
        }
    }

    /// Writes into a [`Rec`]; the head goes out with the first write, flush or finish.
    struct RecWriter {
        rec: Arc<Rec>,
        headers: http::HeaderMap,
    }

    impl RecWriter {
        fn send(&self, status: u16, f: impl FnOnce(&mut RecState)) {
            self.rec.update(|st| {
                if st.status.is_none() {
                    st.status = Some(status);
                    st.headers = self.headers.clone();
                }
                f(st);
            });
        }
    }

    impl ResponseWriter for RecWriter {
        fn headers_mut(&mut self) -> &mut http::HeaderMap {
            &mut self.headers
        }
        fn write_header(&mut self, status: u16) {
            self.send(status, |_| {});
        }
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.send(200, |st| st.body.extend_from_slice(data));
            Ok(data.len())
        }
        fn flush(&mut self) {
            self.send(200, |_| {});
        }
        fn finish(&mut self) {
            self.send(200, |st| st.finished = true);
        }
    }

    /// Where a hook runs: after the n-th tail read, after the broker has the
    /// subscription (the hub gets it next), before or after the n-th history read
    /// (1-based).
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum At {
        Peak(usize),
        Subscribe,
        BeforeRead(usize),
        AfterRead(usize),
    }

    type Hook = Box<dyn FnOnce(&Memory) + Send>;

    /// The memory broker with hooks at the steps of a live request (each runs once).
    struct Hooked {
        memory: Arc<Memory>,
        peaks: AtomicUsize,
        reads: AtomicUsize,
        /// Reports no tail for any stream, as the NATS broker does.
        no_tail: std::sync::atomic::AtomicBool,
        hooks: Mutex<Vec<(At, Hook)>>,
    }

    impl Hooked {
        fn on(&self, at: At, hook: impl FnOnce(&Memory) + Send + 'static) {
            lock(&self.hooks).push((at, Box::new(hook)));
        }

        fn run(&self, at: At) {
            let hook = {
                let mut hooks = lock(&self.hooks);
                hooks.iter().position(|(a, _)| *a == at).map(|i| hooks.remove(i).1)
            };
            if let Some(hook) = hook {
                hook(&self.memory);
            }
        }

        fn read<T>(&self, read: impl FnOnce() -> T) -> T {
            let n = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
            self.run(At::BeforeRead(n));
            let result = read();
            self.run(At::AfterRead(n));
            result
        }
    }

    impl Broker for Hooked {
        fn start(&self) -> Result<(), BrokerError> {
            self.memory.start()
        }
        fn shutdown(&self) -> Result<(), BrokerError> {
            self.memory.shutdown()
        }
        fn announce(&self) -> String {
            self.memory.announce()
        }
        fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
            self.memory.handle_broadcast(msg)
        }
        fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
            self.memory.handle_command(msg)
        }
        fn subscribe(&self, stream: &str) -> String {
            let id = self.memory.subscribe(stream);
            self.run(At::Subscribe);
            id
        }
        fn unsubscribe(&self, stream: &str) -> String {
            self.memory.unsubscribe(stream)
        }
        fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
            self.read(|| self.memory.history_from(stream, epoch, offset))
        }
        fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
            self.read(|| self.memory.history_since(stream, ts))
        }
        fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
            self.memory.commit_session(sid, session)
        }
        fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
            self.memory.restore_session(sid)
        }
        fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
            self.memory.take_session(sid, take)
        }
        fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
            self.memory.touch_session(sid)
        }
        fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
            self.memory.delete_session(sid)
        }
        fn supports_presence(&self) -> bool {
            self.memory.supports_presence()
        }
        fn presence_add(
            &self,
            stream: &str,
            sid: &str,
            pid: &str,
            info: serde_json::Value,
        ) -> Result<Option<PresenceEvent>, BrokerError> {
            self.memory.presence_add(stream, sid, pid, info)
        }
        fn presence_remove(&self, stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
            self.memory.presence_remove(stream, sid)
        }
        fn presence_replace(
            &self,
            stream: &str,
            sid: &str,
            pid: &str,
            info: serde_json::Value,
        ) -> Result<Option<PresenceEvent>, BrokerError> {
            self.memory.presence_replace(stream, sid, pid, info)
        }
        fn presence_info(&self, stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
            self.memory.presence_info(stream, opts)
        }
        fn touch_presence(&self, sid: &str) -> Result<(), BrokerError> {
            self.memory.touch_presence(sid)
        }
        fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
            let tail = if self.no_tail.load(Ordering::SeqCst) { Ok(None) } else { self.memory.peak(stream) };
            self.run(At::Peak(self.peaks.fetch_add(1, Ordering::SeqCst) + 1));
            tail
        }
    }

    /// Publishes `{"n":<n>}` to `s`.
    fn publish(memory: &Memory, n: u64) {
        publish_in(memory, "s", n);
    }

    /// Publishes `{"n":<n>}` to `stream`.
    fn publish_in(memory: &Memory, stream: &str, n: u64) {
        let msg = StreamMessage { stream: stream.into(), data: format!(r#"{{"n":{n}}}"#), ..Default::default() };
        memory.handle_broadcast(&msg).unwrap();
    }

    /// Waits (bounded) until `cond` holds.
    fn wait_for(what: &str, cond: impl Fn() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// The endpoint over [`Hooked`], served without a socket: public streams,
    /// `{"n":1}` at `1::ep` in `s`.
    struct Live {
        node: Arc<Node>,
        memory: Arc<Memory>,
        broker: Arc<Hooked>,
        handler: Arc<Handler>,
    }

    /// A request served on its own thread.
    struct InFlight {
        rec: Arc<Rec>,
        done: CancellationToken,
        thread: std::thread::JoinHandle<()>,
    }

    impl Live {
        fn new() -> Self {
            Self::with(Arc::new(crate::metrics::NoopMetrics), CancellationToken::new())
        }

        /// A handler whose node counts in `metrics` and whose server shuts down with `shutdown`.
        fn with(metrics: Arc<dyn Instrumenter>, shutdown: CancellationToken) -> Self {
            let mut nconf = node::Config::new();
            nconf.disconnect_mode = node::DISCONNECT_MODE_NEVER.into();
            let mut sconf = cabby_core::streams::Config::new();
            sconf.public = true;
            let streams = Arc::new(StreamsController::for_config(&sconf));
            let mut conf = Config::new();
            conf.skip_auth = true;
            conf.poll_interval = 3;
            let node = Node::new(
                nconf,
                vec![node::NodeOption::Controller(streams.clone()), node::NodeOption::Instrumenter(metrics)],
            );
            let subscriber = Arc::new(node::LegacySubscriber::new(node.clone()));
            let memory = Arc::new(Memory::new(
                Some(subscriber as Arc<dyn Broadcaster>),
                None,
                &cabby_core::broker::Config::new(),
                Arc::new(cabby_core::broker::SystemClock),
            ));
            memory.set_epoch("ep");
            let broker = Arc::new(Hooked {
                memory: memory.clone(),
                peaks: AtomicUsize::new(0),
                reads: AtomicUsize::new(0),
                no_tail: Default::default(),
                hooks: Mutex::default(),
            });
            node.set_broker(broker.clone());
            memory.start().unwrap();
            node.start().unwrap();
            publish(&memory, 1);
            let handler = ds_handler(node.clone(), broker.clone(), Some(streams), None, shutdown, None, &conf);
            Self { node, memory, broker, handler: Arc::new(handler.unwrap()) }
        }

        fn publish(&self, n: u64) {
            publish(&self.memory, n);
        }

        fn get(&self, target: &str) -> InFlight {
            let rec = Arc::new(Rec::default());
            let done = CancellationToken::new();
            let writer = RecWriter { rec: rec.clone(), headers: http::HeaderMap::new() };
            let req =
                HttpRequest { method: "GET".into(), target: target.into(), host: "x".into(), ..Default::default() };
            let (handler, token) = (self.handler.clone(), done.clone());
            let thread = std::thread::spawn(move || handler.serve(&req, Box::new(writer), &token));
            InFlight { rec, done, thread }
        }

        /// Waits (bounded) until a live session is subscribed in the hub (`s` has none).
        fn wait_subscribed(&self) {
            wait_for("a live subscription", || self.node.hub().streams_size() == 1);
        }
    }

    impl InFlight {
        /// The response of a request that ends by itself.
        fn response(self) -> RecState {
            let st = self.rec.wait("the end of the response", |st| st.finished);
            self.thread.join().unwrap();
            st
        }

        /// Ends the request as a client going away does.
        fn close(self) -> RecState {
            self.done.cancel();
            self.response()
        }

        /// Waits (bounded) until the SSE client has `n` messages.
        fn wait_sse(&self, n: usize) -> RecState {
            self.rec.wait(&format!("{n} SSE messages"), |st| sse_read(&st.body).0.len() >= n)
        }
    }

    /// The complete events of an SSE body as `(event, data)`, pings left out.
    fn sse_events(body: &[u8]) -> Vec<(String, String)> {
        let text = String::from_utf8_lossy(body);
        let mut events: Vec<&str> = text.split("\n\n").collect();
        events.pop(); // incomplete, or empty
        events
            .into_iter()
            .filter(|e| *e != sse::COMMENT_PING)
            .map(|e| {
                let (event, data) = e.split_once('\n').expect("an event and its data");
                (event.strip_prefix("event: ").unwrap().to_owned(), data.strip_prefix("data:").unwrap().to_owned())
            })
            .collect()
    }

    /// What a client following an SSE body got: the `n` of the messages and the
    /// offset of each control event, in order.
    fn sse_read(body: &[u8]) -> (Vec<u64>, Vec<String>) {
        let (mut ns, mut offsets) = (Vec::new(), Vec::new());
        for (event, data) in sse_events(body) {
            let v: serde_json::Value = serde_json::from_str(&data).unwrap();
            if event == "data" {
                ns.extend(v.as_array().unwrap().iter().map(|m| m["n"].as_u64().unwrap()));
            } else {
                offsets.push(v["streamNextOffset"].as_str().unwrap().to_owned());
            }
        }
        (ns, offsets)
    }

    /// The `n` of the messages in a long-poll or catch-up body.
    fn json_read(body: &[u8]) -> Vec<u64> {
        let v: Vec<serde_json::Value> = serde_json::from_slice(body).unwrap();
        v.iter().map(|m| m["n"].as_u64().unwrap()).collect()
    }

    fn offsets(range: std::ops::RangeInclusive<u64>, epoch: &str) -> Vec<String> {
        range.map(|n| encode_offset(n, epoch)).collect()
    }

    /// The data and control event of the live event for `{"n":<n>}`, if the body has it.
    fn live_event(body: &[u8], n: u64) -> Option<(String, String)> {
        let events = sse_events(body);
        let i = events.iter().position(|(e, d)| e == "data" && *d == format!(r#"[{{"n":{n}}}]"#))?;
        let (event, control) = events.get(i + 1)?;
        (event == "control" && !control.contains("upToDate")).then(|| (events[i].1.clone(), control.clone()))
    }

    // ------------------------------------------------------------ D-090

    /// D-090: SSE encoders with different cursors, fed one cached message in
    /// either order, write their own cursor and the same data.
    #[test]
    fn deviation_d090_sse_encoders_keep_their_cursor_for_a_shared_message() {
        use cabby_core::common::{EncodedMessage, Reply};
        use cabby_core::encoders::CachedEncodedMessage;

        let a = SseEncoder { cursor: "100".into(), up_to_date: false };
        let b = SseEncoder { cursor: "200".into(), up_to_date: true };
        for (first, second) in [(&a, &b), (&b, &a)] {
            let msg = CachedEncodedMessage::new(EncodedMessage::Reply(Reply {
                message: Some(serde_json::json!({"n": 1})),
                offset: 7,
                epoch: "ep".into(),
                stream_id: "s".into(),
                ..Default::default()
            }));
            for e in [first, second] {
                let frame = String::from_utf8(msg.fetch_with(e).unwrap().payload.to_vec()).unwrap();
                let (data, control) = frame.split_once("\n\n").unwrap();
                assert_eq!("event: data\ndata:[{\"n\":1}]", data);
                assert_eq!(
                    String::from_utf8(encode_sse_control_event("7::ep", &e.cursor, e.up_to_date)).unwrap(),
                    control
                );
            }
        }
    }

    #[tokio::test]
    async fn live_data_and_control_are_two_complete_shared_chunks() {
        use http_body_util::BodyExt;
        let (mut w, _gone, response) = server::channel_response();
        w.flush();
        let conn = Arc::new(sse::Connection::new(Box::new(w)));
        conn.established();
        let stream = SseStream::new(conn, "123".into());
        stream.release(Watermark::default());
        let data = Arc::new(SentFrame::text(reply_frame(SseDataEncoder, 3, "ep")));
        assert!(stream.try_write_frame(&data, Duration::ZERO).unwrap());
        let mut body = response.await.into_body();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        let second = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(first.ends_with(b"\n\n"));
        assert!(second.ends_with(b"\n\n"));
        assert_eq!(second.as_ptr(), live_control("3::ep", "123", false).as_ptr());
        assert_ne!(second, live_control("3::ep", "124", false));
        assert_ne!(second, live_control("4::ep", "123", false));
        assert_ne!(second, live_control("3::ep", "123", true));
    }

    /// D-090: the endpoint's live SSE sessions share one encoded frame per message
    /// (whichever session fetches it first), and each writes its own cursor.
    #[test]
    fn deviation_d090_live_sse_sessions_share_the_data_and_keep_their_cursor() {
        use cabby_core::common::{EncodedMessage, Reply};
        use cabby_core::encoders::CachedEncodedMessage;

        let session = |cursor: &str| {
            let rec = Arc::new(Rec::default());
            let conn =
                Arc::new(sse::Connection::new(Box::new(RecWriter { rec: rec.clone(), headers: Default::default() })));
            conn.established();
            let stream = SseStream::new(conn, cursor.to_owned());
            stream.release(Watermark::default());
            (stream, rec)
        };
        let (a, b) = (session("100"), session("200"));
        for (offset, (first, second)) in [(7, (&a, &b)), (8, (&b, &a))] {
            let msg = CachedEncodedMessage::new(EncodedMessage::Reply(Reply {
                message: Some(serde_json::json!({"n": 1})),
                offset,
                epoch: "ep".into(),
                stream_id: "s".into(),
                ..Default::default()
            }));
            let frames = [first, second].map(|_| msg.fetch_with(&SseDataEncoder).unwrap());
            assert!(Arc::ptr_eq(&frames[0], &frames[1]), "the frame is encoded once");
            for ((conn, rec), frame) in [first, second].into_iter().zip(&frames) {
                lock(&rec.state).body.clear();
                conn.write(&frame.payload, Instant::now()).unwrap();
                let body = String::from_utf8(lock(&rec.state).body.clone()).unwrap();
                let want = format!(
                    "event: data\ndata:[{{\"n\":1}}]\n\nevent: control\ndata:{{\"streamCursor\":\"{}\",\"streamNextOffset\":\"{offset}::ep\"}}\n\n",
                    conn.cursor
                );
                assert_eq!(want, body);
            }
        }

        // Pings are written as they are.
        let ping = SseDataEncoder.encode(&EncodedMessage::Ping(Default::default())).unwrap();
        lock(&a.1.state).body.clear();
        a.0.write(&ping.payload, Instant::now()).unwrap();
        assert_eq!(format!("{}\n\n", sse::COMMENT_PING), String::from_utf8(lock(&a.1.state).body.clone()).unwrap());
    }

    /// D-090: SSE clients of one stream with different cursors each get their own
    /// in the control events of the same broadcasts, and the same data events.
    #[test]
    fn deviation_d090_sse_clients_get_their_own_cursor() {
        let live = Live::new();
        let cursors = [1_000_000_000_000_u64, 2_000_000_000_000];
        let clients: Vec<_> =
            cursors.iter().map(|c| live.get(&format!("/ds/s?offset=1::ep&live=sse&cursor={c}"))).collect();

        // Broadcast until both clients got the same message live (history is
        // written per request).
        let mut n = 1;
        let deadline = Instant::now() + WAIT;
        let events = loop {
            assert!(Instant::now() < deadline, "the clients did not get a live broadcast");
            n += 1;
            live.publish(n);
            let live_event = |c: &InFlight| {
                let st = c.rec.wait_up_to(Duration::from_millis(100), |st| live_event(&st.body, n).is_some())?;
                live_event(&st.body, n)
            };
            if let [Some(a), Some(b)] = [live_event(&clients[0]), live_event(&clients[1])] {
                break [a, b];
            }
        };

        assert_eq!(events[0].0, events[1].0, "the data events differ");
        for (client, (_, control)) in cursors.iter().zip(&events) {
            let control: serde_json::Value = serde_json::from_str(control).unwrap();
            let cursor: u64 = control["streamCursor"].as_str().unwrap().parse().unwrap();
            // A client cursor ahead of the clock gets 1 to 60 intervals more.
            assert!(cursor > *client && cursor <= client + 60, "client {client} got cursor {cursor}");
            assert_eq!(encode_offset(n, "ep"), control["streamNextOffset"]);
        }
        for c in clients {
            c.close();
        }
    }

    /// D-089: how live messages compare with what the client has.
    #[test]
    fn deviation_d089_live_messages_follow_the_watermark() {
        let at = |epoch: &str, offset| Some((epoch.to_owned(), offset));

        let mut mark = Watermark { position: at("ep", 2), strict: false };
        assert_eq!(Admit::Skip, mark.admit("ep", 2));
        assert_eq!(Admit::Deliver, mark.admit("ep", 3));
        assert_eq!(Admit::Skip, mark.admit("ep", 3));
        // A later epoch.
        assert_eq!(Admit::Deliver, mark.admit("ep2", 1));
        assert_eq!(at("ep2", 1), mark.position);

        // The epoch changed around the subscription: another epoch ends the
        // response until a message of the position's epoch was delivered.
        let mut mark = Watermark { position: at("ep2", 2), strict: true };
        assert_eq!(Admit::Skip, mark.admit("ep2", 1));
        assert_eq!(Admit::End, mark.admit("ep", 3));
        assert_eq!(Admit::Deliver, mark.admit("ep2", 3));
        assert_eq!(Admit::Deliver, mark.admit("ep3", 1));

        // No position yet: the first message sets it.
        let mut mark = Watermark::default();
        assert_eq!(Admit::Deliver, mark.admit("ep", 5));
        assert_eq!(Admit::Skip, mark.admit("ep", 5));
    }

    // ------------------------------------------------------------ D-089: the gate
    //
    // The tests below write to the connections directly, before `release`, so
    // the hold does not depend on the hub's delivery thread being slower than
    // the history read.

    /// The frame `encoder` makes of `{"n":<n>}` at offset `n` of `epoch`.
    fn reply_frame(encoder: impl NodeEncoder, n: u64, epoch: &str) -> Vec<u8> {
        use cabby_core::common::{EncodedMessage, Reply};
        let msg = EncodedMessage::Reply(Reply {
            message: Some(serde_json::json!({"n": n})),
            offset: n,
            epoch: epoch.into(),
            stream_id: "s".into(),
            ..Default::default()
        });
        encoder.encode(&msg).unwrap().payload.to_vec()
    }

    fn mark(epoch: &str, offset: u64, strict: bool) -> Watermark {
        Watermark { position: Some((epoch.to_owned(), offset)), strict }
    }

    /// A live SSE session with cursor `c` on an established response.
    fn sse_session() -> (Arc<SseStream>, Arc<Rec>, Arc<sse::Connection>) {
        let rec = Arc::new(Rec::default());
        let conn =
            Arc::new(sse::Connection::new(Box::new(RecWriter { rec: rec.clone(), headers: Default::default() })));
        conn.established();
        (SseStream::new(conn.clone(), "c".to_owned()), rec, conn)
    }

    fn body_text(rec: &Rec) -> String {
        String::from_utf8(lock(&rec.state).body.clone()).unwrap()
    }

    /// The data and control event an SSE session with cursor `c` writes for `n`.
    fn sse_event(n: u64) -> String {
        format!(
            "event: data\ndata:[{{\"n\":{n}}}]\n\nevent: control\ndata:{{\"streamCursor\":\"c\",\"streamNextOffset\":\"{n}::ep\"}}\n\n"
        )
    }

    /// D-089: frames written to an SSE session before `release` are held; on
    /// release, those at or below the mark are dropped, the later one and a
    /// ping are written once, in the order they came, and later frames are
    /// compared with the moved mark.
    #[test]
    fn deviation_d089_sse_holds_frames_until_release_and_drops_what_the_client_has() {
        use cabby_core::common::EncodedMessage;
        let (stream, rec, conn) = sse_session();
        let ping = SseDataEncoder.encode(&EncodedMessage::Ping(Default::default())).unwrap().payload.to_vec();
        let now = Instant::now();
        let held = [
            reply_frame(SseDataEncoder, 1, "ep"),
            reply_frame(SseDataEncoder, 2, "ep"),
            ping,
            reply_frame(SseDataEncoder, 3, "ep"),
            reply_frame(SseDataEncoder, 2, "ep"),
        ];
        for frame in &held {
            stream.write(frame, now).unwrap();
        }
        assert_eq!("", body_text(&rec), "nothing is written before the history");

        stream.release(mark("ep", 2, false));

        let released = format!("{}\n\n{}", sse::COMMENT_PING, sse_event(3));
        assert_eq!(released, body_text(&rec));
        stream.write(&reply_frame(SseDataEncoder, 3, "ep"), now).unwrap();
        stream.write(&reply_frame(SseDataEncoder, 4, "ep"), now).unwrap();
        assert_eq!(format!("{released}{}", sse_event(4)), body_text(&rec), "3 once, then 4");
        assert!(!conn.context().is_cancelled());
    }

    /// D-089: a held frame of another epoch than a strict mark's ends the SSE
    /// response on release, without being written.
    #[test]
    fn deviation_d089_sse_ends_on_another_epoch_with_a_strict_mark() {
        let (stream, rec, conn) = sse_session();
        stream.write(&reply_frame(SseDataEncoder, 5, "old"), Instant::now()).unwrap();
        assert!(!conn.context().is_cancelled());
        assert_eq!("", body_text(&rec));

        stream.release(mark("ep", 2, true));

        assert!(conn.context().is_cancelled(), "the response ends");
        assert_eq!("", body_text(&rec), "the frame is not written");
    }

    /// A long-poll connection that holds its frames.
    fn poll_session() -> (PollConnection, Arc<Rec>) {
        let rec = Arc::new(Rec::default());
        let poll = PollConnection::new(Box::new(RecWriter { rec: rec.clone(), headers: Default::default() }));
        poll.hold(0);
        (poll, rec)
    }

    /// D-089: frames written to a held long-poll before `release` (and a
    /// ping) answer nothing; on release, the response is the first frame
    /// above the mark, once, and later frames are not written.
    #[test]
    fn deviation_d089_long_poll_holds_frames_until_release_and_answers_with_the_first_the_client_lacks() {
        let (poll, rec) = poll_session();
        let now = Instant::now();
        for n in [1, 2] {
            poll.write(&reply_frame(PollEncoder, n, "ep"), now).unwrap();
        }
        poll.write_ping(now).unwrap();
        for n in [3, 4] {
            poll.write(&reply_frame(PollEncoder, n, "ep"), now).unwrap();
        }
        assert!(!poll.is_done(), "nothing is answered before the history");
        assert_eq!(None, lock(&rec.state).status);

        poll.release(mark("ep", 2, false));

        assert!(poll.is_done());
        assert_poll(&lock(&rec.state).clone(), &[3], "3::ep");
        poll.write(&reply_frame(PollEncoder, 5, "ep"), now).unwrap();
        assert_poll(&lock(&rec.state).clone(), &[3], "3::ep");
    }

    /// D-089: a held frame of another epoch than a strict mark's answers the
    /// long-poll with 204, as an elapsed poll interval does.
    #[test]
    fn deviation_d089_long_poll_ends_on_another_epoch_with_a_strict_mark() {
        let (poll, rec) = poll_session();
        poll.write(&reply_frame(PollEncoder, 5, "old"), Instant::now()).unwrap();
        assert!(!poll.is_done());

        poll.release(mark("ep", 2, true));

        assert!(poll.is_done());
        let st = lock(&rec.state).clone();
        assert_eq!((Some(204), true), (st.status, st.body.is_empty()), "{st:?}");
    }

    // ------------------------------------------------------------ D-089: SSE

    fn sse(offset: &str) -> String {
        format!("/ds/s?offset={offset}&live=sse")
    }

    fn long_poll(offset: &str) -> String {
        format!("/ds/s?offset={offset}&live=long-poll")
    }

    /// D-089: a message published while the subscription is installed and one
    /// published after the history read reach the SSE client once, in order.
    #[test]
    fn deviation_d089_sse_delivers_what_lands_between_catch_up_and_live() {
        let live = Live::new();
        live.broker.on(At::Subscribe, |m| publish(m, 2));
        live.broker.on(At::AfterRead(1), |m| publish(m, 3));
        let c = live.get(&sse("1::ep"));
        c.wait_sse(2);
        live.publish(4);
        c.wait_sse(3);
        assert_eq!((vec![2, 3, 4], offsets(2..=4, "ep")), sse_read(&c.close().body));
    }

    /// D-089: with nothing to catch up on, a message published after the history
    /// read reaches the SSE client.
    #[test]
    fn deviation_d089_sse_empty_history_then_a_message_before_live() {
        let live = Live::new();
        live.broker.on(At::AfterRead(1), |m| publish(m, 2));
        let c = live.get(&sse("1::ep"));
        c.wait_sse(1);
        live.publish(3);
        c.wait_sse(2);
        assert_eq!((vec![2, 3], offsets(2..=3, "ep")), sse_read(&c.close().body));
    }

    /// D-089: a message both in the history and in the live queue reaches the SSE
    /// client once, with the history.
    #[test]
    fn deviation_d089_sse_a_message_in_history_and_live_once() {
        let live = Live::new();
        live.broker.on(At::BeforeRead(1), |m| publish(m, 2));
        let c = live.get(&sse("1::ep"));
        let st = c.wait_sse(1);
        assert!(live_event(&st.body, 2).is_none(), "not with the history: {:?}", String::from_utf8_lossy(&st.body));
        live.publish(3);
        c.wait_sse(2);
        assert_eq!((vec![2, 3], offsets(2..=3, "ep")), sse_read(&c.close().body));
    }

    /// D-089: `offset=now` delivers what is published after the tail is read,
    /// before and after the subscription is installed.
    #[test]
    fn deviation_d089_sse_now() {
        let live = Live::new();
        live.broker.on(At::Peak(1), |m| publish(m, 2));
        live.broker.on(At::AfterRead(1), |m| publish(m, 3));
        let c = live.get(&sse(NOW_OFFSET));
        c.wait_sse(2);
        live.publish(4);
        c.wait_sse(3);
        assert_eq!((vec![2, 3, 4], offsets(2..=4, "ep")), sse_read(&c.close().body));
    }

    /// D-089: when the epoch changes between the subscription and the history
    /// read, a live message of the previous epoch ends the stream after the
    /// history; the client resumes from the history's offset.
    #[test]
    fn deviation_d089_sse_epoch_change_before_the_history_read() {
        let live = Live::new();
        live.broker.on(At::BeforeRead(1), |m| {
            publish(m, 2);
            m.set_epoch("ep2");
        });
        let st = live.get(&sse(START_OFFSET)).response();
        assert_eq!((vec![1, 2], offsets(2..=2, "ep2")), sse_read(&st.body));

        live.broker.on(At::AfterRead(2), |m| publish(m, 3));
        let c = live.get(&sse("2::ep2"));
        c.wait_sse(1);
        assert_eq!((vec![3], offsets(3..=3, "ep2")), sse_read(&c.close().body));
    }

    /// D-089: an offset of an epoch that ended before the history read is gone,
    /// as before.
    #[test]
    fn deviation_d089_sse_offset_of_a_previous_epoch_is_gone() {
        let live = Live::new();
        live.broker.on(At::BeforeRead(1), |m| m.set_epoch("ep2"));
        assert_eq!(Some(410), live.get(&sse("1::ep")).response().status);
    }

    /// D-089: an epoch change after the history read is delivered live, as before.
    #[test]
    fn deviation_d089_sse_a_later_epoch_is_delivered() {
        let live = Live::new();
        live.broker.on(At::AfterRead(1), |m| {
            m.set_epoch("ep2");
            publish(m, 2);
        });
        let c = live.get(&sse("1::ep"));
        c.wait_sse(1);
        live.publish(3);
        c.wait_sse(2);
        assert_eq!((vec![2, 3], offsets(2..=3, "ep2")), sse_read(&c.close().body));
    }

    // ------------------------------------------------------------ D-089: long-poll

    /// A long-poll data response with these messages and next offset.
    fn assert_poll(st: &RecState, ns: &[u64], next: &str) {
        assert_eq!(Some(200), st.status, "{st:?}");
        assert_eq!(ns, json_read(&st.body));
        assert_eq!(next, st.header(STREAM_OFFSET_HEADER));
    }

    /// D-089: with nothing to catch up on, a long-poll returns a message published
    /// after the history read instead of timing out.
    #[test]
    fn deviation_d089_long_poll_returns_what_lands_before_live() {
        let live = Live::new();
        live.broker.on(At::AfterRead(1), |m| publish(m, 2));
        assert_poll(&live.get(&long_poll("1::ep")).response(), &[2], "2::ep");
    }

    /// D-089: a long-poll client following the offsets it gets receives every
    /// message once, in order.
    #[test]
    fn deviation_d089_long_poll_follows_the_offsets() {
        let live = Live::new();
        live.broker.on(At::AfterRead(1), |m| publish(m, 2));
        live.broker.on(At::Subscribe, |m| publish(m, 3));
        assert_poll(&live.get(&long_poll("1::ep")).response(), &[2, 3], "3::ep");
        // The next poll reads nothing (read 3), subscribes and reads again (read 4).
        live.broker.on(At::AfterRead(4), |m| publish(m, 4));
        assert_poll(&live.get(&long_poll("3::ep")).response(), &[4], "4::ep");
    }

    /// D-089: a message both in the history and in the live queue is returned once.
    #[test]
    fn deviation_d089_long_poll_a_message_in_history_and_live_once() {
        let live = Live::new();
        live.broker.on(At::BeforeRead(2), |m| publish(m, 2));
        assert_poll(&live.get(&long_poll("1::ep")).response(), &[2], "2::ep");
        live.broker.on(At::AfterRead(4), |m| publish(m, 3));
        assert_poll(&live.get(&long_poll("2::ep")).response(), &[3], "3::ep");
    }

    /// D-089: `offset=now` returns a message published after the tail is read,
    /// with the headers of `now` reads (not cacheable, no `ETag`).
    #[test]
    fn deviation_d089_long_poll_now() {
        let live = Live::new();
        live.broker.on(At::Peak(1), |m| publish(m, 2));
        let st = live.get(&long_poll(NOW_OFFSET)).response();
        assert_poll(&st, &[2], "2::ep");
        assert_eq!("no-store", st.header("cache-control"));
        assert_eq!("", st.header("etag"));
    }

    /// Pins D-199: a live response that the server shutdown ends (SSE or
    /// long-poll) counts one `server_restart`; one the client ends counts
    /// nothing.
    #[test]
    fn deviation_d199_server_restart() {
        use crate::node::test_support::assert_counted;
        for target in [sse("1::ep"), long_poll("1::ep")] {
            let (metrics, shutdown) = (Arc::new(crate::metrics::Metrics::new(Vec::new(), 0)), CancellationToken::new());
            let live = Live::with(metrics.clone(), shutdown.clone());
            let gone = live.get(&target);
            live.wait_subscribed();
            gone.close();
            wait_for("the stream left", || live.node.hub().streams_size() == 0);
            assert_counted(&metrics, None);

            let ended = live.get(&target);
            live.wait_subscribed();
            shutdown.cancel();
            ended.response();
            assert_counted(&metrics, Some(crate::node::DisconnectReason::ServerRestart));
        }
    }

    /// Pins D-199: a request not allowed its stream (a signed name that does
    /// not verify) counts one `auth_failed`, in every read mode.
    #[test]
    fn deviation_d199_auth_failed_for_a_stream_not_allowed() {
        use crate::node::test_support::assert_counted;
        for target in
            ["/ds/s?offset=-1&signed=x", "/ds/s?offset=-1&live=long-poll&signed=x", "/ds/s?offset=-1&live=sse&signed=x"]
        {
            let endpoint = Served::new(None);
            let got = request(endpoint.addr, "GET", target);
            assert!(got.starts_with("http/1.1 401"), "{target}: {got}");
            assert_counted(&endpoint.metrics, Some(crate::node::DisconnectReason::AuthFailed));
        }
    }

    /// D-089: when the epoch changes between the subscription and the history
    /// read, the long-poll is gone, as when it changes before.
    #[test]
    fn deviation_d089_long_poll_epoch_change_before_the_history_read() {
        let live = Live::new();
        live.broker.on(At::BeforeRead(2), |m| m.set_epoch("ep2"));
        assert_eq!(Some(410), live.get(&long_poll("1::ep")).response().status);
    }

    /// D-089: `offset=now` when the epoch changed after the tail was read: a live
    /// message of another epoch ends the long-poll with `204` at once, and the
    /// client polls again.
    #[test]
    fn deviation_d089_long_poll_now_and_an_epoch_change() {
        let live = Live::new();
        live.broker.on(At::BeforeRead(1), |m| m.set_epoch("ep2"));
        live.broker.on(At::AfterRead(1), |m| publish(m, 2));
        let started = Instant::now();
        let st = live.get(&long_poll(NOW_OFFSET)).response();
        assert_eq!(Some(204), st.status, "{st:?}");
        assert!(started.elapsed() < Duration::from_secs(2), "answered at the poll interval");
    }

    /// D-089: an epoch change after the history read is delivered, as before.
    #[test]
    fn deviation_d089_long_poll_a_later_epoch_is_delivered() {
        let live = Live::new();
        live.broker.on(At::AfterRead(2), |m| {
            m.set_epoch("ep2");
            publish(m, 2);
        });
        assert_poll(&live.get(&long_poll("1::ep")).response(), &[2], "2::ep2");
    }

    // ------------------------------------------------------------ D-089: `now` on an empty stream

    /// D-089: `offset=now` on a stream without entries: a message published after
    /// the tail read and before the subscription, and one after, reach the SSE
    /// client once, in order.
    #[test]
    fn deviation_d089_sse_now_on_an_empty_stream() {
        let live = Live::new();
        live.broker.on(At::Peak(1), |m| publish_in(m, "e", 1));
        let c = live.get("/ds/e?offset=now&live=sse");
        c.wait_sse(1);
        publish_in(&live.memory, "e", 2);
        c.wait_sse(2);
        assert_eq!((vec![1, 2], offsets(1..=2, "ep")), sse_read(&c.close().body));
    }

    /// D-089: `offset=now` on a stream without entries and nothing published
    /// before the subscription: live messages, as before.
    #[test]
    fn deviation_d089_sse_now_on_an_empty_stream_without_a_gap() {
        let live = Live::new();
        let c = live.get("/ds/e?offset=now&live=sse");
        live.wait_subscribed();
        publish_in(&live.memory, "e", 1);
        c.wait_sse(1);
        publish_in(&live.memory, "e", 2);
        c.wait_sse(2);
        assert_eq!((vec![1, 2], offsets(1..=2, "ep")), sse_read(&c.close().body));
    }

    /// D-089: `offset=now` on a stream without entries: a long-poll returns a
    /// message published after the tail read and before the subscription, and the
    /// next poll the one after.
    #[test]
    fn deviation_d089_long_poll_now_on_an_empty_stream() {
        let live = Live::new();
        live.broker.on(At::Peak(1), |m| publish_in(m, "e", 1));
        let st = live.get("/ds/e?offset=now&live=long-poll").response();
        assert_poll(&st, &[1], "1::ep");
        assert_eq!("no-store", st.header("cache-control"));

        let next = live.get("/ds/e?offset=1::ep&live=long-poll");
        live.wait_subscribed();
        publish_in(&live.memory, "e", 2);
        assert_poll(&next.response(), &[2], "2::ep");
    }

    /// D-089: `offset=now` on a stream without entries and nothing published
    /// before the subscription: the first live message, as before.
    #[test]
    fn deviation_d089_long_poll_now_on_an_empty_stream_without_a_gap() {
        let live = Live::new();
        let pending = live.get("/ds/e?offset=now&live=long-poll");
        live.wait_subscribed();
        publish_in(&live.memory, "e", 1);
        assert_poll(&pending.response(), &[1], "1::ep");
    }

    /// D-089: `offset=now` with a broker that reports no tail for a stream with
    /// entries: its history is not read, and only later messages are delivered.
    #[test]
    fn deviation_d089_now_ignores_history_when_the_broker_reports_no_tail() {
        let live = Live::new();
        live.broker.no_tail.store(true, Ordering::SeqCst);
        let c = live.get(&sse(NOW_OFFSET));
        live.wait_subscribed();
        live.publish(2);
        c.wait_sse(1);
        assert_eq!((vec![2], offsets(2..=2, "ep")), sse_read(&c.close().body));
    }

    /// A [`RecWriter`] whose body writes wait until the test lets them go.
    struct GatedWriter {
        rec: RecWriter,
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    }

    impl ResponseWriter for GatedWriter {
        fn headers_mut(&mut self) -> &mut http::HeaderMap {
            self.rec.headers_mut()
        }
        fn write_header(&mut self, status: u16) {
            self.rec.write_header(status);
        }
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            let _ = self.entered.send(());
            let _ = self.release.recv_timeout(Duration::from_secs(60));
            self.rec.write(data)
        }
        fn flush(&mut self) {
            self.rec.flush();
        }
        fn finish(&mut self) {
            self.rec.finish();
        }
    }

    /// D-141: the live messages held while the history was written are
    /// released without waiting for a client that reads nothing: what the
    /// response cannot take yet stays with the stream, in order, and goes out
    /// once the client reads, before any later message. Before, releasing
    /// waited for the client on the thread that set the request up, up to the
    /// write timeout.
    #[test]
    fn deviation_d141_releasing_held_messages_does_not_wait_for_the_client() {
        use http_body_util::BodyExt;
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (w, _gone, resp) = server::channel_response_with_limits(64, Duration::from_secs(60), false, None, None);
        let writer = shared_writer(Box::new(w));
        {
            let mut w = lock_writer(&writer);
            w.write_header(200);
            w.flush();
        }
        let conn = Arc::new(sse::Connection::with_writer(writer.clone()));
        let stream = SseStream::new(conn.clone(), "c".to_owned());
        for n in 1..=3 {
            stream.write(&reply_frame(SseDataEncoder, n, "ep"), Instant::now()).unwrap();
        }
        // The history fills the response's queue.
        let history = format!(": {}\n\n", "x".repeat(60));
        lock_writer(&writer).write(history.as_bytes()).unwrap();
        conn.established();

        let (tx, released) = std::sync::mpsc::channel();
        {
            let stream = stream.clone();
            std::thread::spawn(move || {
                stream.release(Watermark::default());
                let _ = tx.send(());
            });
        }
        released.recv_timeout(WAIT).expect("release returns while the client reads nothing");

        let mut body = rt.block_on(resp).into_body();
        let mut got = Vec::new();
        while !String::from_utf8_lossy(&got).contains("\"streamNextOffset\":\"3::ep\"") {
            let frame =
                rt.block_on(async { tokio::time::timeout(WAIT, body.frame()).await }).expect("data within the wait");
            got.extend_from_slice(&frame.expect("the body goes on").expect("data").into_data().unwrap());
        }
        let live = Arc::new(SentFrame::text(reply_frame(SseDataEncoder, 4, "ep")));
        assert_eq!(Ok(true), stream.try_write_frame(&live, Duration::from_secs(60)));
        stream.close(CLOSE_NORMAL_CLOSURE, "");
        lock_writer(&writer).finish();
        got.extend_from_slice(&rt.block_on(body.collect()).unwrap().to_bytes());

        let events = got.strip_prefix(history.as_bytes()).expect("the history comes first");
        assert_eq!((vec![1, 2, 3, 4], offsets(1..=4, "ep")), sse_read(events));
    }

    /// Over the server's response writer, an SSE read takes no live message
    /// while it holds them for the history: the session keeps each (within
    /// its pending size limit) and is woken once the history is written; the
    /// messages it then delivers are compared with the watermark (D-089).
    #[test]
    fn live_messages_wait_in_the_session_while_the_history_is_written() {
        use http_body_util::BodyExt;
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (w, _gone, resp) = server::channel_response_with_limits(1024, Duration::from_secs(60), false, None, None);
        let writer = shared_writer(Box::new(w));
        {
            let mut w = lock_writer(&writer);
            w.write_header(200);
            w.flush();
        }
        let conn = Arc::new(sse::Connection::with_writer(writer.clone()));
        let stream = SseStream::new(conn.clone(), "c".to_owned());
        let (tx, writable) = std::sync::mpsc::channel();
        let tx = Mutex::new(tx);
        stream.set_writable_handler(Box::new(move || {
            let _ = tx.lock().unwrap().send(());
        }));
        let live = |n| Arc::new(SentFrame::text(reply_frame(SseDataEncoder, n, "ep")));
        assert_eq!(Ok(false), stream.try_write_frame(&live(2), Duration::from_secs(60)), "not taken while held");
        conn.established();
        stream.release(mark("ep", 2, false));
        writable.try_recv().expect("the session is woken at release");
        assert_eq!(Ok(true), stream.try_write_frame(&live(2), Duration::from_secs(60)), "the client has 2");
        assert_eq!(Ok(true), stream.try_write_frame(&live(3), Duration::from_secs(60)));
        stream.close(CLOSE_NORMAL_CLOSURE, "");
        lock_writer(&writer).finish();
        let body = rt.block_on(async { resp.await.into_body().collect().await.unwrap().to_bytes() });
        assert_eq!((vec![3], offsets(3..=3, "ep")), sse_read(&body));
    }

    /// A long-poll that holds more than `max_pending_size` bytes of live
    /// messages while it reads the history is answered `204`, as an elapsed
    /// poll interval is: the client polls again from its offset. What it held
    /// is dropped.
    #[test]
    fn a_long_poll_holding_more_than_max_pending_size_is_answered_204() {
        let rec = Arc::new(Rec::default());
        let poll = PollConnection::new(Box::new(RecWriter { rec: rec.clone(), headers: Default::default() }));
        let frame = reply_frame(PollEncoder, 3, "ep");
        poll.hold(2 * frame.len() as u64);
        let now = Instant::now();
        poll.write(&frame, now).unwrap();
        poll.write(&frame, now).unwrap();
        assert!(!poll.is_done(), "up to the limit");
        poll.write(&frame, now).unwrap();
        assert!(poll.is_done(), "past the limit");
        let st = lock(&rec.state).clone();
        assert_eq!((Some(204), true), (st.status, st.body.is_empty()), "{st:?}");
        assert!(!lock(&poll.state).gate.is_held(), "nothing is kept");
        poll.release(mark("ep", 2, false));
        assert_eq!(Some(204), lock(&rec.state).status);

        let unlimited = PollConnection::new(Box::new(RecWriter { rec: rec.clone(), headers: Default::default() }));
        unlimited.hold(0);
        for _ in 0..10 {
            unlimited.write(&frame, now).unwrap();
        }
        assert!(!unlimited.is_done(), "0: no limit");
    }

    /// A writer whose body writes fail (the client is gone).
    struct BrokenWriter(http::HeaderMap);

    impl ResponseWriter for BrokenWriter {
        fn headers_mut(&mut self) -> &mut http::HeaderMap {
            &mut self.0
        }
        fn write_header(&mut self, _status: u16) {}
        fn write(&mut self, _data: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) {}
    }

    /// A write that fails when an SSE read releases its held messages, or
    /// when the response takes its kept events, ends the response, as a
    /// failed live write does: the read does not wait for its next message to
    /// notice.
    #[test]
    fn a_failed_write_at_release_ends_the_sse_response() {
        let conn = Arc::new(sse::Connection::new(Box::new(BrokenWriter(Default::default()))));
        let stream = SseStream::new(conn.clone(), "c".to_owned());
        stream.write(&reply_frame(SseDataEncoder, 3, "ep"), Instant::now()).unwrap();
        conn.established();
        assert!(!conn.is_done());
        stream.release(mark("ep", 2, false));
        assert!(conn.is_done(), "the response ends");

        let conn = Arc::new(sse::Connection::new(Box::new(BrokenWriter(Default::default()))));
        let stream = SseStream::new(conn.clone(), "c".to_owned());
        conn.established();
        stream.release(Watermark::default());
        lock(&stream.gate).ready.push_back(LiveEvent::Ping(Bytes::from_static(b"data: kept\n\n")));
        stream.on_writable();
        assert!(conn.is_done(), "the response ends");
    }

    /// A data response's headers and status go out only if the poll was not
    /// answered already: on a poll the server closed meanwhile (`410` on a
    /// disconnect), the cache headers of the data stay off the `410`.
    #[test]
    fn a_data_answer_leaves_a_closed_poll_as_it_was() {
        let cache = |h: &mut http::HeaderMap| set_header(h, "cache-control", "public, max-age=60");
        let rec = Arc::new(Rec::default());
        let poll = PollConnection::new(Box::new(RecWriter { rec: rec.clone(), headers: Default::default() }));
        assert!(poll.answer(200, cache));
        let st = lock(&rec.state).clone();
        assert_eq!((Some(200), "public, max-age=60"), (st.status, st.header("cache-control")));

        let (w, _gone, resp) = server::channel_response_with_limits(1024, Duration::from_secs(60), false, None, None);
        let writer = shared_writer(Box::new(w));
        let poll = PollConnection::with_writer(writer.clone());
        poll.close(CLOSE_GOING_AWAY, "");
        assert!(!poll.answer(200, cache), "answered already");
        lock_writer(&writer).finish();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let head = rt.block_on(resp);
        assert_eq!(410, head.status().as_u16());
        assert_eq!(Some("no-store"), head.headers().get("cache-control").and_then(|v| v.to_str().ok()));
    }

    /// Closing a long-poll (the poll interval elapsing, shutdown) does not wait
    /// for the data response's write: `close` returns while the write is
    /// blocked, and has no effect on the response, which is the data.
    #[test]
    fn a_long_poll_close_does_not_wait_for_the_response_write() {
        let rec = Arc::new(Rec::default());
        let (entered_tx, entered) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let writer = GatedWriter {
            rec: RecWriter { rec: rec.clone(), headers: Default::default() },
            entered: entered_tx,
            release: release_rx,
        };
        let poll = Arc::new(PollConnection::new(Box::new(writer)));
        {
            let poll = poll.clone();
            std::thread::spawn(move || poll.write(&reply_frame(PollEncoder, 3, "ep"), Instant::now()));
        }
        entered.recv_timeout(WAIT).expect("the response write starts");

        let (closed_tx, closed) = std::sync::mpsc::channel();
        {
            let poll = poll.clone();
            std::thread::spawn(move || {
                poll.close(204, "No content");
                let _ = closed_tx.send(());
            });
        }
        let returned = closed.recv_timeout(WAIT);
        release.send(()).unwrap();
        returned.expect("close returns while the write is blocked");
        assert!(poll.is_done());

        assert_poll(&rec.wait("the data response", |st| !st.body.is_empty()), &[3], "3::ep");
    }

    /// A long poll whose interval elapses while the data response decided
    /// just before is being written answers with that data: the wait lasts
    /// until it is written, so the handler does not finish the response
    /// first (with an empty `200` and no offset headers).
    #[test]
    fn a_long_poll_interval_that_elapses_during_the_data_write_waits_for_it() {
        let rec = Arc::new(Rec::default());
        let w = shared_writer(Box::new(RecWriter { rec: rec.clone(), headers: Default::default() }));
        let poll = Arc::new(PollConnection::with_writer(w.clone()));
        // A message arrived as the interval elapsed: its response is decided,
        // and not written yet.
        let data = poll.respond(&mut lock(&poll.state), &reply_frame(PollEncoder, 3, "ep")).unwrap();
        let data = data.expect("a data response");
        let handler = {
            let poll = poll.clone();
            std::thread::spawn(move || {
                let (shutdown, request_done, log) =
                    (CancellationToken::new(), CancellationToken::new(), Logger::default());
                server::runtime_handle().block_on(wait_long_poll(
                    &poll,
                    Duration::ZERO,
                    &shutdown,
                    &request_done,
                    &log,
                ));
                // As the handler does once the wait returns.
                lock_writer(&w).finish();
            })
        };
        std::thread::sleep(Duration::from_millis(100));
        poll.send(data).unwrap();
        handler.join().unwrap();
        assert_poll(&rec.wait("the end of the response", |st| st.finished), &[3], "3::ep");
    }
}
