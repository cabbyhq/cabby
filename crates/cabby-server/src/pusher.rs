//! Pusher protocol compatibility (upstream package `pusher`): the WebSocket
//! protocol encoder, the `$pusher` channel controller, the executor verifying
//! private/presence channel signatures, and the Pusher REST API.
//!
//! # Mounting (upstream `cli.Runner`)
//!
//! When [`Config::enabled`]:
//! * the WebSocket endpoint at `/app/<app_key>` is [`websocket_handler`];
//! * `$pusher` is routed to [`Controller`] (`router.route(CHANNEL_NAME, ...)`);
//! * the REST API ([`RestApi`]) is mounted at `/apps/<app_id>/*` on the main
//!   server ([`RestApi::into_handler`]) or, with `api_port`, served by its own
//!   [`Server`].

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use cabby_core::broadcast::{BroadcastError, Handler as BroadcastHandler, Undelivered};
use cabby_core::broker::{Broker, BrokerError, PresenceInfoOptions};
use cabby_core::common::{
    self, CommandResult, ConnectResult, Controller as NodeController, ControllerError, Message, MessageData, Outcome,
    PresenceEvent, Reply, SessionEnv, Status, StreamMessage, StringMap,
};
use cabby_core::encoders::{EncodeError, EncodedMessageJson, Encoder as NodeEncoder, SentFrame};
use cabby_core::gojson::{self, canonical};
use cabby_core::logger::{Attr, Level, LogValue};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use crate::node::{Executor as NodeExecutor, Node, NodeError, Session, SessionOption};
use crate::server::{self, HttpServer, ServerError};
use crate::ws::{self, SharedHeadersExtractor, WebsocketHandler};

pub(crate) mod cache;
pub(crate) mod cluster;
pub(crate) mod users;
pub(crate) mod webhooks;

pub use cache::CACHE_MISS_TYPE;
pub use users::{PusherSigninData, SIGNIN_SUCCESS_TYPE, SIGNIN_TYPE, USER_CHANNEL_PREFIX};

/// Default REST API body limit (upstream `defaultMaxBodySize`, 1 MB).
pub const DEFAULT_MAX_BODY_SIZE: i64 = 1_048_576;

fn log(level: Level, msg: &str, attrs: &[Attr]) {
    if !crate::metrics::log_enabled(level) {
        return;
    }
    let mut all = Vec::with_capacity(attrs.len() + 1);
    all.push(Attr::new("context", LogValue::String("pusher".into())));
    all.extend_from_slice(attrs);
    crate::metrics::log(level, msg, &all);
}

/// Pusher settings (upstream `pusher.Config`). TOML keys follow the upstream tags.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Config {
    pub app_id: String,
    pub app_key: String,
    pub secret: String,
    /// Port for the Pusher HTTP API (0: the main server port).
    pub api_port: i64,
    /// Upstream `AddCORSHeaders` (no TOML tag upstream: matched by field name).
    #[serde(rename = "AddCORSHeaders")]
    pub add_cors_headers: bool,
    /// Upstream `CORSHosts` (comma-separated).
    #[serde(rename = "CORSHosts")]
    pub cors_hosts: String,
    pub max_body_size: i64,
    /// Cabby only: a public channel (no `private-` or `presence-` prefix) is
    /// subscribed to only when its name starts with this prefix; empty, the
    /// default, allows every name (D-168).
    pub public_channel_prefix: String,
    /// Cabby only: serve cache channels ([`CACHE_CHANNEL_PREFIXES`]) from the
    /// broker's history (D-252). Off, they are refused (D-204).
    pub cache_channels: bool,
    pub webhook_url: String,
    pub webhook_events: String,
    pub webhook_timeout: i64,
    pub webhook_batch_window: i64,
    pub webhook_max_queue: i64,
    pub webhook_max_retries: i64,
    pub webhook_max_rate: i64,
    pub webhook_allow_private_ips: bool,
    pub webhook_max_client_event_size: i64,
}

cabby_core::redacted_debug!(
    Config,
    show [
        app_id, app_key, api_port, add_cors_headers, cors_hosts, max_body_size, public_channel_prefix,
        cache_channels, webhook_events, webhook_timeout, webhook_batch_window, webhook_max_queue, webhook_max_retries, webhook_max_rate, webhook_allow_private_ips, webhook_max_client_event_size
    ],
    hide [secret, webhook_url]
);

impl Default for Config {
    fn default() -> Self {
        Self {
            app_id: String::new(),
            app_key: String::new(),
            secret: String::new(),
            api_port: 0,
            add_cors_headers: false,
            cors_hosts: String::new(),
            max_body_size: 0,
            public_channel_prefix: String::new(),
            cache_channels: false,
            webhook_url: String::new(),
            webhook_events: String::new(),
            webhook_timeout: 5,
            webhook_batch_window: 50,
            webhook_max_queue: 1000,
            webhook_max_retries: 3,
            webhook_max_rate: 100,
            webhook_allow_private_ips: false,
            webhook_max_client_event_size: 10240,
        }
    }
}

impl Config {
    /// Upstream `NewConfig()`.
    pub fn new() -> Self {
        Self { max_body_size: DEFAULT_MAX_BODY_SIZE, ..Default::default() }
    }

    pub fn enabled(&self) -> bool {
        !self.app_id.is_empty() && !self.app_key.is_empty()
    }

    pub(crate) fn public_channel_warning(
        &self,
        rpc: bool,
        streams: &cabby_core::streams::Config,
    ) -> Option<&'static str> {
        let signed = (!streams.pubsub_channel.is_empty() && !streams.secret.is_empty())
            || (streams.turbo && streams.turbo_key().is_some_and(|key| !key.is_empty()))
            || (streams.cable_ready && streams.cable_ready_key().is_some_and(|key| !key.is_empty()));
        (self.enabled() && self.public_channel_prefix.is_empty() && !streams.public && (rpc || signed)).then_some(
            "Pusher public channels share stream names with Action Cable. Set --pusher_public_channel_prefix to isolate public channels",
        )
    }

    /// The WebSocket path (upstream `fmt.Sprintf("/app/%s", AppKey)`).
    pub fn websocket_path(&self) -> String {
        format!("/app/{}", self.app_key)
    }

    /// The REST API mount pattern (upstream `fmt.Sprintf("/apps/%s/*", AppID)`).
    pub fn api_path(&self) -> String {
        format!("/apps/{}/*", self.app_id)
    }

    /// Renders the settings as an annotated TOML section body (upstream `ToToml`).
    pub fn to_toml(&self) -> String {
        fn optional(out: &mut String, key: &str, value: &str) {
            if value.is_empty() {
                out.push_str(&format!("# {key} = \"\"\n"));
            } else {
                out.push_str(&format!("{key} = {}\n", cabby_core::toml_config::toml_quote(value)));
            }
        }

        let mut out = String::new();
        out.push_str("# Pusher application ID\n");
        optional(&mut out, "app_id", &self.app_id);
        out.push_str("# Pusher application authentication key\n");
        optional(&mut out, "app_key", &self.app_key);
        out.push_str("# The secret key for Pusher clients\n");
        optional(&mut out, "secret", &self.secret);
        out.push_str("# Port for Pusher HTTP API (0 = use the main server port)\n");
        if self.api_port == 0 {
            out.push_str("# api_port = 0\n");
        } else {
            out.push_str(&format!("api_port = {}\n", self.api_port));
        }
        out.push_str("# Maximum allowed size of the HTTP API request body (in bytes)\n");
        out.push_str(&format!("max_body_size = {}\n", self.max_body_size));
        out.push_str(
            "# Public channels clients may subscribe to: names that start with this prefix (empty = any name) (Cabby only)\n",
        );
        optional(&mut out, "public_channel_prefix", &self.public_channel_prefix);
        out.push_str(
            "# Send the last event of cache channels to new subscribers, from the broker's history (Cabby only)\n",
        );
        out.push_str(&format!("cache_channels = {}\n", self.cache_channels));
        out.push_str("# HTTP or HTTPS webhook destination (empty disables delivery)\n");
        optional(&mut out, "webhook_url", &self.webhook_url);
        out.push_str("# Comma-separated webhook events (default occupancy and membership changes)\n");
        optional(&mut out, "webhook_events", &self.webhook_events);
        out.push_str("# Timeout per webhook attempt in seconds\n");
        out.push_str(&format!("webhook_timeout = {}\n", self.webhook_timeout));
        out.push_str("# Webhook batch window in milliseconds (0 sends immediately)\n");
        out.push_str(&format!("webhook_batch_window = {}\n", self.webhook_batch_window));
        out.push_str("# Maximum queued webhook events\n");
        out.push_str(&format!("webhook_max_queue = {}\n", self.webhook_max_queue));
        out.push_str("# Maximum retries per webhook batch\n");
        out.push_str(&format!("webhook_max_retries = {}\n", self.webhook_max_retries));
        out.push_str("# Webhook requests per second (0 is unlimited)\n");
        out.push_str(&format!("webhook_max_rate = {}\n", self.webhook_max_rate));
        out.push_str("# Allow webhook delivery to private, loopback and link-local addresses\n");
        out.push_str(&format!("webhook_allow_private_ips = {}\n", self.webhook_allow_private_ips));
        out.push_str("# Maximum client event data size in bytes for webhooks\n");
        out.push_str(&format!("webhook_max_client_event_size = {}\n", self.webhook_max_client_event_size));
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`).
    pub fn decode_toml(&mut self, toml: &str) -> Result<(), String> {
        cabby_core::toml_config::decode(self, toml).map_err(|e| e.0)?;
        Ok(())
    }
}

// Untagged upstream fields decode by their Go names (case-insensitively).
cabby_core::toml_section!(Config, "pusher.Config" {
    "app_id" => app_id,
    "app_key" => app_key,
    "secret" => secret,
    "api_port" => api_port,
    "AddCORSHeaders" => add_cors_headers,
    "CORSHosts" => cors_hosts,
    "max_body_size" => max_body_size,
    "public_channel_prefix" => public_channel_prefix,
    "cache_channels" => cache_channels,
    "webhook_url" => webhook_url,
    "webhook_events" => webhook_events,
    "webhook_timeout" => webhook_timeout,
    "webhook_batch_window" => webhook_batch_window,
    "webhook_max_queue" => webhook_max_queue,
    "webhook_max_retries" => webhook_max_retries,
    "webhook_max_rate" => webhook_max_rate,
    "webhook_allow_private_ips" => webhook_allow_private_ips,
    "webhook_max_client_event_size" => webhook_max_client_event_size,

});

// --- Socket IDs (pusher.go) ---

/// A new Pusher socket ID (upstream `GenerateSocketID`): two random 64-bit
/// numbers as `<digits>.<digits>`, so ids generated at the same time differ
/// (D-167). The server always chooses the socket id (D-206).
pub fn generate_socket_id() -> String {
    let mut bytes = [0u8; 16];
    // Socket ids must be unique (D-206), so a failing OS generator is fatal.
    getrandom::fill(&mut bytes).expect("the OS random number generator failed");
    let random = u128::from_ne_bytes(bytes);
    format!("{}.{}", random >> 64, random as u64)
}

// --- Verifier (verifier.go) ---

use bytes::Bytes;
#[cfg(test)]
use cabby_core::utils::hex;
use hmac::{Hmac, KeyInit, Mac};

fn hex_digest<const N: usize>(bytes: &[u8]) -> [u8; N] {
    let mut out = [0; N];
    data_encoding::HEXLOWER.encode_mut(bytes, &mut out);
    out
}

/// HMAC-SHA256 signatures for channel auth and the REST API (upstream `Verifier`).
/// `app_id` is the prefix of channel auth strings (the application key, as the
/// server constructs it); `key` is the HMAC secret.
#[derive(Clone)]
pub struct Verifier {
    app_id: String,
    key: Hmac<sha2::Sha256>,
    enabled: bool,
}

impl std::fmt::Debug for Verifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Verifier")
            .field("app_id", &self.app_id)
            .field("key", &if self.enabled { "***" } else { "" })
            .finish()
    }
}

impl Verifier {
    pub fn new(app_id: &str, key: &str) -> Self {
        Self {
            app_id: app_id.to_owned(),
            key: Hmac::new_from_slice(key.as_bytes()).expect("HMAC accepts any key length"),
            enabled: !key.is_empty(),
        }
    }

    /// `<socket>:<channel>` signed as `<app_id>:<hex hmac>`.
    pub fn verify_channel(&self, socket: &str, channel: &str, signature: &str) -> bool {
        self.verify_string(&format!("{socket}:{channel}"), signature)
    }

    /// `<socket>:<channel>:<channel_data>` signed as `<app_id>:<hex hmac>`.
    pub fn verify_presence_channel(&self, socket: &str, channel: &str, info: &str, signature: &str) -> bool {
        self.verify_string(&format!("{socket}:{channel}:{info}"), signature)
    }

    /// `<socket>::user::<user_info>` signed as `<app_id>:<hex hmac>`.
    pub fn verify_user(&self, socket: &str, user_info: &str, signature: &str) -> bool {
        self.verify_string(&format!("{socket}::user::{user_info}"), signature)
    }

    fn verify_string(&self, input: &str, signature: &str) -> bool {
        if !self.enabled {
            return false;
        }
        let calculated = format!("{}:{}", self.app_id, self.sign(input));
        cabby_core::utils::constant_time_eq(calculated.as_bytes(), signature.as_bytes())
    }

    /// Whether `signature` is the hex HMAC of `input` (REST API requests).
    pub fn verify(&self, input: &str, signature: &str) -> bool {
        self.verify_bytes(input.as_bytes(), signature.as_bytes())
    }

    /// [`Verifier::verify`] for a signed string of bytes that need not be
    /// UTF-8 (the decoded path and query values of a REST request, as Go
    /// reads them).
    pub fn verify_bytes(&self, input: &[u8], signature: &[u8]) -> bool {
        if !self.enabled {
            return false;
        }
        let mut mac = self.key.clone();
        mac.update(input);
        cabby_core::utils::constant_time_eq(&hex_digest::<64>(&mac.finalize().into_bytes()), signature)
    }

    /// The hex HMAC-SHA256 of `input`.
    pub fn sign(&self, input: &str) -> String {
        self.sign_bytes(input.as_bytes())
    }

    /// [`Verifier::sign`] of bytes.
    pub fn sign_bytes(&self, input: &[u8]) -> String {
        let mut mac = self.key.clone();
        mac.update(input);
        data_encoding::HEXLOWER.encode(&mac.finalize().into_bytes())
    }
}

// --- Protocol (encoder.go) ---

/// Encoder identifier (upstream `encoderID`).
pub const ENCODER_ID: &str = "pusher7";

/// Identifier channel for Pusher subscriptions (upstream `ChannelName`).
pub const CHANNEL_NAME: &str = "$pusher";
/// Channel state the executor sets once a private or presence subscription's
/// signature is verified (upstream unexported `verifiedStateField`).
pub const VERIFIED_STATE_FIELD: &str = "pusher_verified";

pub const CONNECTION_ESTABLISHED_TYPE: &str = "pusher:connection_established";
pub const SUBSCRIBE_TYPE: &str = "pusher:subscribe";
pub const SUBSCRIPTION_SUCCEEDED_TYPE: &str = "pusher_internal:subscription_succeeded";
pub const SUBSCRIPTION_ERROR_TYPE: &str = "pusher_internal:subscription_error";
pub const UNSUBSCRIBE_TYPE: &str = "pusher:unsubscribe";
pub const EVENT_TYPE: &str = "pusher:event";
pub const CLIENT_TYPE_PREFIX: &str = "client-";
/// Prefixes of the channels a subscription needs a signature for:
/// `private-` (with `private-encrypted-`) and `presence-`.
pub const AUTHORIZED_CHANNEL_PREFIXES: [&str; 2] = ["private-", "presence-"];

/// Whether subscribing to `channel` needs a signature ([`AUTHORIZED_CHANNEL_PREFIXES`]).
pub fn requires_authorization(channel: &str) -> bool {
    AUTHORIZED_CHANNEL_PREFIXES.iter().any(|p| channel.starts_with(p))
}

/// Prefixes of Pusher cache channels, which send their last event to new
/// subscribers: served with [`Config::cache_channels`] (D-252), refused
/// without (D-204). As in pusher-js, any other name that starts with `cache-`
/// (`cache-private-x`) is a public channel.
pub const CACHE_CHANNEL_PREFIXES: [&str; 4] =
    ["cache-", "private-cache-", "private-encrypted-cache-", "presence-cache-"];

/// Whether `channel` is a cache channel ([`CACHE_CHANNEL_PREFIXES`]).
fn is_cache_channel(channel: &str) -> bool {
    CACHE_CHANNEL_PREFIXES.iter().any(|p| channel.starts_with(p))
}

pub const PING_TYPE: &str = "pusher:ping";
pub const PONG_TYPE: &str = "pusher:pong";
pub const MEMBER_ADDED_TYPE: &str = "pusher_internal:member_added";
pub const MEMBER_REMOVED_TYPE: &str = "pusher_internal:member_removed";
pub const ERROR_TYPE: &str = "pusher:error";

pub const PING_PAYLOAD: &str = "{\"event\":\"pusher:ping\",\"data\":{}}";
pub const PONG_PAYLOAD: &str = "{\"event\":\"pusher:pong\"}";

/// Error codes: 4009 (no reconnect), 4200 (reconnect), 4301 (a client event
/// refused by its rate limit).
pub const ERROR_UNAUTHORIZED: i64 = 4009;
pub const ERROR_GENERIC: i64 = 4200;
pub const ERROR_CLIENT_EVENT_RATE_LIMITED: i64 = 4301;

/// The event a subscription refused by a per-connection limit (D-200) or for
/// a cache channel that is not served (D-204) gets.
pub const SUBSCRIPTION_LIMIT_ERROR_TYPE: &str = "pusher:subscription_error";
/// The HTTP-like status of [`SUBSCRIPTION_LIMIT_ERROR_TYPE`] for a limit.
pub const SUBSCRIPTION_LIMIT_STATUS: u16 = 429;
/// The HTTP-like status of [`SUBSCRIPTION_LIMIT_ERROR_TYPE`] for a cache channel.
pub const CACHE_CHANNEL_STATUS: u16 = 400;

/// Payload of `pusher:subscribe` / `pusher:unsubscribe` (upstream `PusherSubscriptionData`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PusherSubscriptionData {
    pub channel: String,
    pub auth: String,
    pub channel_data: String,
}

/// A `client-*` event (whisper) as decoded (upstream `PusherClientEvent`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PusherClientEvent {
    pub event: String,
    pub channel: String,
    /// Go `interface{}`.
    pub data: Option<serde_json::Value>,
}

/// How the node's `incoming message` record shows Pusher payloads (Go `%+v` of
/// the struct pointer, e.g. `&{Channel:chat Auth: ChannelData:}`).
fn typed_data_log_text(v: &(dyn std::any::Any + Send + Sync)) -> Option<String> {
    use cabby_core::logger::{AnyValue, plus_v};
    let s = |v: &str| AnyValue::Json(Value::String(v.to_owned()));
    let fields = if let Some(d) = v.downcast_ref::<PusherSubscriptionData>() {
        vec![
            ("Channel".to_owned(), s(&d.channel)),
            ("Auth".to_owned(), s(&d.auth)),
            ("ChannelData".to_owned(), s(&d.channel_data)),
        ]
    } else {
        let e = v.downcast_ref::<PusherClientEvent>()?;
        vec![
            ("Event".to_owned(), s(&e.event)),
            ("Channel".to_owned(), s(&e.channel)),
            ("Data".to_owned(), AnyValue::Json(e.data.clone().unwrap_or(Value::Null))),
        ]
    };
    Some(format!("&{}", plus_v(&AnyValue::Struct(fields))))
}

impl PusherClientEvent {
    /// `utils.ToJSON(event)` as a JSON value (what the node whispers).
    fn to_json_value(&self) -> Value {
        let mut m = Map::new();
        m.insert("event".into(), Value::String(self.event.clone()));
        m.insert("channel".into(), Value::String(self.channel.clone()));
        m.insert("data".into(), self.data.clone().unwrap_or(Value::Null));
        Value::Object(m)
    }
}

/// Upstream `PusherMessage`: `data` and `channel` are `omitempty`.
#[derive(Serialize)]
struct PusherMessage<'a, D: Serialize> {
    event: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<D>,
    #[serde(skip_serializing_if = "str::is_empty")]
    channel: &'a str,
}

/// Upstream `PusherErrorData`.
#[derive(Serialize)]
struct PusherErrorData<'a> {
    message: &'a str,
    code: i64,
}

/// The data of a `pusher:subscription_error` (D-200, D-204), as the JSON
/// string Pusher frames carry.
#[derive(Serialize)]
struct PusherSubscriptionErrorData<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    error: &'a str,
    status: u16,
}

impl PusherSubscriptionErrorData<'_> {
    fn to_data(&self) -> String {
        gojson::to_string(self)
    }
}

/// Upstream `PusherConnectionData`.
#[derive(Serialize)]
struct PusherConnectionData<'a> {
    socket_id: &'a str,
    activity_timeout: i64,
}

/// Upstream `PusherPresenceData` (`user_info` is `omitempty`).
#[derive(Serialize)]
struct PusherPresenceData<'a> {
    user_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_info: Option<JsonRef<'a>>,
}

/// A reply's message, or a part of it: a value, or the JSON of a broadcast's
/// data ([`common::BroadcastData`]), which is read and written as text so
/// that its numbers keep theirs.
#[derive(Clone, Copy)]
enum JsonRef<'a> {
    Value(&'a Value),
    /// Canonical JSON ([`canonical`]).
    Text(&'a str),
}

impl<'a> JsonRef<'a> {
    fn of(r: &'a common::Reply) -> Option<Self> {
        match &r.broadcast {
            Some(data) => Some(Self::Text(data.json())),
            None => r.message.as_ref().map(Self::Value),
        }
        .filter(|v| !v.is_null())
    }

    fn is_null(self) -> bool {
        match self {
            Self::Value(v) => v.is_null(),
            Self::Text(t) => t == "null",
        }
    }

    fn is_object(self) -> bool {
        match self {
            Self::Value(v) => v.is_object(),
            Self::Text(t) => t.starts_with('{'),
        }
    }

    /// The member `key` of an object.
    fn get(self, key: &str) -> Option<Self> {
        match self {
            Self::Value(v) => v.as_object()?.get(key).map(Self::Value),
            Self::Text(t) => canonical::member(t, key).map(Self::Text),
        }
    }

    /// The content of a string.
    fn as_str(self) -> Option<Cow<'a, str>> {
        match self {
            Self::Value(v) => v.as_str().map(Cow::Borrowed),
            Self::Text(t) => canonical::string_content(t),
        }
    }
}

impl Serialize for JsonRef<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Value(v) => v.serialize(s),
            Self::Text(t) => canonical::Json(t).serialize(s),
        }
    }
}

fn frame<D: Serialize>(event: &str, data: Option<D>, channel: &str) -> SentFrame {
    SentFrame::text(gojson::to_vec(&PusherMessage { event, data, channel }))
}

fn error_frame(message: &str, code: i64) -> SentFrame {
    frame(ERROR_TYPE, Some(PusherErrorData { message, code }), "")
}

/// What a Pusher client gets for a subscription a per-connection limit
/// refused (D-200): `pusher:subscription_error` on its channel, with status
/// 429. A subscription whose signature did not verify has no channel left
/// ([`Executor`] clears it): none, it gets the rejection it gets with no
/// limit (`pusher:error` 4009).
pub(crate) fn refused_subscription_frame(identifier: &str, error: &str) -> Option<SentFrame> {
    let channel = identifier_to_channel(identifier).ok().filter(|c| !c.is_empty())?;
    let data = PusherSubscriptionErrorData { kind: "LimitReached", error, status: SUBSCRIPTION_LIMIT_STATUS };
    Some(frame(SUBSCRIPTION_LIMIT_ERROR_TYPE, Some(data.to_data()), &channel))
}

/// The transmission refusing a subscription to a cache channel (D-204): the
/// encoder sends it as `pusher:subscription_error` on the channel, with
/// status 400.
fn cache_channel_refusal(identifier: &str) -> String {
    #[derive(Serialize)]
    struct Event<'a> {
        event: &'a str,
        data: String,
    }
    #[derive(Serialize)]
    struct Transmission<'a> {
        identifier: &'a str,
        message: Event<'a>,
    }

    let data = PusherSubscriptionErrorData {
        kind: "UnsupportedChannel",
        error: "cache channels are not supported",
        status: CACHE_CHANNEL_STATUS,
    };
    let message = Event { event: SUBSCRIPTION_LIMIT_ERROR_TYPE, data: data.to_data() };
    gojson::to_string(&Transmission { identifier, message })
}

/// What a Pusher client gets for a client event its rate limit refused
/// (D-200): `pusher:error` with code 4301.
pub(crate) fn refused_client_event_frame(error: &str) -> SentFrame {
    error_frame(error, ERROR_CLIENT_EVENT_RATE_LIMITED)
}

fn encode_error(msg: impl Into<String>) -> EncodeError {
    EncodeError(msg.into())
}

/// The JSON type name Go's decoder reports for a value.
fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// A struct field of `obj` matched as Go's decoder does (exactly, else
/// case-insensitively; the last matching key wins).
fn go_field<'a>(obj: &'a Map<String, Value>, name: &'static str) -> Option<&'a Value> {
    let names = [name];
    let mut found = None;
    for (k, v) in obj {
        if gojson::field_index(k, &names).is_some() {
            found = Some(v);
        }
    }
    found
}

/// Move matching fields out of an owned JSON object in the same order as
/// `go_field`, including case-folded matches and last-key wins.
fn take_fields<const N: usize>(value: Value, ty: &str, names: [&str; N]) -> Result<[Value; N], EncodeError> {
    let mut fields = std::array::from_fn(|_| Value::Null);
    match value {
        Value::Null => {}
        Value::Object(obj) => {
            for (key, val) in obj {
                if let Some(i) = gojson::field_index(&key, &names) {
                    fields[i] = val;
                }
            }
        }
        other => {
            return Err(encode_error(format!(
                "json: cannot unmarshal {} into Go value of type {ty}",
                json_kind(&other)
            )));
        }
    }
    Ok(fields)
}

fn take_string(value: Value, name: &'static str, ty: &str) -> Result<String, EncodeError> {
    match value {
        Value::String(s) => Ok(s),
        other => go_string_value(Some(&other), name, ty),
    }
}

/// A `string` struct field: absent or `null` is `""`, another type an error.
fn go_string_field(obj: &Map<String, Value>, name: &'static str, ty: &str) -> Result<String, EncodeError> {
    go_string_value(go_field(obj, name), name, ty)
}

/// The value of the `string` struct field `name` (see [`go_string_field`]).
fn go_string_value(value: Option<&Value>, name: &'static str, ty: &str) -> Result<String, EncodeError> {
    match value {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(v) => Err(encode_error(format!(
            "json: cannot unmarshal {} into Go struct field {ty}.{name} of type string",
            json_kind(v)
        ))),
    }
}

/// An `interface{}` struct field (numbers as Go `float64`); `null` is `None`.
fn go_interface_field(obj: &Map<String, Value>, name: &'static str) -> Result<Option<Value>, EncodeError> {
    match go_field(obj, name) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            let mut v = v.clone();
            gojson::to_go_interface(&mut v).map_err(encode_error)?;
            Ok(Some(v))
        }
    }
}

/// Decodes a struct: `Ok(None)` for JSON `null`, an error for non-objects.
fn go_struct<'a>(v: &'a Value, ty: &str) -> Result<Option<&'a Map<String, Value>>, EncodeError> {
    match v {
        Value::Null => Ok(None),
        Value::Object(m) => Ok(Some(m)),
        other => Err(encode_error(format!("json: cannot unmarshal {} into Go value of type {ty}", json_kind(other)))),
    }
}

/// Parses JSON with the current thread's nesting limit (Go's on a deep-nesting
/// thread, see [`cabby_core::gojson::deep`]).
fn parse_json(raw: &[u8]) -> Result<Value, EncodeError> {
    let mut de = cabby_core::gojson::deep::deserializer(raw).map_err(encode_error)?;
    let value = serde::Deserialize::deserialize(&mut de).map_err(|e: serde_json::Error| encode_error(e.to_string()))?;
    de.end().map_err(|e| encode_error(e.to_string()))?;
    Ok(value)
}

/// The fields of a `common.Reply` the encoder reads.
#[derive(Debug, Default)]
struct ReplyFields {
    kind: String,
    identifier: String,
    message: Option<Value>,
    reason: String,
    reconnect: bool,
    sid: String,
}

/// [`ReplyFields`] borrowed from a reply.
struct ReplyRef<'a> {
    kind: &'a str,
    identifier: &'a str,
    message: Option<JsonRef<'a>>,
    reason: &'a str,
    reconnect: bool,
    sid: &'a str,
}

impl<'a> ReplyRef<'a> {
    /// The fields the reply's JSON would give ([`ReplyFields::from_object`]:
    /// absent, `null` and empty values read the same).
    fn of(r: &'a common::Reply) -> Self {
        Self {
            kind: &r.kind,
            identifier: &r.identifier,
            message: JsonRef::of(r),
            reason: &r.reason,
            reconnect: r.reconnect,
            sid: &r.sid,
        }
    }
}

impl ReplyFields {
    fn borrow(&self) -> ReplyRef<'_> {
        ReplyRef {
            kind: &self.kind,
            identifier: &self.identifier,
            message: self.message.as_ref().map(JsonRef::Value),
            reason: &self.reason,
            reconnect: self.reconnect,
            sid: &self.sid,
        }
    }

    /// From a reply's JSON (its upstream tags).
    fn from_object(obj: &Map<String, Value>, go_numbers: bool) -> Result<Self, EncodeError> {
        const TY: &str = "common.Reply";
        let message = if go_numbers {
            go_interface_field(obj, "message")?
        } else {
            go_field(obj, "message").filter(|v| !v.is_null()).cloned()
        };
        let reconnect = match go_field(obj, "reconnect") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => *b,
            Some(v) => {
                return Err(encode_error(format!(
                    "json: cannot unmarshal {} into Go struct field {TY}.reconnect of type bool",
                    json_kind(v)
                )));
            }
        };
        Ok(ReplyFields {
            kind: go_string_field(obj, "type", TY)?,
            identifier: go_string_field(obj, "identifier", TY)?,
            message,
            reason: go_string_field(obj, "reason", TY)?,
            reconnect,
            sid: go_string_field(obj, "sid", TY)?,
        })
    }
}

/// The stream of a `$pusher` identifier (upstream `identifierToChannel`).
fn identifier_to_channel(id: &str) -> Result<String, EncodeError> {
    // The form `channel_to_identifier` writes, with nothing to unescape.
    if let Some(stream) = id.strip_prefix(IDENTIFIER_PREFIX).and_then(|rest| rest.strip_suffix("\"}"))
        && stream.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\')
    {
        return Ok(stream.to_owned());
    }
    let [channel, stream] =
        gojson::decode_string_fields(id, "struct { Channel string; Stream string }", &["channel", "stream"])
            .map_err(encode_error)?;
    if channel != CHANNEL_NAME {
        return Err(encode_error(format!("invalid channel name: {channel}")));
    }
    Ok(stream)
}

/// How a `$pusher` identifier starts ([`channel_to_identifier`]).
const IDENTIFIER_PREFIX: &str = "{\"channel\":\"$pusher\",\"stream\":\"";

/// The `$pusher` identifier of a Pusher channel (upstream `channelToIdentifier`).
pub fn channel_to_identifier(channel: &str) -> String {
    #[derive(Serialize)]
    struct Identifier<'a> {
        channel: &'a str,
        stream: &'a str,
    }
    gojson::to_string(&Identifier { channel: CHANNEL_NAME, stream: channel })
}

/// Whether `id` is an identifier [`channel_to_identifier`] writes, for any channel.
pub(crate) fn is_pusher_identifier(id: &str) -> bool {
    id.starts_with(IDENTIFIER_PREFIX)
}

/// Per-stream matcher for the exact identifier emitted by `channel_to_identifier`.
/// Built once per stream so subscribers on escaped names do not re-encode JSON.
enum PusherIdentifierMatcher {
    Unescaped(String),
    Escaped(String),
}

impl PusherIdentifierMatcher {
    fn new(stream: &str) -> Self {
        if stream.chars().any(|c| matches!(c, '\0'..='\x1f' | '"' | '\\' | '<' | '>' | '&' | '\u{2028}' | '\u{2029}')) {
            Self::Escaped(channel_to_identifier(stream))
        } else {
            Self::Unescaped(stream.to_owned())
        }
    }

    fn matches(&self, id: &str) -> bool {
        match self {
            Self::Unescaped(stream) => id
                .strip_prefix(IDENTIFIER_PREFIX)
                .and_then(|rest| rest.strip_suffix("\"}"))
                .is_some_and(|n| n == stream),
            Self::Escaped(expected) => id == expected,
        }
    }
}

#[cfg(test)]
fn is_pusher_channel_identifier(stream: &str, id: &str) -> bool {
    PusherIdentifierMatcher::new(stream).matches(id)
}

/// Pusher protocol encoder (upstream `pusher.Encoder`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Encoder {
    /// Seconds advertised in `pusher:connection_established`.
    pub activity_timeout: i64,
}

impl Encoder {
    /// Upstream `NewEncoder()` (activity timeout 30).
    pub fn new() -> Self {
        Self { activity_timeout: 30 }
    }

    /// Upstream `Encode`: `Ok(None)` is upstream's nil frame (a broadcast without
    /// an event name, which Pusher clients cannot receive).
    pub fn encode_message(&self, msg: &dyn EncodedMessageJson) -> Result<Option<SentFrame>, EncodeError> {
        let mtype = msg.get_type();

        if mtype == common::PING_TYPE {
            return Ok(Some(SentFrame::text(PING_PAYLOAD.as_bytes().to_vec())));
        }
        if mtype == common::PONG_TYPE {
            return Ok(Some(SentFrame::text(PONG_PAYLOAD.as_bytes().to_vec())));
        }

        // The common messages are read in place; others through their JSON.
        if let Some(r) = msg.as_reply() {
            return self.encode_reply(&mtype, &ReplyRef::of(r));
        }
        if let Some(d) = msg.as_disconnect() {
            let r = ReplyRef {
                kind: &d.kind,
                identifier: "",
                message: None,
                reason: &d.reason,
                reconnect: d.reconnect,
                sid: "",
            };
            return self.encode_reply(&mtype, &r);
        }
        let value = msg.to_json_value();
        let obj = value.as_object().ok_or_else(|| encode_error(format!("unknown message type: {value}")))?;
        let reply = ReplyFields::from_object(obj, false)?;
        self.encode_reply(&mtype, &reply.borrow())
    }

    /// Upstream `EncodeTransmission`: the raw reply decoded as `common.Reply`.
    pub fn encode_raw_transmission(&self, raw: &str) -> Result<Option<SentFrame>, EncodeError> {
        if let Some(result) = presence_frame(raw) {
            return result.map(Some);
        }
        let value = parse_json(raw.as_bytes())?;
        let reply = match go_struct(&value, "common.Reply")? {
            Some(obj) => ReplyFields::from_object(obj, true)?,
            None => ReplyFields::default(),
        };
        self.encode_reply(&reply.kind, &reply.borrow())
    }

    fn encode_reply(&self, mtype: &str, r: &ReplyRef<'_>) -> Result<Option<SentFrame>, EncodeError> {
        // Transmissions reach this through their `type`, as upstream's `Encode(&msg)`.
        if mtype == common::PING_TYPE {
            return Ok(Some(SentFrame::text(PING_PAYLOAD.as_bytes().to_vec())));
        }
        if mtype == common::PONG_TYPE {
            return Ok(Some(SentFrame::text(PONG_PAYLOAD.as_bytes().to_vec())));
        }

        if mtype == common::DISCONNECT_TYPE {
            let code = if r.reconnect { ERROR_GENERIC } else { ERROR_UNAUTHORIZED };
            return Ok(Some(error_frame(r.reason, code)));
        }

        if r.kind == common::CONFIRMED_TYPE {
            let channel = identifier_to_channel(r.identifier)?;
            let empty = Value::String("{}".into());
            let data = r.message.unwrap_or(JsonRef::Value(&empty));
            return Ok(Some(frame(SUBSCRIPTION_SUCCEEDED_TYPE, Some(data), &channel)));
        }

        if r.kind == common::REJECTED_TYPE {
            return Ok(Some(error_frame("rejected", ERROR_UNAUTHORIZED)));
        }

        if r.kind == common::WELCOME_TYPE {
            let data =
                gojson::to_string(&PusherConnectionData { socket_id: r.sid, activity_timeout: self.activity_timeout });
            return Ok(Some(frame(CONNECTION_ESTABLISHED_TYPE, Some(data), "")));
        }

        if r.kind == common::PRESENCE_TYPE {
            // The event must be an object with a string id and a join or leave
            // type, as in AnyCable 1.6.23; the texts are Go's `%v (%T)`.
            let Some(event) = r.message.filter(|m| m.is_object()) else {
                let message = go_value_or_nil(r.message);
                return Err(encode_error(format!("failed to encode presence event: {message}")));
            };
            let invalid = |what: &str, v: Option<JsonRef<'_>>| {
                encode_error(format!("invalid presence event {what}: {} ({})", go_value_or_nil(v), go_type_name(v)))
            };
            let id = event.get("id");
            let Some(user_id) = id.and_then(JsonRef::as_str) else { return Err(invalid("id", id)) };

            let mut data = PusherPresenceData { user_id: &user_id, user_info: None };
            let kind = event.get("type");
            let pusher_event = match kind.and_then(JsonRef::as_str).as_deref() {
                Some(common::PRESENCE_JOIN_TYPE) => {
                    data.user_info = event.get("info").filter(|v| !v.is_null());
                    MEMBER_ADDED_TYPE
                }
                Some(common::PRESENCE_LEAVE_TYPE) => MEMBER_REMOVED_TYPE,
                _ => return Err(invalid("type", kind)),
            };

            let channel = identifier_to_channel(r.identifier)?;
            return Ok(Some(frame(pusher_event, Some(gojson::to_string(&data)), &channel)));
        }

        let channel = identifier_to_channel(r.identifier)?;

        let mut event_name = Cow::Borrowed("");
        let mut event_data = r.message;

        if let Some(message) = r.message.filter(|m| m.is_object()) {
            if let Some(event) = message.get("event").and_then(JsonRef::as_str) {
                event_name = event;
            }
            if let Some(data) = message.get("data") {
                event_data = Some(data);
            }
        }

        if event_name.is_empty() {
            return Ok(None);
        }

        Ok(Some(frame(&event_name, event_data.filter(|v| !v.is_null()), &channel)))
    }

    /// Upstream `Decode`. `Message::data` is a typed `PusherSubscriptionData`
    /// (subscribe and unsubscribe), `PusherClientEvent` (client events) or
    /// `PusherSigninData` (sign-ins).
    pub fn decode_message(&self, raw: &[u8]) -> Result<Message, EncodeError> {
        const TY: &str = "pusher.PusherMessage";

        static LOG_FORMATTER: std::sync::Once = std::sync::Once::new();
        LOG_FORMATTER.call_once(|| cabby_core::common::register_typed_data_formatter(typed_data_log_text));

        let [event, channel, mut data] = take_fields(parse_json(raw)?, TY, ["event", "channel", "data"])?;
        let event = take_string(event, "event", TY)?;

        // Never a decode error, after which the client would wait for an
        // answer: a malformed sign-in is refused (D-251).
        if event == SIGNIN_TYPE {
            return Ok(PusherSigninData::message(&channel, data));
        }

        let channel = take_string(channel, "channel", TY)?;
        gojson::to_go_interface(&mut data).map_err(encode_error)?;

        let mut msg = Message::default();

        if event == SUBSCRIBE_TYPE || event == UNSUBSCRIBE_TYPE {
            const SUB: &str = "pusher.PusherSubscriptionData";
            // A message without data is a decode error (D-029).
            if data.is_null() {
                return Err(encode_error("missing subscription data"));
            }
            let [channel, auth, channel_data] = take_fields(data, SUB, ["channel", "auth", "channel_data"])?;
            let sub = PusherSubscriptionData {
                channel: take_string(channel, "channel", SUB)?,
                auth: take_string(auth, "auth", SUB)?,
                channel_data: take_string(channel_data, "channel_data", SUB)?,
            };
            msg.identifier = channel_to_identifier(&sub.channel);
            msg.command = if event == SUBSCRIBE_TYPE { "subscribe" } else { "unsubscribe" }.to_owned();
            msg.data = Some(MessageData::Typed(Arc::new(sub)));
            return Ok(msg);
        }

        if event.starts_with(CLIENT_TYPE_PREFIX) {
            let client = PusherClientEvent { event, channel, data: (!data.is_null()).then_some(data) };
            msg.identifier = channel_to_identifier(&client.channel);
            msg.command = "whisper".to_owned();
            msg.data = Some(MessageData::Typed(Arc::new(client)));
            return Ok(msg);
        }

        if event == PING_TYPE {
            msg.command = "ping".to_owned();
        }

        if event == PONG_TYPE {
            msg.command = "pong".to_owned();
        }

        if msg.command.is_empty() {
            return Err(encode_error(format!("unsupported event: {event}")));
        }

        Ok(msg)
    }
}

/// Upstream's nil frame (no error) has no equivalent in the canonical encoder
/// interface: it becomes an error, which sessions skip silently, as they skip
/// nil frames upstream.
fn no_frame() -> EncodeError {
    encode_error("encoding failed")
}

impl NodeEncoder for Encoder {
    fn id(&self) -> String {
        ENCODER_ID.to_owned()
    }

    #[inline]
    fn id_str(&self) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Borrowed(ENCODER_ID)
    }

    fn encode(&self, msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        self.encode_message(msg)?.ok_or_else(no_frame)
    }

    fn encode_transmission(&self, msg: &str) -> Result<SentFrame, EncodeError> {
        self.encode_raw_transmission(msg)?.ok_or_else(no_frame)
    }

    fn decode(&self, payload: &[u8]) -> Result<Message, EncodeError> {
        self.decode_message(payload)
    }
}

// --- Controller (controller.go) ---

/// Upstream `PresenceInfo` (the Pusher presence payload, struct field order).
#[derive(Serialize)]
struct PusherPresenceInfo<'a> {
    count: usize,
    ids: Vec<&'a str>,
    hash: BTreeMap<&'a str, Option<&'a Value>>,
}

#[derive(Serialize)]
struct PresenceConfirmation<'a> {
    presence: PusherPresenceInfo<'a>,
}

/// Append the presence object to a confirmation as a JSON string, without
/// allocating or serializing an intermediate message. The inner Go formatter
/// already escapes control characters, HTML and Unicode line separators.
fn with_presence(mut confirmation: String, presence: &PresenceConfirmation<'_>) -> String {
    struct Quoted<'a>(&'a mut Vec<u8>);
    impl std::io::Write for Quoted<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let mut start = 0;
            for (i, &b) in bytes.iter().enumerate() {
                if matches!(b, b'"' | b'\\') {
                    self.0.extend_from_slice(&bytes[start..i]);
                    self.0.push(b'\\');
                    start = i;
                }
            }
            self.0.extend_from_slice(&bytes[start..]);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    confirmation.pop(); // closing brace
    let mut out = confirmation.into_bytes();
    out.extend_from_slice(br#","message":""#);
    let mut ser = serde_json::Serializer::with_formatter(Quoted(&mut out), gojson::GoFormatter);
    presence.serialize(&mut ser).expect("serialize presence");
    out.extend_from_slice(br#""}"#);
    String::from_utf8(out).expect("Go JSON is UTF-8")
}

/// A presence confirmation carries JSON *as a string*. Copy the already
/// escaped string directly into the Pusher envelope. Other transmissions,
/// including equivalent but non-canonical escapes, use the general decoder.
fn presence_frame(raw: &str) -> Option<Result<SentFrame, EncodeError>> {
    if !raw.starts_with(r#"{"type":"confirm_subscription","#) {
        return None;
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Confirmation<'a> {
        #[serde(rename = "type")]
        kind: &'a str,
        identifier: String,
        #[serde(borrow)]
        message: &'a serde_json::value::RawValue,
    }
    let c: Confirmation<'_> = serde_json::from_str(raw).ok()?;
    let data = c.message.get();
    if c.kind != common::CONFIRMED_TYPE || !data.starts_with(r#""{\"presence\":"#) {
        return None;
    }
    // The inner Go JSON already escaped controls, HTML, U+2028 and U+2029.
    // Only quotes and backslashes can need escaping in the outer string.
    let mut bytes = data.bytes();
    while let Some(b) = bytes.next() {
        match b {
            b'\\' if !matches!(bytes.next(), Some(b'\\' | b'"')) => return None,
            b'<' | b'>' | b'&' | 0xe2 => return None,
            _ => {}
        }
    }
    Some(
        identifier_to_channel(&c.identifier)
            .map(|channel| frame(SUBSCRIPTION_SUCCEEDED_TYPE, Some(c.message), &channel)),
    )
}

/// Go's `%v` of a decoded JSON value in an `interface{}` (`<nil>` when missing).
fn go_value_or_nil(v: Option<JsonRef<'_>>) -> String {
    match v {
        None => "<nil>".to_owned(),
        Some(JsonRef::Value(v)) => crate::node::go_value_text(v),
        Some(JsonRef::Text(t)) => go_text(t),
    }
}

/// [`crate::node::go_value_text`] of canonical JSON: each number is the text
/// it is written with (a `json.Number`).
fn go_text(json: &str) -> String {
    match json.as_bytes().first() {
        Some(b'"') => canonical::string_content(json).map_or_else(|| json.to_owned(), Cow::into_owned),
        Some(b'[') => format!("[{}]", canonical::elements(json).map(go_text).collect::<Vec<_>>().join(" ")),
        Some(b'{') => {
            let parts: Vec<String> = canonical::members(json).map(|(k, v)| format!("{k}:{}", go_text(v))).collect();
            format!("map[{}]", parts.join(" "))
        }
        Some(b'n') => "<nil>".to_owned(),
        _ => json.to_owned(),
    }
}

/// Go's `%T` of a decoded JSON value in an `interface{}`; numbers are
/// `json.Number` (broadcast data is decoded with `UseNumber`).
fn go_type_name(v: Option<JsonRef<'_>>) -> &'static str {
    match v {
        None => "<nil>",
        Some(JsonRef::Value(v)) => match v {
            Value::Null => "<nil>",
            Value::Bool(_) => "bool",
            Value::Number(_) => "json.Number",
            Value::String(_) => "string",
            Value::Array(_) => "[]interface {}",
            Value::Object(_) => "map[string]interface {}",
        },
        Some(JsonRef::Text(t)) => match t.as_bytes().first() {
            None | Some(b'n') => "<nil>",
            Some(b't' | b'f') => "bool",
            Some(b'"') => "string",
            Some(b'[') => "[]interface {}",
            Some(b'{') => "map[string]interface {}",
            _ => "json.Number",
        },
    }
}

/// Upstream `UserPresence`, decoded from the subscription's `channel_data`;
/// it must have a user id (`null` decodes to an empty one), as in AnyCable 1.6.23.
pub(crate) fn decode_user_presence(raw: &str) -> Result<PresenceEvent, ControllerError> {
    const TY: &str = "pusher.UserPresence";
    let decorate = |e: EncodeError| ControllerError::new(format!("failed to unmarshal presence data, cause: {}", e.0));

    let value = parse_json(raw.as_bytes()).map_err(decorate)?;
    let [id, mut info] = take_fields(value, TY, ["user_id", "user_info"]).map_err(decorate)?;
    let id = presence_user_id(raw, id, TY).map_err(decorate)?;
    gojson::to_go_interface(&mut info).map_err(encode_error).map_err(decorate)?;
    let info = (!info.is_null()).then_some(info);
    if id.is_empty() {
        return Err(ControllerError::new("presence data must contain user_id"));
    }
    Ok(PresenceEvent { kind: common::PRESENCE_JOIN_TYPE.to_owned(), id, info })
}

/// The `user_id` of presence data: a string, or a JSON number as the text it
/// is written with, so that `10` and `"10"` are one user and `1.50` is the
/// user `"1.50"` (D-198). The text is read from `raw`, the data as it was
/// sent; an exponent is written `e` with its sign (`1E3` is `1e+3`).
fn presence_user_id(raw: &str, value: Value, ty: &str) -> Result<String, EncodeError> {
    match value {
        Value::Number(n) => Ok(go_field_text(raw, "user_id")
            .and_then(|text| canonical::encode(text.get()))
            .unwrap_or_else(|| n.to_string())),
        other => take_string(other, "user_id", ty),
    }
}

/// The text the struct field `name` of the JSON object `raw` is written
/// with: that of the member [`go_field`] takes.
fn go_field_text<'a>(raw: &'a str, name: &'static str) -> Option<&'a RawValue> {
    // Sorted, a repeated key keeping its last value, as the object's map is.
    let members: BTreeMap<String, &RawValue> = serde_json::from_str(raw).ok()?;
    members.into_iter().filter(|(key, _)| gojson::field_index(key, &[name]).is_some()).map(|(_, text)| text).next_back()
}

fn error_outcome(message: String) -> Outcome<CommandResult> {
    Outcome {
        result: Some(CommandResult { status: Status::Error, ..Default::default() }),
        error: Some(ControllerError::new(message)),
    }
}

/// Terminates `$pusher` subscriptions: public, `private-` and `presence-` channels
/// (upstream `pusher.Controller`). Authorization happens in [`Executor`].
pub struct Controller {
    broker: Option<Arc<dyn Broker>>,
    conf: Config,
}

impl Controller {
    pub fn new(broker: Option<Arc<dyn Broker>>, conf: Config) -> Self {
        Self { broker, conf }
    }
}

/// Logs a refused Pusher subscription at debug level, in the session's context.
fn log_authorization_failed(sid: &str, err: &str) {
    let session_log = cabby_core::logger::Logger::default().with("context", "node").with("sid", sid);
    cabby_core::log_debug!(session_log, "pusher authorization failed", "err" => err);
}

impl NodeController for Controller {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }

    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }

    fn authenticate(&self, _sid: &str, _env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        Outcome { result: None, error: None }
    }

    fn subscribe(&self, sid: &str, env: Option<&SessionEnv>, _ids: &str, identifier: &str) -> Outcome<CommandResult> {
        let rejection = || CommandResult {
            status: Status::Failure,
            transmissions: vec![common::rejection_message(identifier)],
            ..Default::default()
        };

        let stream = match gojson::decode_string_fields(identifier, "pusher.SubscribeRequest", &["channel", "stream"]) {
            Ok([_channel, stream]) => stream,
            Err(e) => {
                return Outcome {
                    result: Some(rejection()),
                    error: Some(ControllerError::new(format!("invalid identifier, cause: {e}"))),
                };
            }
        };

        if stream.is_empty() {
            return Outcome { result: Some(rejection()), error: None };
        }

        // The executor answers for the channel of the user signed in (D-251).
        if users::is_reserved_stream(&stream) {
            log_authorization_failed(sid, &format!("channel {stream:?} is for the user signed in"));
            return Outcome { result: Some(rejection()), error: None };
        }

        if !self.conf.cache_channels && is_cache_channel(&stream) {
            log_authorization_failed(sid, &format!("cache channel {stream:?} is not supported"));
            let refusal = CommandResult {
                status: Status::Failure,
                transmissions: vec![cache_channel_refusal(identifier)],
                ..Default::default()
            };
            return Outcome { result: Some(refusal), error: None };
        }

        // With a public channel prefix, other public names are refused (D-168).
        let prefix = &self.conf.public_channel_prefix;
        if !requires_authorization(&stream) && !stream.starts_with(prefix.as_str()) {
            log_authorization_failed(sid, &format!("public channel {stream:?} does not start with {prefix:?}"));
            return Outcome { result: Some(rejection()), error: None };
        }

        // The executor verified the signature of a private or presence channel
        // (AnyCable 1.6.23).
        let channel_state = env.and_then(|e| e.channel_states.as_ref()?.get(identifier));
        if requires_authorization(&stream)
            && channel_state.and_then(|state| state.get(VERIFIED_STATE_FIELD)).map(String::as_str) != Some("1")
        {
            return Outcome { result: Some(rejection()), error: None };
        }

        let mut state: Option<StringMap> = None;
        let mut presence_event = None;
        let mut confirmation = common::confirmation_message(identifier);

        if requires_authorization(&stream) {
            state.get_or_insert_with(StringMap::new).insert(common::WHISPER_STREAM_STATE.to_owned(), stream.clone());
        }

        if stream.starts_with("presence-") {
            state.get_or_insert_with(StringMap::new).insert(common::PRESENCE_STREAM_STATE.to_owned(), stream.clone());

            // The join event comes from the channel state set by the executor.
            let presence_data =
                channel_state.and_then(|state| state.get("channel_data")).map(String::as_str).unwrap_or_default();
            if !presence_data.is_empty() {
                match decode_user_presence(presence_data) {
                    Ok(event) => presence_event = Some(event),
                    Err(e) => return error_outcome(e.message),
                }
            }

            if let Some(broker) = &self.broker {
                let info = match broker.presence_info(&stream, None) {
                    Ok(info) => info,
                    Err(e) => return error_outcome(format!("failed to load presence info, cause: {}", e.message)),
                };

                let mut pusher_info =
                    PusherPresenceInfo { count: info.total, ids: vec![""; info.total], hash: Default::default() };
                for (i, r) in info.records.iter().enumerate() {
                    // Records beyond the total are appended.
                    match pusher_info.ids.get_mut(i) {
                        Some(slot) => *slot = &r.id,
                        None => pusher_info.ids.push(&r.id),
                    }
                    pusher_info.hash.insert(&r.id, r.info.as_ref());
                }

                // Add the current presence if missing
                if let Some(event) = &presence_event
                    && !pusher_info.hash.contains_key(event.id.as_str())
                {
                    pusher_info.ids.push(&event.id);
                    pusher_info.hash.insert(&event.id, event.info.as_ref());
                    pusher_info.count += 1;
                }

                confirmation = with_presence(confirmation, &PresenceConfirmation { presence: pusher_info });
            }
        }

        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                transmissions: vec![confirmation],
                streams: vec![stream],
                disconnect_interest: -1,
                istate: state,
                presence: presence_event,
                ..Default::default()
            }),
            error: None,
        }
    }

    fn unsubscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome {
            result: Some(CommandResult { status: Status::Success, stop_all_streams: true, ..Default::default() }),
            error: None,
        }
    }

    fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: None }
    }

    fn disconnect(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &[String]) -> Result<(), ControllerError> {
        Ok(())
    }
}

// --- Executor (executor.go) ---

/// Verifies the signatures of sign-ins and of `private-`/`presence-` subscriptions before
/// passing commands to the application executor (upstream `pusher.Executor`).
pub struct Executor {
    app: Arc<dyn NodeExecutor>,
    verifier: Verifier,
    /// Cache channels are served (D-252).
    cache_channels: bool,
}

impl Executor {
    pub fn new(app: Arc<dyn NodeExecutor>, verifier: Verifier) -> Self {
        Self { app, verifier, cache_channels: false }
    }

    /// Whether the node serves cache channels (D-252).
    fn cache_channels(self, cache_channels: bool) -> Self {
        Self { cache_channels, ..self }
    }

    /// Checks the signature of a `private-`/`presence-` subscription and
    /// returns the channel state it gives the subscription (none for a public
    /// channel).
    fn verify_private_channel(&self, s: &Session, msg: &Message) -> Result<Option<StringMap>, String> {
        let channel = identifier_to_channel(&msg.identifier).map_err(|e| e.0)?;

        // Cache channels that are not served are refused by the controller,
        // signed or not (D-204); served ones need their signature (D-252).
        if !requires_authorization(&channel) || (!self.cache_channels && is_cache_channel(&channel)) {
            return Ok(None);
        }

        let data = msg
            .data
            .as_ref()
            .and_then(|d| d.downcast_ref::<PusherSubscriptionData>())
            .ok_or_else(|| "missing auth data".to_owned())?;

        let sid = s.get_id();
        let presence = channel.starts_with("presence-");
        // Without `channel_data`, a client signed in joins as its user, and
        // the signature covers the channel only (D-251).
        let member = (presence && data.channel_data.is_empty()).then(|| s.presence_member()).flatten();
        let verified = if presence && member.is_none() {
            self.verifier.verify_presence_channel(&sid, &channel, &data.channel_data, &data.auth)
        } else {
            self.verifier.verify_channel(&sid, &channel, &data.auth)
        };

        if !verified {
            return Err("invalid signature".to_owned());
        }

        let mut state = StringMap::from([(VERIFIED_STATE_FIELD.to_owned(), "1".to_owned())]);
        if presence {
            // The controller triggers the presence join event from this state
            // (there is no other way to pass the original Pusher payload through).
            state.insert("channel_data".to_owned(), member.unwrap_or_else(|| data.channel_data.clone()));
        }
        Ok(Some(state))
    }
}

impl NodeExecutor for Executor {
    fn is_inline(&self, msg: &Message) -> bool {
        msg.command != "subscribe" && msg.data.is_none() && self.app.is_inline(msg)
    }

    fn handle_command(&self, session: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        if let Some(signin) = msg.data.as_ref().and_then(|d| d.downcast_ref::<PusherSigninData>()) {
            return users::sign_in(self.app.as_ref(), &self.verifier, session, signin);
        }

        if msg.command == "subscribe" {
            if let Some(confirm) = users::own_channel(session, &msg.identifier) {
                return self.app.handle_command(session, &confirm);
            }

            let mut subscribe =
                Message { command: msg.command.clone(), identifier: msg.identifier.clone(), ..Default::default() };

            match self.verify_private_channel(session, msg) {
                // A duplicate leaves the state of the subscription held: the
                // node refuses it.
                Ok(Some(state)) if !session.subscriptions().has_channel(&msg.identifier) => {
                    session.update_env(&mut |env| env.merge_channel_state(&msg.identifier, &state));
                }
                Ok(_) => {}
                Err(err) => {
                    // Upstream logs through the session logger (`context=node sid=...`).
                    log_authorization_failed(&session.get_id(), &err);
                    subscribe.identifier = channel_to_identifier("");
                }
            }

            let res = self.app.handle_command(session, &subscribe);
            // The channel state set above is for the subscription: a
            // subscribe that failed or was rejected leaves none.
            if !session.subscriptions().has_channel(&msg.identifier) {
                session.update_env(&mut |env| env.remove_channel_state(&msg.identifier));
            }
            return res;
        }

        // The node whispers the message data as JSON: pass the client event as its
        // JSON value (upstream marshals the `*PusherClientEvent` there).
        if let Some(event) = msg.data.as_ref().and_then(|d| d.downcast_ref::<PusherClientEvent>()) {
            let whisper = Message { data: Some(MessageData::Json(event.to_json_value())), ..msg.clone() };
            return self.app.handle_command(session, &whisper);
        }

        self.app.handle_command(session, msg)
    }

    fn disconnect(&self, session: &Arc<Session>) -> Result<(), NodeError> {
        self.app.disconnect(session)
    }

    fn clock(&self) -> Option<Arc<dyn crate::node::Clock>> {
        self.app.clock()
    }

    fn admits_deep_message(&self, session: &Arc<Session>) -> bool {
        self.app.admits_deep_message(session)
    }

    fn remote_disconnect_of(&self, session: &Session, reconnect: bool) -> Option<bool> {
        self.app.remote_disconnect_of(session, reconnect)
    }
}

// --- WebSocket endpoint (cli.Runner.pusherWebsocketHandler) ---

/// Sets up a Pusher session on an upgraded connection (upstream
/// `pusherWebsocketHandler`'s session callback): the Pusher encoder and executor,
/// the write timeout and pending size limit of `ws_config` (as for Action Cable
/// sessions), no server pings (Pusher clients ping), presence keepalives every
/// half `presence_ttl` seconds, a generated socket ID (D-206), an immediate
/// `Authenticated` with `{"sid":"<socket id>"}` and the
/// `pusher:connection_established` welcome.
pub fn session_handler(
    node: Arc<Node>,
    conf: &Config,
    ws_config: &ws::Config,
    presence_ttl: i64,
) -> ws::SessionHandler {
    if conf.cache_channels {
        node.serve_pusher_cache_channels();
    }
    let executor: Arc<dyn NodeExecutor> = Arc::new(
        Executor::new(node.weak() as Arc<dyn NodeExecutor>, Verifier::new(&conf.app_key, &conf.secret))
            .cache_channels(conf.cache_channels),
    );
    let presence_interval = Duration::from_millis(u64::try_from(presence_ttl.saturating_mul(500)).unwrap_or(0));
    let ws_config = ws_config.clone();
    static ENCODER: std::sync::LazyLock<Arc<Encoder>> = std::sync::LazyLock::new(|| Arc::new(Encoder::new()));

    Arc::new(move |conn: ws::WsConnection, info: server::RequestInfo, callback: ws::SessionCallback| {
        let mut opts = vec![
            SessionOption::Encoder(ENCODER.clone()),
            SessionOption::Executor(executor.clone()),
            // Pusher uses client-to-server pings
            SessionOption::PingInterval(Duration::ZERO),
            // Enable presence timers
            SessionOption::KeepaliveIntervals { sessions_ttl: Duration::ZERO, presence_ttl: presence_interval },
        ];
        opts.extend(ws_config.session_options());
        opts.extend(info.request_id_option());

        // The socket id is the server's, whatever the request carries (D-206).
        let socket_id = generate_socket_id();
        let callback = ws::session_callback(&socket_id, &info.request_id, callback);
        let session = Session::new(&node, Arc::new(conn.clone()), &info.url, info.headers, &socket_id, opts);

        let sid = session.get_id();
        node.authenticated(&session, &format!(r#"{{"sid":"{sid}"}}"#));

        session.mark_disconnectable(false);
        // Pusher sessions may use `$pusher`, and get Pusher answers when a
        // per-connection limit refuses a command.
        session.mark_pusher();

        session.send(&Reply { kind: common::WELCOME_TYPE.to_owned(), sid, ..Default::default() });

        // Served like Action Cable sessions: the connection pushes messages to the
        // session's reader, so an idle Pusher session holds no thread.
        conn.set_inbound_handler(Arc::new(session.reader(callback)));
        Ok(())
    })
}

/// The Pusher WebSocket endpoint: mount it at [`Config::websocket_path`]
/// (upstream `ws.WebsocketHandler(nil, extractor, &c.WS, ...)` with
/// [`session_handler`]). `request_id_as_session_id` does not apply: a valid
/// `X-Request-ID` is logged as the session's request id, and the socket id
/// is generated (D-206).
pub fn websocket_handler(
    node: Arc<Node>,
    conf: &Config,
    ws_config: &ws::Config,
    extractor: Option<SharedHeadersExtractor>,
    presence_ttl: i64,
) -> WebsocketHandler {
    let ws_config = &ws::Config { request_id_as_session_id: false, ..ws_config.clone() };
    let metrics = node.instrumenter();
    ws::websocket_handler(
        Vec::new(),
        extractor,
        ws_config,
        metrics,
        session_handler(node, conf, ws_config, presence_ttl),
    )
}

// --- REST API (http.go) ---

/// The maximum allowed difference between `auth_timestamp` and the server time,
/// in seconds (upstream `authTimestampGracePeriod`).
const AUTH_TIMESTAMP_GRACE_PERIOD: i64 = 600;

/// The `auth_version` Pusher defines (D-205).
const AUTH_VERSION: &str = "1.0";

/// The decoded key and value pairs of a REST query, as bytes, which need
/// not be UTF-8; `None` when a pair has a `;` or an invalid escape, since
/// every pair is signed (D-205).
#[cfg(test)]
fn query_pairs(query: &str) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    match cabby_core::gourl::parse_query(query) {
        (pairs, None) => Some(pairs),
        (_, Some(_)) => None,
    }
}

// Borrow the usual unescaped parameters. The signed representation uses
// decoded bytes, even for values that aren't UTF-8.
type Pair<'a> = (Cow<'a, [u8]>, Cow<'a, [u8]>);

fn query_bytes(raw: &str) -> Result<Cow<'_, [u8]>, u16> {
    if raw.contains(['%', '+']) {
        cabby_core::gourl::query_unescape(raw).map(Cow::Owned).map_err(|_| {
            log(Level::Debug, "invalid query", &[]);
            401
        })
    } else {
        Ok(Cow::Borrowed(raw.as_bytes()))
    }
}

// D-246 applies to the parameters interpreted by this particular endpoint.
// Unknown keys may repeat and must retain their relative order in the MAC.
fn signed_pairs<'a>(query: &'a str, endpoint: &Endpoint) -> Result<Vec<Pair<'a>>, u16> {
    let mut params = Vec::with_capacity(8);
    for item in query.split('&').filter(|s| !s.is_empty()) {
        if item.contains(';') {
            log(Level::Debug, "invalid query", &[]);
            return Err(401);
        }
        let (key, value) = item.split_once('=').unwrap_or((item, ""));
        let mut key = query_bytes(key)?;
        if key.iter().any(u8::is_ascii_uppercase) {
            key.to_mut().make_ascii_lowercase();
            if recognized(&key, endpoint) {
                log(
                    Level::Debug,
                    "invalid or duplicate query parameter",
                    &[Attr::new("param", LogValue::String(text(&key)))],
                );
                return Err(401);
            }
        }
        params.push((key, query_bytes(value)?));
    }
    params.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(params)
}

fn recognized(key: &[u8], endpoint: &Endpoint) -> bool {
    match key {
        b"auth_key" | b"auth_timestamp" | b"auth_version" | b"auth_signature" | b"body_md5" => true,
        b"info" => matches!(endpoint, Endpoint::Channels | Endpoint::Channel(_)),
        b"filter_by_prefix" => matches!(endpoint, Endpoint::Channels),
        _ => false,
    }
}

/// Writes the canonical string to the MAC without assembling a second buffer.
fn write_signed(method: &http::Method, path: &[u8], params: &[Pair<'_>], mut write: impl FnMut(&[u8])) {
    write(method.as_str().as_bytes());
    write(b"\n");
    write(path);
    write(b"\n");
    let mut first = true;
    for (k, v) in params {
        if k.as_ref() == b"auth_signature" {
            continue;
        }
        if !first {
            write(b"&");
        }
        first = false;
        write(k);
        write(b"=");
        write(v);
    }
}

#[cfg(any(test, feature = "fuzzing"))]
pub(crate) fn string_to_sign(method: &http::Method, path: &[u8], pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut params: Vec<Pair<'_>> =
        pairs.iter().map(|(k, v)| (Cow::Owned(k.to_ascii_lowercase()), Cow::Borrowed(v.as_slice()))).collect();
    params.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = Vec::new();
    write_signed(method, path, &params, |bytes| out.extend_from_slice(bytes));
    out
}

/// A REST API request; the body is streamed so oversized or unauthenticated bodies
/// need not be read.
pub type ApiRequest = http::Request<Box<dyn Read + Send>>;

/// Upstream `PusherEvent` (the `POST .../events` body).
#[derive(Debug, Default)]
pub(crate) struct PusherEvent {
    name: String,
    data: String,
    channels: Vec<String>,
    channel: String,
    socket_id: String,
    info: String,
}

impl PusherEvent {
    pub(crate) fn decode(body: &[u8]) -> Result<Self, EncodeError> {
        Self::from_value(parse_json(body)?)
    }

    fn from_value(value: Value) -> Result<Self, EncodeError> {
        const TY: &str = "pusher.PusherEvent";
        if value.is_null() {
            return Err(encode_error("event is null"));
        }
        let [name, data, channels, channel, socket_id, info] =
            take_fields(value, TY, ["name", "data", "channels", "channel", "socket_id", "info"])?;
        let channels = match channels {
            Value::Null => Vec::new(),
            Value::Array(items) => {
                items.into_iter().map(|v| take_string(v, "channels", TY)).collect::<Result<_, _>>()?
            }
            other => {
                return Err(encode_error(format!(
                    "json: cannot unmarshal {} into Go struct field {TY}.channels of type []string",
                    json_kind(&other)
                )));
            }
        };
        Ok(PusherEvent {
            name: take_string(name, "name", TY)?,
            data: take_string(data, "data", TY)?,
            channels,
            channel: take_string(channel, "channel", TY)?,
            socket_id: take_string(socket_id, "socket_id", TY)?,
            info: take_string(info, "info", TY)?,
        })
    }

    /// The channels the event goes to: `channel`, or else `channels`.
    pub(crate) fn targets(&self) -> &[String] {
        if self.channel.is_empty() { &self.channels } else { std::slice::from_ref(&self.channel) }
    }

    /// A 400 for an event with more than [`MAX_EVENT_CHANNELS`] channels
    /// (D-205), or one that no event may name (D-251).
    fn check_channels(&self) -> Result<(), ApiResponse> {
        let n = self.targets().len();
        if n > MAX_EVENT_CHANNELS {
            log(Level::Debug, "Pusher event has too many channels", &[Attr::new("size", LogValue::Int(n as i64))]);
            return Err(ApiResponse::bad_request(format!("Too many channels ({n} > {MAX_EVENT_CHANNELS})")));
        }
        if self.targets().iter().any(|channel| users::is_invalid_target(channel)) {
            log(Level::Debug, "Pusher event has an invalid channel", &[]);
            return Err(ApiResponse::bad_request("Invalid channel".into()));
        }
        Ok(())
    }
}

/// Pusher's limit on events per `batch_events` request.
pub const MAX_BATCH_EVENTS: usize = 10;

/// Pusher's limit on the channels of one event (D-205).
pub const MAX_EVENT_CHANNELS: usize = 100;

/// Upstream `PusherBroadcast`.
#[derive(Serialize)]
struct PusherBroadcast<'a> {
    event: &'a str,
    data: &'a str,
}

/// The stream message data of a Pusher event, as the REST API publishes it.
pub(crate) fn broadcast_data(event: &str, data: &str) -> String {
    gojson::to_string(&PusherBroadcast { event, data })
}

/// Go's `r.URL.Path` (percent-decoded), as bytes.
fn request_path(uri: &http::Uri) -> Vec<u8> {
    server::percent_decode(uri.path())
}

/// Bytes in log attributes (invalid UTF-8 as U+FFFD).
fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Why a [`ChannelQuery`] has no answer.
#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    #[error("the client is gone")]
    Cancelled,
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// Pusher subscriptions available to the HTTP Query API: those of this node
/// ([`NodeChannelQuery`]), or of every node that shares the broker (D-250). A
/// read of several pages stops with [`QueryError::Cancelled`] once `closed`.
pub trait ChannelQuery: Send + Sync {
    /// Occupied channels starting with `prefix` and their subscription counts.
    fn occupied_channels(
        &self,
        prefix: &str,
        closed: Option<&CancellationToken>,
    ) -> Result<Vec<(String, usize)>, QueryError>;
    /// Number of Pusher subscriptions to this channel.
    fn channel_subscription_count(&self, channel: &str) -> Result<usize, QueryError>;
    /// [`ChannelQuery::channel_subscription_count`] of several channels.
    fn channel_subscription_counts(
        &self,
        channels: &[&str],
        _closed: Option<&CancellationToken>,
    ) -> Result<Vec<usize>, QueryError> {
        channels.iter().map(|channel| self.channel_subscription_count(channel)).collect()
    }
    /// Number of present users per presence channel, each read on its own,
    /// when they can be read together. `None`: the broker is asked about each
    /// channel.
    fn user_counts(
        &self,
        _channels: &[&str],
        _closed: Option<&CancellationToken>,
    ) -> Option<Result<Vec<Result<usize, BrokerError>>, QueryError>> {
        None
    }
    /// Whether an answer may wait for the network.
    fn may_wait(&self) -> bool {
        false
    }
}

/// Reads Pusher subscriptions from a single node.
pub struct NodeChannelQuery(pub Arc<Node>);

impl ChannelQuery for NodeChannelQuery {
    fn occupied_channels(
        &self,
        prefix: &str,
        _closed: Option<&CancellationToken>,
    ) -> Result<Vec<(String, usize)>, QueryError> {
        Ok(self.0.hub().matching_stream_counts(
            |stream| stream.starts_with(prefix),
            |stream| {
                let matcher = PusherIdentifierMatcher::new(stream);
                move |id: &str| matcher.matches(id)
            },
        ))
    }

    fn channel_subscription_count(&self, channel: &str) -> Result<usize, QueryError> {
        Ok(self.0.hub().stream_identifier_count(channel, &channel_to_identifier(channel)))
    }
}

/// Upper bound on comma-separated attributes in a single `info` parameter.
const MAX_INFO_ATTRIBUTES: usize = 16;

#[derive(Clone, Copy, Default)]
struct Info {
    user_count: bool,
    subscription_count: bool,
}

impl Info {
    fn parse(raw: &str) -> Result<Self, ApiResponse> {
        let mut info = Self::default();
        if !raw.is_empty() {
            let mut count = 0usize;
            for part in raw.split(',') {
                count += 1;
                if count > MAX_INFO_ATTRIBUTES {
                    return Err(ApiResponse::bad_request("Too many info attributes".into()));
                }
                match part.trim() {
                    "user_count" => info.user_count = true,
                    "subscription_count" => info.subscription_count = true,
                    _ => return Err(ApiResponse::bad_request("Invalid info attribute".into())),
                }
            }
        }
        Ok(info)
    }

    /// What an event asks for about `channel`, one of those it names: only a
    /// presence channel has users.
    fn about(self, channel: &str) -> Self {
        Self { user_count: self.user_count && channel.starts_with("presence-"), ..self }
    }
}

/// Whether the client of a request is gone.
fn is_closed(closed: Option<&CancellationToken>) -> bool {
    closed.is_some_and(CancellationToken::is_cancelled)
}

#[derive(Default, Serialize)]
struct ChannelAttributes {
    #[serde(skip_serializing_if = "Option::is_none")]
    occupied: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subscription_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_count: Option<usize>,
}

#[derive(Default, Serialize)]
struct Channels {
    channels: BTreeMap<String, ChannelAttributes>,
}

#[derive(Serialize)]
struct Batch {
    batch: Vec<ChannelAttributes>,
}

/// The endpoints of the REST API (D-205).
enum Endpoint {
    /// `POST /apps/<app_id>/events`.
    Events,
    /// `POST /apps/<app_id>/batch_events`.
    BatchEvents,
    /// `GET /apps/<app_id>/channels`.
    Channels,
    /// `GET /apps/<app_id>/channels/<channel>`.
    Channel(Vec<u8>),
    /// `GET /apps/<app_id>/channels/<channel>/users`, with the decoded channel.
    Users(Vec<u8>),
    /// `POST /apps/<app_id>/users/<user_id>/events`, with the decoded user id (D-251).
    UserEvents(Vec<u8>),
    /// `POST /apps/<app_id>/users/<user_id>/terminate_connections`, with the decoded user id (D-251).
    TerminateConnections(Vec<u8>),
}

impl Endpoint {
    /// Whether the endpoint's requests have a body (the `POST` endpoints).
    fn has_body(&self) -> bool {
        matches!(self, Self::Events | Self::BatchEvents | Self::UserEvents(_) | Self::TerminateConnections(_))
    }
}

/// An authorized request, before the body is read.
struct Authorized {
    endpoint: Endpoint,
    /// The `body_md5` parameter, signed, that the body must match.
    body_md5: Vec<u8>,
    filter_by_prefix: Vec<u8>,
    info: Vec<u8>,
}

/// A request body as read: the bytes, or the status a failed read answers.
type BodyResult = Result<Bytes, u16>;

/// A REST API response.
struct ApiResponse {
    status: u16,
    content_type: Option<&'static str>,
    body: Vec<u8>,
}

impl ApiResponse {
    fn status(status: u16) -> Self {
        Self { status, content_type: None, body: Vec::new() }
    }

    /// A 400 explained in a plain-text body.
    fn bad_request(text: String) -> Self {
        Self { status: 400, content_type: Some("text/plain; charset=utf-8"), body: text.into_bytes() }
    }

    fn json(result: Result<impl Serialize, Self>) -> Self {
        match result {
            Ok(value) => Self { status: 200, content_type: Some("application/json"), body: gojson::to_vec(&value) },
            Err(response) => response,
        }
    }

    /// The `{}` body of a broadcast (Go's server sniffs its content type).
    fn broadcast() -> Self {
        Self { status: 200, content_type: Some("text/plain; charset=utf-8"), body: b"{}".to_vec() }
    }
}

/// Logs a failed read. It fails the request, unless `omit_errors` or the
/// client is gone (which ends it).
fn failed_read(message: &str, channel: Option<&str>, err: QueryError, omit_errors: bool) -> Result<(), ApiResponse> {
    if matches!(err, QueryError::Cancelled) {
        return Err(ApiResponse::status(499));
    }
    let channel = channel.map(|ch| Attr::new("channel", LogValue::String(ch.to_owned())));
    let attrs: Vec<_> = channel.into_iter().chain([Attr::new("error", LogValue::String(err.to_string()))]).collect();
    log(Level::Debug, message, &attrs);
    if omit_errors { Ok(()) } else { Err(ApiResponse::status(500)) }
}

/// Pusher HTTP API for events, channels and presence users.
#[derive(Clone)]
pub struct RestApi {
    query: Option<Arc<dyn ChannelQuery>>,
    handler: Arc<dyn BroadcastHandler>,
    broker: Arc<dyn Broker>,
    conf: Config,
    verifier: Verifier,
    /// `Some(origins)` when CORS headers are enabled.
    cors_hosts: Option<server::AllowedOrigins>,
    /// How long reading a request body may take ([`server::BODY_READ_TIMEOUT`];
    /// shorter in tests).
    body_timeout: std::time::Duration,
}

impl RestApi {
    /// Upstream `NewRestAPI(h, b, c, l)`.
    pub fn new(handler: Arc<dyn BroadcastHandler>, broker: Arc<dyn Broker>, conf: Config) -> Self {
        let verifier = Verifier::new(&conf.app_key, &conf.secret);
        let cors_hosts = conf.add_cors_headers.then(|| server::AllowedOrigins::new(&conf.cors_hosts));
        Self { query: None, handler, broker, conf, verifier, cors_hosts, body_timeout: server::BODY_READ_TIMEOUT }
    }

    /// Sets the source of subscriptions. Without one, all channels are unoccupied.
    pub fn with_channel_query(mut self, query: Arc<dyn ChannelQuery>) -> Self {
        self.query = Some(query);
        self
    }

    /// The request body limit (Go `http.MaxBytesReader` with `max_body_size`).
    fn body_limit(&self) -> u64 {
        u64::try_from(self.conf.max_body_size).unwrap_or(0)
    }

    /// CORS headers, method and signature checks; `Err(status)` answers right away.
    fn authorize(
        &self,
        method: &http::Method,
        uri: &http::Uri,
        req_headers: &http::HeaderMap,
        out: &mut http::HeaderMap,
    ) -> Result<Authorized, u16> {
        if let Some(hosts) = &self.cors_hosts {
            let origin = req_headers
                .get(http::header::ORIGIN)
                .map(|v| String::from_utf8_lossy(v.as_bytes()))
                .unwrap_or_default();
            server::write_cors_headers(out, &origin, hosts);

            if method == http::Method::OPTIONS {
                return Err(200);
            }
        }

        if method != http::Method::POST && method != http::Method::GET {
            log(Level::Debug, "invalid request method", &[Attr::new("method", LogValue::String(method.to_string()))]);
            return Err(422);
        }

        let path = request_path(uri);
        let Some(endpoint) = self.route(method, &path) else {
            log(Level::Debug, "no such endpoint", &[Attr::new("path", LogValue::String(text(&path)))]);
            return Err(404);
        };

        // See https://pusher.com/docs/channels/library_auth_reference/rest-api/#worked-authentication-example
        if self.conf.secret.is_empty() {
            log(Level::Debug, "pusher secret is empty", &[]);
            return Err(401);
        }
        if self.conf.app_key.is_empty() {
            log(Level::Debug, "pusher app key is empty", &[]);
            return Err(401);
        }

        let pairs = signed_pairs(uri.query().unwrap_or_default(), &endpoint)?;
        let mut key: &[u8] = &[];
        let mut auth_timestamp: &[u8] = &[];
        let mut auth_version: &[u8] = &[];
        let mut signature: &[u8] = &[];
        let mut body_md5: &[u8] = &[];
        let mut filter_by_prefix: &[u8] = &[];
        let mut info: &[u8] = &[];
        let mut previous = None;
        for (name, value) in &pairs {
            let name = name.as_ref();
            if !recognized(name, &endpoint) {
                continue;
            }
            if previous == Some(name) {
                if name == b"auth_signature" {
                    log(Level::Debug, "not exactly one auth_signature", &[]);
                } else {
                    log(
                        Level::Debug,
                        "invalid or duplicate query parameter",
                        &[Attr::new("param", LogValue::String(text(name)))],
                    );
                }
                return Err(401);
            }
            previous = Some(name);
            match name {
                b"auth_key" => key = value,
                b"auth_timestamp" => auth_timestamp = value,
                b"auth_version" => auth_version = value,
                b"auth_signature" => signature = value,
                b"body_md5" => body_md5 = value,
                b"filter_by_prefix" => filter_by_prefix = value,
                b"info" => info = value,
                _ => unreachable!(),
            }
        }

        // D-205: the application's key, and the one version Pusher defines.
        if key != self.conf.app_key.as_bytes() {
            log(Level::Debug, "invalid auth_key", &[Attr::new("key", LogValue::String(text(key)))]);
            return Err(401);
        }
        if auth_version != AUTH_VERSION.as_bytes() {
            log(
                Level::Debug,
                "unsupported auth_version",
                &[Attr::new("version", LogValue::String(text(auth_version)))],
            );
            return Err(401);
        }

        let Some(ts) = std::str::from_utf8(auth_timestamp).ok().and_then(|t| t.parse::<i64>().ok()) else {
            log(
                Level::Debug,
                "invalid auth_timestamp",
                &[Attr::new("timestamp", LogValue::String(text(auth_timestamp)))],
            );
            return Err(401);
        };

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
        // Go's int64 arithmetic wraps.
        let delta = now.wrapping_sub(ts);
        if !(-AUTH_TIMESTAMP_GRACE_PERIOD..=AUTH_TIMESTAMP_GRACE_PERIOD).contains(&delta) {
            log(
                Level::Debug,
                "auth_timestamp out of range",
                &[
                    Attr::new("timestamp", LogValue::String(text(auth_timestamp))),
                    Attr::new("delta", LogValue::Int(delta)),
                ],
            );
            return Err(401);
        }

        // Verify the signature before reading the body: body_md5 is a part of the signed
        // string, so the request is authenticated without materializing the body.
        let mut mac = self.verifier.key.clone();
        write_signed(method, &path, &pairs, |bytes| mac.update(bytes));
        if !cabby_core::utils::constant_time_eq(&hex_digest::<64>(&mac.finalize().into_bytes()), signature) {
            return Err(401);
        }

        // D-205: a body is read only when the signature covers its digest.
        if endpoint.has_body() && body_md5.is_empty() {
            log(Level::Debug, "body_md5 is missing", &[]);
            return Err(401);
        }

        Ok(Authorized {
            endpoint,
            body_md5: body_md5.to_vec(),
            filter_by_prefix: filter_by_prefix.to_vec(),
            info: info.to_vec(),
        })
    }

    /// The endpoint `method` and the decoded `path` name (D-205).
    fn route(&self, method: &http::Method, path: &[u8]) -> Option<Endpoint> {
        let rest = path.strip_prefix(b"/apps/")?.strip_prefix(self.conf.app_id.as_bytes())?;
        if method == http::Method::GET {
            if rest == b"/channels" {
                return Some(Endpoint::Channels);
            }
            let mut parts = rest.strip_prefix(b"/channels/")?.split(|&b| b == b'/');
            let channel = parts.next().filter(|name| !name.is_empty())?;
            return match (parts.next(), parts.next()) {
                (None, None) => Some(Endpoint::Channel(channel.to_vec())),
                (Some(b"users"), None) => Some(Endpoint::Users(channel.to_vec())),
                _ => None,
            };
        }
        match rest {
            b"/events" => Some(Endpoint::Events),
            b"/batch_events" => Some(Endpoint::BatchEvents),
            _ => {
                // The last segment is the action: a decoded user id may have slashes.
                let rest = rest.strip_prefix(b"/users/")?;
                let end = rest.iter().rposition(|&b| b == b'/').filter(|&end| end > 0)?;
                match &rest[end..] {
                    b"/events" => Some(Endpoint::UserEvents(rest[..end].to_vec())),
                    b"/terminate_connections" => Some(Endpoint::TerminateConnections(rest[..end].to_vec())),
                    _ => None,
                }
            }
        }
    }

    /// Body checks and the endpoint itself.
    fn complete(
        &self,
        auth: Authorized,
        body: impl FnOnce(u64) -> BodyResult,
        closed: Option<&CancellationToken>,
    ) -> ApiResponse {
        let Authorized { endpoint, body_md5, filter_by_prefix, info } = auth;
        match endpoint {
            Endpoint::Channels => ApiResponse::json(self.get_channels(&filter_by_prefix, &info, closed)),
            Endpoint::Channel(channel) => ApiResponse::json(self.get_channel(&channel, &info, closed)),
            Endpoint::Users(channel) => self.handle_get_users(&channel, closed),
            Endpoint::Events | Endpoint::BatchEvents | Endpoint::UserEvents(_) | Endpoint::TerminateConnections(_) => {
                let body = match self.verify_post_body(&body_md5, body(self.body_limit())) {
                    Ok(body) => body,
                    Err(res) => return res,
                };
                match endpoint {
                    Endpoint::BatchEvents => self.handle_batch_events(&body, closed),
                    Endpoint::UserEvents(user) => self.handle_user_events(&user, &body),
                    Endpoint::TerminateConnections(user) => self.handle_terminate_connections(&user),
                    _ => self.handle_events(&body, closed),
                }
            }
        }
    }

    fn verify_post_body(&self, body_md5: &[u8], read: BodyResult) -> Result<Bytes, ApiResponse> {
        let body = match read {
            Ok(body) => body,
            Err(status) => {
                if status == 413 {
                    log(
                        Level::Debug,
                        "request body is too large",
                        &[Attr::new("limit", LogValue::Int(self.conf.max_body_size))],
                    );
                } else {
                    log(Level::Error, "failed to read request body", &[]);
                }
                return Err(ApiResponse::status(status));
            }
        };

        use md5::Digest as _;
        let actual_md5 = hex_digest::<32>(&md5::Md5::digest(&body));
        if actual_md5 != body_md5 {
            log(
                Level::Debug,
                "body_md5 mismatch",
                &[
                    Attr::new("expected", LogValue::String(text(body_md5))),
                    Attr::new("actual", LogValue::String(text(&actual_md5))),
                ],
            );
            return Err(ApiResponse::status(401));
        }

        Ok(body)
    }

    fn query_info(&self, raw: &[u8], name: &str, field: &str) -> Result<Info, ApiResponse> {
        let info = Info::parse(std::str::from_utf8(raw).map_err(|_| ApiResponse::bad_request("Invalid info".into()))?)?;
        if info.user_count {
            if !name.starts_with("presence-") {
                return Err(ApiResponse::bad_request(format!(
                    "To request user_count, {field} must start with presence-"
                )));
            }
            if !self.broker.supports_presence() {
                return Err(ApiResponse::status(501));
            }
        }
        Ok(info)
    }

    /// The attributes asked for, per channel. `counts` are the subscription
    /// counts when they are known. What cannot be read is a 500, or left out
    /// with `omit_errors`.
    fn attributes(
        &self,
        wanted: &[(&str, Info)],
        counts: Option<&[usize]>,
        closed: Option<&CancellationToken>,
        omit_errors: bool,
    ) -> Result<Vec<ChannelAttributes>, ApiResponse> {
        /// The attributes to fill in of the channels that `wants` picks.
        fn select<'a, 'b>(
            all: &'a mut [ChannelAttributes],
            wanted: &[(&'b str, Info)],
            wants: impl Fn(Info) -> bool,
        ) -> (Vec<&'b str>, Vec<&'a mut ChannelAttributes>) {
            let picked = wanted.iter().zip(all).filter(|((_, info), _)| wants(*info));
            picked.map(|((channel, _), attrs)| (*channel, attrs)).unzip()
        }

        let mut all: Vec<_> = wanted.iter().map(|_| ChannelAttributes::default()).collect();
        let (channels, attributes) = select(&mut all, wanted, |info| info.subscription_count);
        if is_closed(closed) {
            return Err(ApiResponse::status(499));
        }
        if !channels.is_empty() {
            let read = match (counts, &self.query) {
                (Some(counts), _) => {
                    let counts = wanted.iter().zip(counts).filter(|((_, info), _)| info.subscription_count);
                    Ok(counts.map(|(_, &count)| count).collect())
                }
                (None, Some(query)) => query.channel_subscription_counts(&channels, closed),
                (None, None) => Ok(vec![0; channels.len()]),
            };
            match read {
                Ok(counts) => {
                    attributes.into_iter().zip(counts).for_each(|(a, count)| a.subscription_count = Some(count))
                }
                Err(err) => failed_read("failed to count subscriptions", None, err, omit_errors)?,
            }
        }
        let (channels, attributes) = select(&mut all, wanted, |info| info.user_count);
        if !channels.is_empty() {
            self.count_users(&channels, attributes, closed, omit_errors)?;
        }
        Ok(all)
    }

    fn count_users(
        &self,
        channels: &[&str],
        attributes: Vec<&mut ChannelAttributes>,
        closed: Option<&CancellationToken>,
        omit_errors: bool,
    ) -> Result<(), ApiResponse> {
        const FAILED: &str = "failed to get presence info";
        let mut together = match self.query.as_ref().and_then(|query| query.user_counts(channels, closed)) {
            Some(Ok(counts)) => Some(counts.into_iter()),
            Some(Err(err)) => return failed_read(FAILED, None, err, omit_errors),
            None => None,
        };
        let options = PresenceInfoOptions { return_records: false, include_info: false };
        for (attrs, channel) in attributes.into_iter().zip(channels) {
            let count = match &mut together {
                Some(counts) => counts.next().unwrap_or(Ok(0)).map_err(QueryError::from),
                None if is_closed(closed) => Err(QueryError::Cancelled),
                None => self.broker.presence_info(channel, Some(&options)).map(|p| p.total).map_err(QueryError::from),
            };
            match count {
                Ok(count) => attrs.user_count = Some(count),
                Err(err) => failed_read(FAILED, Some(channel), err, omit_errors)?,
            }
        }
        Ok(())
    }

    fn get_channels(
        &self,
        prefix: &[u8],
        raw: &[u8],
        closed: Option<&CancellationToken>,
    ) -> Result<Channels, ApiResponse> {
        /// Channels whose users are counted between two checks for a client
        /// that went away.
        const CHUNK: usize = 1000;

        let prefix =
            std::str::from_utf8(prefix).map_err(|_| ApiResponse::bad_request("Invalid filter_by_prefix".into()))?;
        let info = self.query_info(raw, prefix, "filter_by_prefix")?;
        let mut result = Channels::default();
        let Some(query) = &self.query else { return Ok(result) };
        let mut occupied = query
            .occupied_channels(prefix, closed)
            .or_else(|err| failed_read("failed to list channels", None, err, false).map(|()| Vec::new()))?;
        occupied.retain(|&(_, count)| count > 0);
        for chunk in occupied.chunks(CHUNK) {
            let (wanted, counts): (Vec<_>, Vec<_>) =
                chunk.iter().map(|(ch, count)| ((ch.as_str(), info), *count)).unzip();
            let attributes = self.attributes(&wanted, Some(&counts), closed, false)?;
            result.channels.extend(wanted.into_iter().map(|(ch, _)| ch.to_owned()).zip(attributes));
        }
        Ok(result)
    }

    fn get_channel(
        &self,
        channel: &[u8],
        raw: &[u8],
        closed: Option<&CancellationToken>,
    ) -> Result<ChannelAttributes, ApiResponse> {
        let channel = std::str::from_utf8(channel).map_err(|_| ApiResponse::bad_request("Invalid channel".into()))?;
        let mut info = self.query_info(raw, channel, "channel")?;
        // `occupied` needs the count too.
        let wanted = std::mem::replace(&mut info.subscription_count, true);
        let mut attrs = self.attributes(&[(channel, info)], None, closed, false)?.pop().unwrap_or_default();
        attrs.occupied = Some(attrs.subscription_count.is_some_and(|count| count > 0));
        attrs.subscription_count = attrs.subscription_count.filter(|_| wanted);
        Ok(attrs)
    }

    fn event_info(&self, event: &PusherEvent) -> Result<Info, ApiResponse> {
        let info = Info::parse(&event.info)?;
        if info.user_count
            && event.targets().iter().any(|ch| ch.starts_with("presence-"))
            && !self.broker.supports_presence()
        {
            return Err(ApiResponse::status(501));
        }
        Ok(info)
    }

    /// Broadcasts the event. The answer then has what it asks for, as long as
    /// the client waits for it.
    fn publish_validated_event(&self, event: &PusherEvent, info: Info, closed: Option<&CancellationToken>) -> Channels {
        self.broadcast_event(event);
        let distinct: BTreeSet<&str> = event.targets().iter().map(String::as_str).collect();
        let wanted: Vec<_> = distinct.into_iter().map(|channel| (channel, info.about(channel))).collect();
        let attributes = self.attributes(&wanted, None, closed, true).unwrap_or_default();
        Channels { channels: wanted.into_iter().map(|(channel, _)| channel.to_owned()).zip(attributes).collect() }
    }

    /// Whether answering any of `infos` may wait for the network.
    fn info_may_wait(&self, infos: impl IntoIterator<Item = Info>) -> bool {
        let counts_wait = self.query.as_ref().is_some_and(|query| query.may_wait());
        infos.into_iter().any(|info| info.user_count || (info.subscription_count && counts_wait))
    }

    fn decode_event(&self, body: &[u8]) -> Result<PusherEvent, ApiResponse> {
        let event = match PusherEvent::decode(body) {
            Ok(event) => event,
            Err(_) => {
                log(Level::Error, "failed to parse Pusher event", &[]);
                return Err(ApiResponse::status(422));
            }
        };
        event.check_channels()?;
        Ok(event)
    }

    fn handle_events(&self, body: &[u8], closed: Option<&CancellationToken>) -> ApiResponse {
        let event = match self.decode_event(body) {
            Ok(event) => event,
            Err(res) => return res,
        };
        if event.info.is_empty() {
            self.broadcast_event(&event);
            return ApiResponse::broadcast();
        }
        let info = match self.event_info(&event) {
            Ok(info) => info,
            Err(res) => return res,
        };
        ApiResponse::json(Ok(self.publish_validated_event(&event, info, closed)))
    }

    fn decode_batch_events(&self, body: &[u8]) -> Result<Vec<PusherEvent>, ApiResponse> {
        let events = match serde_json::from_slice::<Value>(body).ok().and_then(|v| match v {
            Value::Object(mut obj) => match obj.remove("batch") {
                Some(Value::Array(items)) => Some(items),
                _ => None,
            },
            _ => None,
        }) {
            Some(items) => items,
            None => {
                log(Level::Error, "failed to parse Pusher batch", &[]);
                return Err(ApiResponse::status(422));
            }
        };
        if events.len() > MAX_BATCH_EVENTS {
            log(Level::Debug, "Pusher batch too large", &[Attr::new("size", LogValue::Int(events.len() as i64))]);
            return Err(ApiResponse::bad_request(format!("Batch too large ({} > {MAX_BATCH_EVENTS})", events.len())));
        }
        let mut decoded = Vec::with_capacity(events.len());
        for item in events {
            match PusherEvent::from_value(item) {
                Ok(event) => decoded.push(event),
                Err(_) => {
                    log(Level::Error, "failed to parse Pusher event", &[]);
                    return Err(ApiResponse::status(422));
                }
            }
        }
        decoded.iter().try_for_each(PusherEvent::check_channels)?;
        Ok(decoded)
    }

    /// What each event of a batch asks for about its channel.
    fn validate_batch_infos(&self, events: &[PusherEvent]) -> Result<Vec<Info>, ApiResponse> {
        let mut infos = Vec::with_capacity(events.len());
        for event in events {
            if !event.info.is_empty() && event.targets().len() > 1 {
                return Err(ApiResponse::bad_request("Batch events with info may name only one channel".into()));
            }
            let info = self.event_info(event)?;
            infos.push(event.targets().first().map_or_else(Info::default, |channel| info.about(channel)));
        }
        Ok(infos)
    }

    /// [`RestApi::publish_validated_event`] for a batch.
    fn publish_validated_batch(
        &self,
        events: &[PusherEvent],
        infos: &[Info],
        closed: Option<&CancellationToken>,
    ) -> Batch {
        for event in events {
            self.broadcast_event(event);
        }
        let channels = events.iter().map(|event| event.targets().first().map_or("", String::as_str));
        let wanted: Vec<_> = channels.zip(infos.iter().copied()).collect();
        let mut batch = self.attributes(&wanted, None, closed, true).unwrap_or_default();
        batch.resize_with(events.len(), ChannelAttributes::default);
        Batch { batch }
    }

    /// Pusher's `POST /apps/<id>/batch_events`: `{"batch": [event, ...]}`, at most
    /// [`MAX_BATCH_EVENTS`] events, each with its own `channel`, `name`, `data` and
    /// optional `socket_id`. Upstream has no batch endpoint: it decodes the batch as a
    /// single event without channels, broadcasts nothing and answers 200 (D-057).
    fn handle_batch_events(&self, body: &[u8], closed: Option<&CancellationToken>) -> ApiResponse {
        let decoded = match self.decode_batch_events(body) {
            Ok(decoded) => decoded,
            Err(res) => return res,
        };
        if decoded.iter().any(|event| !event.info.is_empty()) {
            let infos = match self.validate_batch_infos(&decoded) {
                Ok(infos) => infos,
                Err(res) => return res,
            };
            return ApiResponse::json(Ok(self.publish_validated_batch(&decoded, &infos, closed)));
        }
        for event in &decoded {
            self.broadcast_event(event);
        }
        ApiResponse::broadcast()
    }

    /// Broadcasts one decoded event to its channels (upstream `handleEvents` body).
    fn broadcast_event(&self, event: &PusherEvent) {
        let channels = event.targets();

        if cabby_core::logger::enabled(Level::Debug) {
            log(
                Level::Debug,
                "event received",
                &[
                    Attr::new("event", LogValue::String(event.name.clone())),
                    Attr::new("channels", LogValue::List(channels.iter().cloned().map(LogValue::String).collect())),
                    Attr::new("info", LogValue::String(event.info.clone())),
                ],
            );
        }

        let data = broadcast_data(&event.name, &event.data);

        for channel in channels {
            let (stream, meta) = users::publication(channel, &event.socket_id);
            let msg = StreamMessage { stream, data: data.clone(), meta, ..Default::default() };

            // Upstream ignores the result.
            let _ = self.handler.handle_stream_message(msg);
        }
    }

    /// `POST /apps/<id>/users/<user_id>/events` (D-251): `{"name", "data"}`,
    /// an event for the user's channel.
    fn handle_user_events(&self, user: &[u8], body: &[u8]) -> ApiResponse {
        let Ok(user) = std::str::from_utf8(user) else { return ApiResponse::bad_request("Invalid user id".into()) };
        let event = match self.decode_event(body) {
            Ok(event) if !event.name.is_empty() => event,
            Ok(_) => {
                log(Level::Debug, "Pusher user event has no name", &[]);
                return ApiResponse::status(422);
            }
            Err(res) => return res,
        };
        self.broadcast_event(&PusherEvent { channel: users::channel(user), ..event });
        ApiResponse::broadcast()
    }

    /// `POST /apps/<id>/users/<user_id>/terminate_connections` (D-251): a
    /// remote disconnect of the user's sessions, on every node. Waits for the
    /// broker, which keeps it first. The body says nothing.
    fn handle_terminate_connections(&self, user: &[u8]) -> ApiResponse {
        let Ok(user) = std::str::from_utf8(user) else { return ApiResponse::bad_request("Invalid user id".into()) };
        match self.handler.handle_acknowledged(&users::disconnect_command(user)) {
            Ok(()) => ApiResponse::broadcast(),
            Err(e) => {
                log(
                    Level::Error,
                    "failed to terminate user connections",
                    &[Attr::new("error", LogValue::String(e.to_string()))],
                );
                ApiResponse::status(e.status())
            }
        }
    }

    fn handle_get_users(&self, channel: &[u8], closed: Option<&CancellationToken>) -> ApiResponse {
        if !channel.starts_with(b"presence-") {
            log(
                Level::Debug,
                "get users is only supported for presence channels",
                &[Attr::new("channel", LogValue::String(text(channel)))],
            );
            return ApiResponse::status(400);
        }

        if !self.broker.supports_presence() {
            return ApiResponse::status(501);
        }

        // Channel names are UTF-8 strings: one that is not names no channel
        // Cabby has (D-149; Go answers with no users).
        let Ok(channel) = std::str::from_utf8(channel) else {
            log(
                Level::Debug,
                "failed to get presence info",
                &[
                    Attr::new("channel", LogValue::String(text(channel))),
                    Attr::new("error", LogValue::String("channel name is not valid UTF-8".to_owned())),
                ],
            );
            return ApiResponse::status(400);
        };

        if is_closed(closed) {
            return ApiResponse::status(499);
        }
        let options = PresenceInfoOptions { return_records: true, include_info: false };
        let info = match self.broker.presence_info(channel, Some(&options)) {
            Ok(info) => info,
            Err(e) => {
                log(
                    Level::Debug,
                    "failed to get presence info",
                    &[
                        Attr::new("channel", LogValue::String(channel.to_owned())),
                        Attr::new("error", LogValue::String(e.message)),
                    ],
                );
                return ApiResponse::status(400);
            }
        };

        #[derive(Serialize)]
        struct User<'a> {
            id: &'a str,
        }
        #[derive(Serialize)]
        struct Users<'a> {
            users: Vec<User<'a>>,
        }

        let users = Users { users: info.records.iter().map(|r| User { id: &r.id }).collect() };
        ApiResponse::json(Ok(users))
    }

    /// Serves one request synchronously (upstream `RestAPI.Handler`); the body is
    /// read only after the signature checks, and at most `max_body_size + 1` bytes.
    pub fn handle(&self, req: ApiRequest) -> http::Response<Vec<u8>> {
        let (parts, mut body) = req.into_parts();
        let mut headers = http::HeaderMap::new();
        let res = match self.authorize(&parts.method, &parts.uri, &parts.headers, &mut headers) {
            Err(status) => ApiResponse::status(status),
            Ok(auth) => self.complete(
                auth,
                |limit| {
                    let mut buf = Vec::new();
                    match (&mut body).take(limit.saturating_add(1)).read_to_end(&mut buf) {
                        Ok(_) if buf.len() as u64 > limit => Err(413),
                        Ok(_) => Ok(buf.into()),
                        Err(_) => Err(422),
                    }
                },
                None,
            ),
        };
        build_response(res, headers, |b| b)
    }

    /// Serves one request read from the HTTP server: the body is read (with the
    /// limit, within [`server::BODY_READ_TIMEOUT`], D-119) only after the
    /// signature checks.
    pub async fn serve(&self, req: server::Request) -> server::Response {
        Arc::new(self.clone()).serve_http(req).await
    }

    async fn run_blocking(self: Arc<Self>, f: impl FnOnce(Arc<Self>) -> ApiResponse + Send + 'static) -> ApiResponse {
        tokio::task::spawn_blocking(move || f(self)).await.unwrap_or_else(|err| {
            let level = if err.is_cancelled() { Level::Debug } else { Level::Error };
            log(level, "Pusher request failed", &[Attr::new("error", LogValue::String(err.to_string()))]);
            ApiResponse::status(500)
        })
    }

    async fn complete_post(
        self: Arc<Self>,
        auth: Authorized,
        read: BodyResult,
        closed: Option<CancellationToken>,
    ) -> ApiResponse {
        let body = match self.verify_post_body(&auth.body_md5, read) {
            Ok(body) => body,
            Err(res) => return res,
        };
        match auth.endpoint {
            Endpoint::Events => {
                let event = match self.decode_event(&body) {
                    Ok(event) => event,
                    Err(res) => return res,
                };
                if event.info.is_empty() {
                    self.broadcast_event(&event);
                    return ApiResponse::broadcast();
                }
                let info = match self.event_info(&event) {
                    Ok(info) => info,
                    Err(res) => return res,
                };
                let waits = self.info_may_wait(event.targets().iter().map(|channel| info.about(channel)));
                let publish =
                    move |api: &Self| ApiResponse::json(Ok(api.publish_validated_event(&event, info, closed.as_ref())));
                if waits { self.run_blocking(move |api| publish(&api)).await } else { publish(&self) }
            }
            Endpoint::BatchEvents => {
                let decoded = match self.decode_batch_events(&body) {
                    Ok(decoded) => decoded,
                    Err(res) => return res,
                };
                if !decoded.iter().any(|event| !event.info.is_empty()) {
                    for event in &decoded {
                        self.broadcast_event(event);
                    }
                    return ApiResponse::broadcast();
                }
                let infos = match self.validate_batch_infos(&decoded) {
                    Ok(infos) => infos,
                    Err(res) => return res,
                };
                let waits = self.info_may_wait(infos.iter().copied());
                let publish = move |api: &Self| {
                    ApiResponse::json(Ok(api.publish_validated_batch(&decoded, &infos, closed.as_ref())))
                };
                if waits { self.run_blocking(move |api| publish(&api)).await } else { publish(&self) }
            }
            Endpoint::UserEvents(user) => self.handle_user_events(&user, &body),
            Endpoint::TerminateConnections(user) => {
                self.run_blocking(move |api| api.handle_terminate_connections(&user)).await
            }
            _ => unreachable!("complete_post only handles POST endpoints"),
        }
    }

    async fn serve_http(self: Arc<Self>, req: server::Request) -> server::Response {
        let closed = server::client_closed(&req);
        let (parts, body) = req.into_parts();
        let mut headers = http::HeaderMap::new();
        let res = match self.authorize(&parts.method, &parts.uri, &parts.headers, &mut headers) {
            Err(status) => ApiResponse::status(status),
            Ok(auth) if auth.endpoint.has_body() => {
                let read = match server::read_body_within(body, Some(self.body_limit()), self.body_timeout).await {
                    Ok(bytes) => Ok(bytes),
                    Err(server::BodyError::TooLarge(_)) => Err(413),
                    Err(server::BodyError::Read(_)) => {
                        // Go closes a connection whose request body failed.
                        headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
                        Err(422)
                    }
                };
                self.complete_post(auth, read, closed).await
            }
            Ok(auth) => {
                // Channel and presence queries may scan local state or wait for the broker.
                self.run_blocking(move |api| api.complete(auth, |_| Ok(Bytes::new()), closed.as_ref())).await
            }
        };
        build_response(res, headers, server::full)
    }

    /// The handler to mount at [`Config::api_path`] (upstream
    /// `http.HandlerFunc(api.Handler)`).
    pub fn into_handler(self: Arc<Self>) -> impl server::Handler {
        move |req: server::Request| Arc::clone(&self).serve_http(req)
    }
}

fn build_response<B>(res: ApiResponse, headers: http::HeaderMap, body: impl FnOnce(Vec<u8>) -> B) -> http::Response<B> {
    let mut out = http::Response::new(body(res.body));
    *out.status_mut() = http::StatusCode::from_u16(res.status).unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    *out.headers_mut() = headers;
    if let Some(ct) = res.content_type {
        out.headers_mut().insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static(ct));
    }
    out
}

/// The node as the REST API's broadcast handler (upstream passes the node, a
/// `broadcast.Handler`).
pub struct NodeBroadcastHandler(pub Arc<Node>);

impl BroadcastHandler for NodeBroadcastHandler {
    fn handle_broadcast(&self, json: &[u8]) -> Result<(), BroadcastError> {
        self.0.handle_broadcast(json).map_err(|e| BroadcastError(e.0))
    }

    fn handle_stream_message(&self, msg: StreamMessage) -> Result<(), BroadcastError> {
        self.0.handle_stream_message(msg).map_err(|e| BroadcastError(e.0))
    }

    fn handle_pubsub(&self, json: &[u8]) {
        self.0.handle_pub_sub(json);
    }

    fn handle_acknowledged(&self, json: &[u8]) -> Result<(), Undelivered> {
        self.0.handle_acknowledged_broadcast(json)
    }
}

/// The Pusher REST API on its own port (`api_port`; upstream `pusher.Server`).
pub struct Server {
    api: Arc<RestApi>,
    conf: Config,
    server: std::sync::Mutex<Option<Arc<HttpServer>>>,
    closed: std::sync::atomic::AtomicBool,
}

impl Server {
    /// Upstream `NewServer(h, b, c, l)`.
    pub fn new(handler: Arc<dyn BroadcastHandler>, broker: Arc<dyn Broker>, conf: Config) -> Self {
        Self {
            api: Arc::new(RestApi::new(handler, broker, conf.clone())),
            conf,
            server: std::sync::Mutex::new(None),
            closed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Sets the source of local subscriptions before starting the server.
    pub fn with_channel_query(mut self, query: Arc<dyn ChannelQuery>) -> Self {
        Arc::make_mut(&mut self.api).query = Some(query);
        self
    }

    fn http_server(&self) -> Option<Arc<HttpServer>> {
        self.server.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Creates the HTTP server for `api_port` and mounts the API (upstream `Start`).
    pub fn start(&self) -> Result<(), ServerError> {
        let srv = server::for_port(&self.conf.api_port.to_string())
            .map_err(|e| ServerError(format!("failed to initialize Pusher API server: {e}")))?;
        srv.setup_handler(&self.conf.api_path(), Arc::clone(&self.api).into_handler());
        *self.server.lock().unwrap_or_else(|e| e.into_inner()) = Some(srv);
        Ok(())
    }

    /// Starts listening (upstream `Run`; returns once listening).
    pub fn run(&self) -> Result<(), ServerError> {
        let Some(srv) = self.http_server() else {
            return Err(ServerError("server not initialized, call Start() first".to_owned()));
        };
        log(Level::Info, &format!("Handle Pusher API requests at {}{}", srv.address(), self.conf.api_path()), &[]);
        match srv.start_and_announce("Pusher API server") {
            Err(e) if !srv.stopped() => {
                Err(ServerError(format!("Pusher API server at {} stopped: {e}", srv.address())))
            }
            _ => Ok(()),
        }
    }

    /// Stops the HTTP server, waiting up to `timeout` for open requests (upstream
    /// `Shutdown(ctx)`). Later calls are no-ops.
    pub async fn shutdown(&self, timeout: Duration) -> Result<(), ServerError> {
        if self.closed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        match self.http_server() {
            Some(srv) => srv.shutdown_graceful(timeout).await,
            None => Ok(()),
        }
    }

    /// The server address (upstream `Address`; empty before `start`).
    pub fn address(&self) -> String {
        self.http_server().map(|s| s.address()).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests;
