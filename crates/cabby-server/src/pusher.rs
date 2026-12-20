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

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use cabby_core::broadcast::{BroadcastError, Handler as BroadcastHandler};
use cabby_core::broker::{Broker, PresenceInfoOptions};
use cabby_core::common::{
    self, CommandResult, ConnectResult, Controller as NodeController, ControllerError, Message, MessageData, Outcome,
    PresenceEvent, Reply, SessionEnv, Status, StreamMessage, StreamMessageMetadata, StringMap,
};
use cabby_core::encoders::{EncodeError, EncodedMessageJson, Encoder as NodeEncoder, SentFrame};
use cabby_core::gojson;
use cabby_core::logger::{Attr, Level, LogValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::node::{Executor as NodeExecutor, Node, NodeError, Session, SessionOption};
use crate::server::{self, HttpServer, ServerError};
use crate::ws::{self, SharedHeadersExtractor, WebsocketHandler};

pub(crate) mod webhooks;

/// Default REST API body limit (upstream `defaultMaxBodySize`, 1 MB).
pub const DEFAULT_MAX_BODY_SIZE: i64 = 1_048_576;

fn log(level: Level, msg: &str, attrs: &[Attr]) {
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
        webhook_events, webhook_timeout, webhook_batch_window, webhook_max_queue, webhook_max_retries, webhook_max_rate, webhook_allow_private_ips, webhook_max_client_event_size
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

use cabby_core::utils::hex;

/// HMAC-SHA256 signatures for channel auth and the REST API (upstream `Verifier`).
/// `app_id` is the prefix of channel auth strings (the application key, as the
/// server constructs it); `key` is the HMAC secret.
#[derive(Clone)]
pub struct Verifier {
    app_id: String,
    key: String,
}

cabby_core::redacted_debug!(Verifier, show[app_id], hide[key]);

impl Verifier {
    pub fn new(app_id: &str, key: &str) -> Self {
        Self { app_id: app_id.to_owned(), key: key.to_owned() }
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
        if self.key.is_empty() {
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
        if self.key.is_empty() {
            return false;
        }
        cabby_core::utils::constant_time_eq(self.sign_bytes(input).as_bytes(), signature)
    }

    /// The hex HMAC-SHA256 of `input`.
    pub fn sign(&self, input: &str) -> String {
        self.sign_bytes(input.as_bytes())
    }

    /// [`Verifier::sign`] of bytes.
    pub fn sign_bytes(&self, input: &[u8]) -> String {
        use hmac::{Hmac, KeyInit, Mac};

        let mut mac = Hmac::<sha2::Sha256>::new_from_slice(self.key.as_bytes()).expect("HMAC accepts any key length");
        mac.update(input);
        hex(&mac.finalize().into_bytes())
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
/// subscribers. Cabby keeps no such event: subscriptions to them are refused
/// (D-204).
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
/// a cache channel (D-204) gets.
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
    user_info: Option<&'a Value>,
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
    message: Option<&'a Value>,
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
            message: r.message.as_ref().filter(|v| !v.is_null()),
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
            message: self.message.as_ref(),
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
            let data = r.message.unwrap_or(&empty);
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
            let Some(event) = r.message.and_then(Value::as_object) else {
                let message = go_value_or_nil(r.message);
                return Err(encode_error(format!("failed to encode presence event: {message}")));
            };
            let invalid = |what: &str, v: Option<&Value>| {
                encode_error(format!("invalid presence event {what}: {} ({})", go_value_or_nil(v), go_type_name(v)))
            };
            let user_id = match event.get("id") {
                Some(Value::String(id)) => id.as_str(),
                other => return Err(invalid("id", other)),
            };

            let mut data = PusherPresenceData { user_id, user_info: None };
            let pusher_event = match event.get("type") {
                Some(Value::String(t)) if t == common::PRESENCE_JOIN_TYPE => {
                    data.user_info = event.get("info").filter(|v| !v.is_null());
                    MEMBER_ADDED_TYPE
                }
                Some(Value::String(t)) if t == common::PRESENCE_LEAVE_TYPE => MEMBER_REMOVED_TYPE,
                other => return Err(invalid("type", other)),
            };

            let channel = identifier_to_channel(r.identifier)?;
            return Ok(Some(frame(pusher_event, Some(gojson::to_string(&data)), &channel)));
        }

        let channel = identifier_to_channel(r.identifier)?;

        let mut event_name = "";
        let mut event_data = r.message;

        if let Some(Value::Object(m)) = r.message {
            if let Some(Value::String(event)) = m.get("event") {
                event_name = event;
            }
            if let Some(data) = m.get("data") {
                event_data = Some(data);
            }
        }

        if event_name.is_empty() {
            return Ok(None);
        }

        Ok(Some(frame(event_name, event_data.filter(|v| !v.is_null()), &channel)))
    }

    /// Upstream `Decode`. `Message::data` is a typed `PusherSubscriptionData`
    /// (subscribe and unsubscribe) or `PusherClientEvent` (client events).
    pub fn decode_message(&self, raw: &[u8]) -> Result<Message, EncodeError> {
        const TY: &str = "pusher.PusherMessage";

        static LOG_FORMATTER: std::sync::Once = std::sync::Once::new();
        LOG_FORMATTER.call_once(|| cabby_core::common::register_typed_data_formatter(typed_data_log_text));

        let value = parse_json(raw)?;
        let empty = Map::new();
        let obj = go_struct(&value, TY)?.unwrap_or(&empty);
        let event = go_string_field(obj, "event", TY)?;
        // Upstream decodes these too (their type errors fail the message).
        go_string_field(obj, "channel", TY)?;
        go_interface_field(obj, "data")?;

        let mut msg = Message::default();

        if event == SUBSCRIBE_TYPE || event == UNSUBSCRIBE_TYPE {
            const SUB: &str = "pusher.PusherSubscriptionData";
            // A message without data is a decode error (D-029).
            let data = go_field(obj, "data").unwrap_or(&Value::Null);
            let data = go_struct(data, SUB)?.ok_or_else(|| encode_error("missing subscription data"))?;
            let sub = PusherSubscriptionData {
                channel: go_string_field(data, "channel", SUB)?,
                auth: go_string_field(data, "auth", SUB)?,
                channel_data: go_string_field(data, "channel_data", SUB)?,
            };
            msg.identifier = channel_to_identifier(&sub.channel);
            msg.command = if event == SUBSCRIBE_TYPE { "subscribe" } else { "unsubscribe" }.to_owned();
            msg.data = Some(MessageData::Typed(Arc::new(sub)));
        }

        if event.starts_with(CLIENT_TYPE_PREFIX) {
            const CLIENT: &str = "pusher.PusherClientEvent";
            let client = PusherClientEvent {
                event: event.clone(),
                channel: go_string_field(obj, "channel", CLIENT)?,
                data: go_interface_field(obj, "data")?,
            };
            msg.identifier = channel_to_identifier(&client.channel);
            msg.command = "whisper".to_owned();
            msg.data = Some(MessageData::Typed(Arc::new(client)));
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
struct PusherPresenceInfo {
    count: usize,
    ids: Vec<String>,
    hash: std::collections::BTreeMap<String, Option<Value>>,
}

#[derive(Serialize)]
struct PresenceConfirmation {
    presence: PusherPresenceInfo,
}

/// Go's `%v` of a decoded JSON value in an `interface{}` (`<nil>` when missing).
fn go_value_or_nil(v: Option<&Value>) -> String {
    v.map_or_else(|| "<nil>".to_owned(), crate::node::go_value_text)
}

/// Go's `%T` of a decoded JSON value in an `interface{}`; numbers are
/// `json.Number` (broadcast data is decoded with `UseNumber`).
fn go_type_name(v: Option<&Value>) -> &'static str {
    match v {
        None | Some(Value::Null) => "<nil>",
        Some(Value::Bool(_)) => "bool",
        Some(Value::Number(_)) => "json.Number",
        Some(Value::String(_)) => "string",
        Some(Value::Array(_)) => "[]interface {}",
        Some(Value::Object(_)) => "map[string]interface {}",
    }
}

/// Upstream `UserPresence`, decoded from the subscription's `channel_data`;
/// it must have a user id (`null` decodes to an empty one), as in AnyCable 1.6.23.
pub(crate) fn decode_user_presence(raw: &str) -> Result<PresenceEvent, ControllerError> {
    const TY: &str = "pusher.UserPresence";
    let decorate = |e: EncodeError| ControllerError::new(format!("failed to unmarshal presence data, cause: {}", e.0));

    let value = parse_json(raw.as_bytes()).map_err(decorate)?;
    let empty = Map::new();
    let obj = go_struct(&value, TY).map_err(decorate)?.unwrap_or(&empty);
    let id = presence_user_id(obj, TY).map_err(decorate)?;
    let info = go_interface_field(obj, "user_info").map_err(decorate)?;
    if id.is_empty() {
        return Err(ControllerError::new("presence data must contain user_id"));
    }
    Ok(PresenceEvent { kind: common::PRESENCE_JOIN_TYPE.to_owned(), id, info })
}

/// The `user_id` of presence data: a string, or a JSON number as the text it
/// is written with, so that `10` and `"10"` are one user and `1.50` is the
/// user `"1.50"` (D-198). `serde_json`'s `arbitrary_precision` keeps the
/// digits; it writes an exponent as `e` with its sign (`1E3` is `1e+3`).
/// With that feature, `serde_json` also reads its private number and raw
/// value forms (`{"$serde_json::private::Number":"10"}`) as numbers; the
/// data carries the application's signature all the same.
fn presence_user_id(obj: &Map<String, Value>, ty: &str) -> Result<String, EncodeError> {
    match go_field(obj, "user_id") {
        Some(Value::Number(n)) => Ok(n.to_string()),
        other => go_string_value(other, "user_id", ty),
    }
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

        if is_cache_channel(&stream) {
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
        if requires_authorization(&stream)
            && env.map(|e| e.get_channel_state_field(identifier, VERIFIED_STATE_FIELD)).as_deref() != Some("1")
        {
            return Outcome { result: Some(rejection()), error: None };
        }

        let mut state: Option<StringMap> = None;
        let mut presence_event = None;
        let mut confirmation =
            Reply { kind: common::CONFIRMED_TYPE.to_owned(), identifier: identifier.to_owned(), ..Default::default() };

        if requires_authorization(&stream) {
            state.get_or_insert_with(StringMap::new).insert(common::WHISPER_STREAM_STATE.to_owned(), stream.clone());
        }

        if stream.starts_with("presence-") {
            state.get_or_insert_with(StringMap::new).insert(common::PRESENCE_STREAM_STATE.to_owned(), stream.clone());

            // The join event comes from the channel state set by the executor.
            let presence_data = env.map(|e| e.get_channel_state_field(identifier, "channel_data")).unwrap_or_default();
            if !presence_data.is_empty() {
                match decode_user_presence(&presence_data) {
                    Ok(event) => presence_event = Some(event),
                    Err(e) => return error_outcome(e.message),
                }
            }

            if let Some(broker) = &self.broker {
                let info = match broker.presence_info(&stream, None) {
                    Ok(info) => info,
                    Err(e) => return error_outcome(format!("failed to load presence info, cause: {}", e.message)),
                };

                let mut pusher_info = PusherPresenceInfo {
                    count: info.total,
                    ids: vec![String::new(); info.total],
                    hash: Default::default(),
                };
                for (i, r) in info.records.iter().enumerate() {
                    // Records beyond the total are appended.
                    match pusher_info.ids.get_mut(i) {
                        Some(slot) => slot.clone_from(&r.id),
                        None => pusher_info.ids.push(r.id.clone()),
                    }
                    pusher_info.hash.insert(r.id.clone(), r.info.clone());
                }

                // Add the current presence if missing
                if let Some(event) = &presence_event
                    && !pusher_info.hash.contains_key(&event.id)
                {
                    pusher_info.ids.push(event.id.clone());
                    pusher_info.hash.insert(event.id.clone(), event.info.clone());
                    pusher_info.count += 1;
                }

                confirmation.message =
                    Some(Value::String(gojson::to_string(&PresenceConfirmation { presence: pusher_info })));
            }
        }

        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                transmissions: vec![gojson::to_string(&confirmation)],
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

/// Verifies `private-`/`presence-` subscription signatures before passing commands to
/// the application executor (upstream `pusher.Executor`).
pub struct Executor {
    app: Arc<dyn NodeExecutor>,
    verifier: Verifier,
}

impl Executor {
    pub fn new(app: Arc<dyn NodeExecutor>, verifier: Verifier) -> Self {
        Self { app, verifier }
    }

    /// Checks the signature of a `private-`/`presence-` subscription and
    /// returns the channel state it gives the subscription (none for a public
    /// channel).
    fn verify_private_channel(&self, s: &Session, msg: &Message) -> Result<Option<StringMap>, String> {
        let channel = identifier_to_channel(&msg.identifier).map_err(|e| e.0)?;

        // The controller refuses cache channels, signed or not (D-204).
        if !requires_authorization(&channel) || is_cache_channel(&channel) {
            return Ok(None);
        }

        let data = msg
            .data
            .as_ref()
            .and_then(|d| d.downcast_ref::<PusherSubscriptionData>())
            .ok_or_else(|| "missing auth data".to_owned())?;

        let sid = s.get_id();
        let presence = channel.starts_with("presence-");
        let verified = if presence {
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
            state.insert("channel_data".to_owned(), data.channel_data.clone());
        }
        Ok(Some(state))
    }
}

impl NodeExecutor for Executor {
    fn is_inline(&self, msg: &Message) -> bool {
        msg.command != "subscribe" && msg.data.is_none() && self.app.is_inline(msg)
    }

    fn handle_command(&self, session: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        if msg.command == "subscribe" {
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
    let executor: Arc<dyn NodeExecutor> =
        Arc::new(Executor::new(node.weak() as Arc<dyn NodeExecutor>, Verifier::new(&conf.app_key, &conf.secret)));
    let presence_interval = Duration::from_millis(u64::try_from(presence_ttl.saturating_mul(500)).unwrap_or(0));
    let ws_config = ws_config.clone();

    Arc::new(move |conn: ws::WsConnection, info: server::RequestInfo, callback: ws::SessionCallback| {
        let mut opts = vec![
            SessionOption::Encoder(Arc::new(Encoder::new())),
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
fn query_pairs(query: &str) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    match cabby_core::gourl::parse_query(query) {
        (pairs, None) => Some(pairs),
        (_, Some(_)) => None,
    }
}

/// The string a REST request's signature covers: the method, the decoded
/// path and every query parameter but `auth_signature`, keys lowercased and
/// sorted, as `key=value` joined by `&`, unescaped (D-205).
pub(crate) fn string_to_sign(method: &http::Method, path: &[u8], pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut params: Vec<(Vec<u8>, &[u8])> = pairs
        .iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), v.as_slice()))
        .filter(|(k, _)| k != b"auth_signature")
        .collect();
    params.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = [method.as_str().as_bytes(), b"\n", path, b"\n"].concat();
    for (i, (k, v)) in params.iter().enumerate() {
        if i > 0 {
            out.push(b'&');
        }
        out.extend_from_slice(k);
        out.push(b'=');
        out.extend_from_slice(v);
    }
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
        const TY: &str = "pusher.PusherEvent";
        let value = parse_json(body)?;
        // `null` is a decode error (D-030).
        let obj = go_struct(&value, TY)?.ok_or_else(|| encode_error("event is null"))?;
        let channels = match go_field(obj, "channels") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(items)) => items
                .iter()
                .map(|v| match v {
                    Value::String(s) => Ok(s.clone()),
                    Value::Null => Ok(String::new()),
                    other => Err(encode_error(format!(
                        "json: cannot unmarshal {} into Go struct field {TY}.channels of type string",
                        json_kind(other)
                    ))),
                })
                .collect::<Result<_, _>>()?,
            Some(other) => {
                return Err(encode_error(format!(
                    "json: cannot unmarshal {} into Go struct field {TY}.channels of type []string",
                    json_kind(other)
                )));
            }
        };
        Ok(PusherEvent {
            name: go_string_field(obj, "name", TY)?,
            data: go_string_field(obj, "data", TY)?,
            channels,
            channel: go_string_field(obj, "channel", TY)?,
            socket_id: go_string_field(obj, "socket_id", TY)?,
            info: go_string_field(obj, "info", TY)?,
        })
    }

    /// The channels the event goes to: `channel`, or else `channels`.
    pub(crate) fn targets(&self) -> &[String] {
        if self.channel.is_empty() { &self.channels } else { std::slice::from_ref(&self.channel) }
    }

    /// A 400 for an event with more than [`MAX_EVENT_CHANNELS`] channels (D-205).
    fn check_channels(&self) -> Result<(), ApiResponse> {
        let n = self.targets().len();
        if n <= MAX_EVENT_CHANNELS {
            return Ok(());
        }
        log(Level::Debug, "Pusher event has too many channels", &[Attr::new("size", LogValue::Int(n as i64))]);
        Err(ApiResponse::bad_request(format!("Too many channels ({n} > {MAX_EVENT_CHANNELS})")))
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

/// Local Pusher subscriptions available to the HTTP Query API.
pub trait ChannelQuery: Send + Sync {
    /// Occupied channels starting with `prefix` and their subscription counts.
    fn occupied_channels(&self, prefix: &str) -> Vec<(String, usize)>;
    /// Number of Pusher subscriptions to this channel.
    fn channel_subscription_count(&self, channel: &str) -> usize;
}

/// Reads Pusher subscriptions from a single node.
pub struct NodeChannelQuery(pub Arc<Node>);

impl ChannelQuery for NodeChannelQuery {
    fn occupied_channels(&self, prefix: &str) -> Vec<(String, usize)> {
        self.0.hub().matching_stream_counts(
            |stream| stream.starts_with(prefix),
            |stream| {
                let matcher = PusherIdentifierMatcher::new(stream);
                move |id: &str| matcher.matches(id)
            },
        )
    }

    fn channel_subscription_count(&self, channel: &str) -> usize {
        self.0.hub().stream_identifier_count(channel, &channel_to_identifier(channel))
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
}

impl Endpoint {
    /// Whether the endpoint's requests have a body (the `POST` endpoints).
    fn has_body(&self) -> bool {
        matches!(self, Self::Events | Self::BatchEvents)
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
type BodyResult = Result<Vec<u8>, u16>;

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

    /// Sets the source of local subscriptions. Without one, all channels are unoccupied.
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

        // The decoded keys and values, as bytes.
        let Some(pairs) = query_pairs(uri.query().unwrap_or_default()) else {
            log(Level::Debug, "invalid query", &[]);
            return Err(401);
        };
        // Every recognized parameter must appear at most once and in exact
        // lowercase so the signed string and handler cannot disagree.
        let single_param = |key: &str| -> Result<Vec<u8>, u16> {
            let mut matches = pairs.iter().filter(|(k, _)| k.eq_ignore_ascii_case(key.as_bytes()));
            match (matches.next(), matches.next()) {
                (None, _) => Ok(Vec::new()),
                (Some((k, v)), None) if k == key.as_bytes() => Ok(v.clone()),
                _ => {
                    log(
                        Level::Debug,
                        "invalid or duplicate query parameter",
                        &[Attr::new("key", LogValue::String(key.to_owned()))],
                    );
                    Err(401)
                }
            }
        };
        let key = single_param("auth_key")?;
        let auth_timestamp = single_param("auth_timestamp")?;
        let auth_version = single_param("auth_version")?;
        // D-205: exactly one `auth_signature`, as the only key `string_to_sign`
        // leaves out whatever its case.
        let mut signatures = pairs.iter().filter(|(k, _)| k.eq_ignore_ascii_case(b"auth_signature"));
        let signature = match (signatures.next(), signatures.next()) {
            (Some((k, v)), None) if k == b"auth_signature" => v.clone(),
            _ => {
                log(Level::Debug, "not exactly one auth_signature", &[]);
                return Err(401);
            }
        };

        // D-205: the application's key, and the one version Pusher defines.
        if key != self.conf.app_key.as_bytes() {
            log(Level::Debug, "invalid auth_key", &[Attr::new("key", LogValue::String(text(&key)))]);
            return Err(401);
        }
        if auth_version != AUTH_VERSION.as_bytes() {
            log(
                Level::Debug,
                "unsupported auth_version",
                &[Attr::new("version", LogValue::String(text(&auth_version)))],
            );
            return Err(401);
        }

        let Some(ts) = std::str::from_utf8(&auth_timestamp).ok().and_then(|t| t.parse::<i64>().ok()) else {
            log(
                Level::Debug,
                "invalid auth_timestamp",
                &[Attr::new("timestamp", LogValue::String(text(&auth_timestamp)))],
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
                    Attr::new("timestamp", LogValue::String(text(&auth_timestamp))),
                    Attr::new("delta", LogValue::Int(delta)),
                ],
            );
            return Err(401);
        }

        // Verify the signature before reading the body: body_md5 is a part of the signed
        // string, so the request is authenticated without materializing the body.
        if !self.verifier.verify_bytes(&string_to_sign(method, &path, &pairs), &signature) {
            return Err(401);
        }

        // D-205: a body is read only when the signature covers its digest.
        let body_md5 = single_param("body_md5")?;
        if endpoint.has_body() && body_md5.is_empty() {
            log(Level::Debug, "body_md5 is missing", &[]);
            return Err(401);
        }

        let (filter_by_prefix, info) = match endpoint {
            Endpoint::Channels => (single_param("filter_by_prefix")?, single_param("info")?),
            Endpoint::Channel(_) => (Vec::new(), single_param("info")?),
            _ => (Vec::new(), Vec::new()),
        };
        Ok(Authorized { endpoint, body_md5, filter_by_prefix, info })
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
            _ => None,
        }
    }

    /// Body checks and the endpoint itself.
    fn complete(
        &self,
        auth: Authorized,
        body: impl FnOnce(u64) -> BodyResult,
        closed: Option<&tokio_util::sync::CancellationToken>,
    ) -> ApiResponse {
        let Authorized { endpoint, body_md5, filter_by_prefix, info } = auth;
        match endpoint {
            Endpoint::Channels => ApiResponse::json(self.get_channels(&filter_by_prefix, &info, closed)),
            Endpoint::Channel(channel) => ApiResponse::json(self.get_channel(&channel, &info)),
            Endpoint::Users(channel) => self.handle_get_users(&channel),
            Endpoint::Events | Endpoint::BatchEvents => {
                let body = match self.verify_post_body(&body_md5, body(self.body_limit())) {
                    Ok(body) => body,
                    Err(res) => return res,
                };
                if matches!(endpoint, Endpoint::BatchEvents) {
                    return self.handle_batch_events(&body);
                }
                self.handle_events(&body)
            }
        }
    }

    fn verify_post_body(&self, body_md5: &[u8], read: BodyResult) -> Result<Vec<u8>, ApiResponse> {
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
        let actual_md5 = hex(&md5::Md5::digest(&body));
        if actual_md5.as_bytes() != body_md5 {
            log(
                Level::Debug,
                "body_md5 mismatch",
                &[
                    Attr::new("expected", LogValue::String(text(body_md5))),
                    Attr::new("actual", LogValue::String(actual_md5)),
                ],
            );
            return Err(ApiResponse::status(401));
        }

        Ok(body)
    }

    fn subscription_count(&self, channel: &str) -> usize {
        self.query.as_ref().map_or(0, |query| query.channel_subscription_count(channel))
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

    fn attributes(
        &self,
        channel: &str,
        info: Info,
        count: Option<usize>,
        fail_on_presence_error: bool,
    ) -> Result<ChannelAttributes, ApiResponse> {
        let subscription_count =
            info.subscription_count.then(|| count.unwrap_or_else(|| self.subscription_count(channel)));
        let user_count = if info.user_count && channel.starts_with("presence-") {
            let options = PresenceInfoOptions { return_records: false };
            match self.broker.presence_info(channel, Some(&options)) {
                Ok(presence) => Some(presence.total),
                Err(err) => {
                    log(
                        Level::Debug,
                        "failed to get presence info",
                        &[
                            Attr::new("channel", LogValue::String(channel.to_owned())),
                            Attr::new("error", LogValue::String(err.message)),
                        ],
                    );
                    if fail_on_presence_error {
                        return Err(ApiResponse::status(500));
                    }
                    None
                }
            }
        } else {
            None
        };
        Ok(ChannelAttributes { occupied: None, subscription_count, user_count })
    }

    fn get_channels(
        &self,
        prefix: &[u8],
        raw: &[u8],
        closed: Option<&tokio_util::sync::CancellationToken>,
    ) -> Result<Channels, ApiResponse> {
        let prefix =
            std::str::from_utf8(prefix).map_err(|_| ApiResponse::bad_request("Invalid filter_by_prefix".into()))?;
        let info = self.query_info(raw, prefix, "filter_by_prefix")?;
        let mut result = Channels::default();
        if let Some(query) = &self.query {
            for (channel, count) in query.occupied_channels(prefix) {
                if info.user_count && closed.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                    return Err(ApiResponse::status(499));
                }
                if count > 0 {
                    let attrs = self.attributes(&channel, info, Some(count), true)?;
                    result.channels.insert(channel, attrs);
                }
            }
        }
        Ok(result)
    }

    fn get_channel(&self, channel: &[u8], raw: &[u8]) -> Result<ChannelAttributes, ApiResponse> {
        let channel = std::str::from_utf8(channel).map_err(|_| ApiResponse::bad_request("Invalid channel".into()))?;
        let info = self.query_info(raw, channel, "channel")?;
        let count = self.subscription_count(channel);
        let mut attrs = self.attributes(channel, info, Some(count), true)?;
        attrs.occupied = Some(count > 0);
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

    fn publish_validated_event(&self, event: &PusherEvent, info: Info) -> Channels {
        self.broadcast_event(event);
        let mut result = Channels::default();
        for channel in event.targets() {
            if !result.channels.contains_key(channel) {
                let attrs = self.attributes(channel, info, None, false).unwrap_or_default();
                result.channels.insert(channel.clone(), attrs);
            }
        }
        result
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

    fn handle_events(&self, body: &[u8]) -> ApiResponse {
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
        ApiResponse::json(Ok(self.publish_validated_event(&event, info)))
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
        for item in &events {
            match PusherEvent::decode(&serde_json::to_vec(item).unwrap_or_default()) {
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

    fn validate_batch_infos(&self, events: &[PusherEvent]) -> Result<Vec<Info>, ApiResponse> {
        let mut infos = Vec::with_capacity(events.len());
        for event in events {
            if !event.info.is_empty() && event.targets().len() > 1 {
                return Err(ApiResponse::bad_request("Batch events with info may name only one channel".into()));
            }
            infos.push(self.event_info(event)?);
        }
        Ok(infos)
    }

    fn publish_validated_batch(&self, events: &[PusherEvent], infos: &[Info]) -> Batch {
        for event in events {
            self.broadcast_event(event);
        }
        let mut batch = Vec::with_capacity(events.len());
        for (event, &info) in events.iter().zip(infos) {
            batch.push(match event.targets().first() {
                Some(channel) => self.attributes(channel, info, None, false).unwrap_or_default(),
                None => ChannelAttributes::default(),
            });
        }
        Batch { batch }
    }

    /// Pusher's `POST /apps/<id>/batch_events`: `{"batch": [event, ...]}`, at most
    /// [`MAX_BATCH_EVENTS`] events, each with its own `channel`, `name`, `data` and
    /// optional `socket_id`. Upstream has no batch endpoint: it decodes the batch as a
    /// single event without channels, broadcasts nothing and answers 200 (D-057).
    fn handle_batch_events(&self, body: &[u8]) -> ApiResponse {
        let decoded = match self.decode_batch_events(body) {
            Ok(decoded) => decoded,
            Err(res) => return res,
        };
        if decoded.iter().any(|event| !event.info.is_empty()) {
            let infos = match self.validate_batch_infos(&decoded) {
                Ok(infos) => infos,
                Err(res) => return res,
            };
            return ApiResponse::json(Ok(self.publish_validated_batch(&decoded, &infos)));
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
            let msg = StreamMessage {
                stream: channel.clone(),
                data: data.clone(),
                meta: (!event.socket_id.is_empty())
                    .then(|| StreamMessageMetadata { exclude_socket: event.socket_id.clone(), ..Default::default() }),
                ..Default::default()
            };

            // Upstream ignores the result.
            let _ = self.handler.handle_stream_message(msg);
        }
    }

    fn handle_get_users(&self, channel: &[u8]) -> ApiResponse {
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

        let info = match self.broker.presence_info(channel, None) {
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
                        Ok(_) => Ok(buf),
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

    async fn complete_post(self: Arc<Self>, auth: Authorized, read: BodyResult) -> ApiResponse {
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
                if info.user_count && event.targets().iter().any(|ch| ch.starts_with("presence-")) {
                    return self
                        .run_blocking(move |api| ApiResponse::json(Ok(api.publish_validated_event(&event, info))))
                        .await;
                }
                ApiResponse::json(Ok(self.publish_validated_event(&event, info)))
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
                let needs_presence = decoded.iter().zip(&infos).any(|(event, info)| {
                    info.user_count && event.targets().first().is_some_and(|ch| ch.starts_with("presence-"))
                });
                if needs_presence {
                    return self
                        .run_blocking(move |api| ApiResponse::json(Ok(api.publish_validated_batch(&decoded, &infos))))
                        .await;
                }
                ApiResponse::json(Ok(self.publish_validated_batch(&decoded, &infos)))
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
                    Ok(bytes) => Ok(bytes.to_vec()),
                    Err(server::BodyError::TooLarge(_)) => Err(413),
                    Err(server::BodyError::Read(_)) => {
                        // Go closes a connection whose request body failed.
                        headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
                        Err(422)
                    }
                };
                self.complete_post(auth, read).await
            }
            Ok(auth) => {
                // Channel and presence queries may scan local state or wait for the broker.
                self.run_blocking(move |api| api.complete(auth, |_| Ok(Vec::new()), closed.as_ref())).await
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
