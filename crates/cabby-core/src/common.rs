//! Session and RPC result types (upstream package `common`).
//!
//! Go pointer fields that distinguish *absent* from *empty* (`*map[string]string`,
//! nil maps in results) are `Option`s here, so translated tests can observe the
//! difference.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::logger::{self, Attr, CompactValue, LogValue, LogValuer};

mod json;

pub type StringMap = HashMap<String, String>;

/// Outcome of an RPC call as seen by the server (upstream `common.SUCCESS` etc.).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Status {
    #[default]
    Success,
    Failure,
    Error,
}

impl Status {
    /// Upstream `StatusName`.
    pub fn name(self) -> &'static str {
        match self {
            Status::Success => "success",
            Status::Failure => "failure",
            Status::Error => "error",
        }
    }
}

/// Underlying HTTP connection data plus connection/channel state for RPC calls.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct SessionEnv {
    pub url: Arc<str>,
    pub headers: Option<Arc<StringMap>>,
    pub identifiers: String,
    pub connection_state: Option<StringMap>,
    /// Per-channel state keyed by channel identifier.
    pub channel_states: Option<HashMap<String, StringMap>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StreamMessageMetadata {
    pub exclude_socket: String,
    pub broadcast_type: String,
    pub transient: bool,
    /// The message is a whisper (Cabby): the hub delivers it only to the
    /// subscriptions that take whispers on its stream. Between servers a
    /// whisper is the [`WHISPER_COMMAND`] carrying the message, or the
    /// message itself with [`StreamMessageMetadata::whisper_compat_0_5`]
    /// ([`crate::pubsub::stream_publication`]); its JSON has `"whisper": true`
    /// in the metadata, a key Cabby 0.5 servers ignore.
    pub whisper: bool,
    /// A whisper to publish between servers as the message itself, the form
    /// Cabby 0.5 servers deliver (to every subscriber of the stream), rather
    /// than as the [`WHISPER_COMMAND`] (`--whisper_compat_0_5`). Not a JSON
    /// field.
    pub whisper_compat_0_5: bool,
    /// The sequence number of a presence announcement recorded by a broker
    /// shared by several nodes (D-143, [`crate::broker::DeliveredPresence`]);
    /// 0 for none.
    pub presence_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StreamMessage {
    pub stream: String,
    pub data: String,
    pub meta: Option<StreamMessageMetadata>,
    pub offset: u64,
    pub epoch: String,
}

impl StreamMessageMetadata {
    /// Socket exclusions may be copied from a resumable welcome. Keep the
    /// public ID only, including its last hyphen if it ends with one.
    pub fn excluded_sid(&self) -> &str {
        bare_sid(&self.exclude_socket)
    }

    pub fn strip_restore_token(&mut self) {
        self.exclude_socket.truncate(self.excluded_sid().len());
    }
}

fn bare_sid(value: &str) -> &str {
    let Some((id, _)) = value.rsplit_once("--") else { return value };
    id.split_once("--").map_or(id, |(bare, _)| bare)
}

impl StreamMessage {
    /// The size of a queued clone, including its text and metadata.
    pub(crate) fn queued_bytes(&self) -> usize {
        let meta = self.meta.as_ref().map_or(0, |m| m.exclude_socket.len() + m.broadcast_type.len());
        std::mem::size_of::<Self>() + self.stream.len() + self.data.len() + self.epoch.len() + meta
    }

    pub fn strip_restore_token(&mut self) {
        if let Some(meta) = self.meta.as_mut() {
            meta.strip_restore_token();
        }
    }
}

/// Result of a connect RPC.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ConnectResult {
    /// JWT expiration in Unix seconds, when supplied by the identifier.
    pub expires_at: Option<i64>,
    pub identifier: String,
    pub transmissions: Vec<String>,
    pub broadcasts: Vec<StreamMessage>,
    pub cstate: Option<StringMap>,
    pub istate: Option<StringMap>,
    pub disconnect_interest: i32,
    pub status: Status,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct PresenceEvent {
    pub kind: String,
    /// Upstream decodes `info` as JSON and falls back to the raw text as a string
    /// (Go `interface{}`), which this models exactly: the fallback is `Value::String`.
    pub info: Option<serde_json::Value>,
    pub id: String,
}

/// Result of a command (subscribe/unsubscribe/message) RPC.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct CommandResult {
    pub stop_all_streams: bool,
    pub disconnect: bool,
    pub streams: Vec<String>,
    pub stopped_streams: Vec<String>,
    pub transmissions: Vec<String>,
    pub broadcasts: Vec<StreamMessage>,
    pub cstate: Option<StringMap>,
    pub istate: Option<StringMap>,
    pub presence: Option<PresenceEvent>,
    pub disconnect_interest: i32,
    pub status: Status,
}

// --- added for identity, streams, broker, api ---
//
// Mirrors of upstream `common` definitions these packages use, plus the
// `node.Controller` interface (placed here because identity and streams, which
// live in `cabby-core`, implement or wrap it; `cabby_server::node::Controller`
// re-exports it as the canonical name).

/// Channel state key carrying the whisper stream (upstream `WHISPER_STREAM_STATE`).
pub const WHISPER_STREAM_STATE: &str = "$w";
/// Channel state key carrying the presence stream (upstream `PRESENCE_STREAM_STATE`).
pub const PRESENCE_STREAM_STATE: &str = "$p";
/// Channel state key set (to [`PRESENCE_SET_BY_APPLICATION`]) once one of the
/// application's answers joins the subscription to presence: from then on the
/// subscription's presence is set by the application's answers, and the
/// client's own `join` and `leave` commands for it are refused.
pub const PRESENCE_SET_BY_APPLICATION_STATE: &str = "$pa";
/// The value of [`PRESENCE_SET_BY_APPLICATION_STATE`].
pub const PRESENCE_SET_BY_APPLICATION: &str = "1";

/// Presence event types (upstream `PresenceJoinType` etc.).
pub const PRESENCE_JOIN_TYPE: &str = "join";
pub const PRESENCE_LEAVE_TYPE: &str = "leave";
pub const PRESENCE_INFO_TYPE: &str = "info";

/// Presence information for a stream (upstream `common.PresenceInfo`).
/// `records` is omitted from JSON when empty (Go `omitempty`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PresenceInfo {
    /// `"info"` when built by upstream `NewPresenceInfo`; omitted from JSON when empty.
    pub kind: String,
    pub total: usize,
    pub records: Vec<PresenceEvent>,
}

/// A command for other nodes (upstream `common.RemoteCommandMessage`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RemoteCommandMessage {
    pub command: String,
    /// Raw JSON payload (Go `json.RawMessage`), kept as written.
    pub payload: String,
}

/// An error returned by a controller or identifier (Go `error`), compared by message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ControllerError {
    pub message: String,
}

impl ControllerError {
    pub fn new(message: impl Into<String>) -> Self {
        Self { message: message.into() }
    }
}

/// A Go `(*T, error)` pair: upstream controllers may return a result *and* an
/// error (e.g. a rejection transmission alongside the failure), or neither.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome<T> {
    pub result: Option<T>,
    pub error: Option<ControllerError>,
}

/// Executes connection and channel commands (upstream `node.Controller`).
///
/// Upstream methods also take a `context.Context`; cancellation is not part of
/// these signatures yet. `env` is a Go pointer that callers may pass as nil.
pub trait Controller: Send + Sync {
    fn start(&self) -> Result<(), ControllerError>;
    fn shutdown(&self) -> Result<(), ControllerError>;
    fn authenticate(&self, sid: &str, env: Option<&SessionEnv>) -> Outcome<ConnectResult>;
    fn subscribe(&self, sid: &str, env: Option<&SessionEnv>, ids: &str, channel: &str) -> Outcome<CommandResult>;
    fn unsubscribe(&self, sid: &str, env: Option<&SessionEnv>, ids: &str, channel: &str) -> Outcome<CommandResult>;
    fn perform(
        &self,
        sid: &str,
        env: Option<&SessionEnv>,
        ids: &str,
        channel: &str,
        data: &str,
    ) -> Outcome<CommandResult>;
    fn disconnect(
        &self,
        sid: &str,
        env: Option<&SessionEnv>,
        ids: &str,
        subscriptions: &[String],
    ) -> Result<(), ControllerError>;
}

// --- Session env operations -------------------------------------------------

impl SessionEnv {
    /// Upstream `NewSessionEnv`: empty connection and channel state maps.
    pub fn new(url: &str, headers: Option<StringMap>) -> Self {
        SessionEnv {
            url: url.into(),
            headers: headers.map(Arc::new),
            identifiers: String::new(),
            connection_state: Some(StringMap::new()),
            channel_states: Some(HashMap::new()),
        }
    }

    /// Snapshot for one command. Only Disconnect needs every channel's state.
    pub fn for_channel(&self, id: &str) -> Self {
        Self {
            url: self.url.clone(),
            headers: self.headers.clone(),
            identifiers: self.identifiers.clone(),
            connection_state: self.connection_state.clone(),
            channel_states: self.channel_states.as_ref().map(|states| {
                states.get(id).map(|state| HashMap::from([(id.to_owned(), state.clone())])).unwrap_or_default()
            }),
        }
    }

    /// Adds or rewrites keys; an empty value removes the key.
    pub fn merge_connection_state(&mut self, other: &StringMap) {
        merge_state(self.connection_state.get_or_insert_with(StringMap::new), other);
    }

    /// Adds or rewrites keys of one channel's state; an empty value removes the key.
    pub fn merge_channel_state(&mut self, id: &str, other: &StringMap) {
        let states = self.channel_states.get_or_insert_with(HashMap::new);
        if !states.contains_key(id) {
            states.insert(id.to_owned(), StringMap::new());
        }
        if let Some(state) = states.get_mut(id) {
            merge_state(state, other);
        }
    }

    /// The field of a channel's state (`""` when missing).
    pub fn get_channel_state_field(&self, id: &str, field: &str) -> String {
        self.channel_states
            .as_ref()
            .and_then(|states| states.get(id))
            .and_then(|state| state.get(field))
            .cloned()
            .unwrap_or_default()
    }

    /// The field of the connection state (`""` when missing).
    pub fn get_connection_state_field(&self, field: &str) -> String {
        self.connection_state.as_ref().and_then(|state| state.get(field)).cloned().unwrap_or_default()
    }

    /// Drops one channel's state (upstream `RemoveChannelState`).
    pub fn remove_channel_state(&mut self, id: &str) {
        if let Some(states) = self.channel_states.as_mut() {
            states.remove(id);
        }
    }

    /// Adds a header, creating the headers map if needed (upstream `SetHeader`).
    pub fn set_header(&mut self, key: &str, val: &str) {
        Arc::make_mut(self.headers.get_or_insert_default()).insert(key.to_owned(), val.to_owned());
    }
}

/// Go `MergeConnectionState` / `MergeChannelState`: an empty value removes the key.
fn merge_state(state: &mut StringMap, other: &StringMap) {
    for (k, v) in other {
        if v.is_empty() {
            state.remove(k);
        } else if let Some(cur) = state.get_mut(k) {
            cur.clone_from(v);
        } else {
            state.insert(k.clone(), v.clone());
        }
    }
}

// --- Client messages --------------------------------------------------------

/// A stream position known to the client.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistoryPosition {
    pub epoch: String,
    pub offset: u64,
}

/// History request of a subscribe command.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistoryRequest {
    /// UTC timestamp in milliseconds.
    pub since: i64,
    pub streams: HashMap<String, HistoryPosition>,
}

/// A JSON decoding failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(pub String);

impl Message {
    /// Decodes a client message from its JSON form (upstream `json.Unmarshal`).
    ///
    /// As in Go, field names match case-insensitively, unknown fields are ignored,
    /// `null` leaves a field unset, and numbers inside `data` and `presence.info`
    /// (Go `interface{}`) are decoded as `float64`.
    pub fn from_json(raw: &[u8]) -> Result<Message, DecodeError> {
        json::decode_message(raw)
    }
}

/// A broadcast's data as its subscribers receive it: the `message` of their
/// replies, encoded once and shared by every reply of the broadcast.
///
/// Upstream decodes stream data with `UseNumber` and encodes it again: keys
/// come out sorted and each number keeps its text. This holds that JSON as
/// text ([`crate::gojson::canonical`]), so no value is built for it, and data
/// that is not JSON (or is `null`) as the JSON string upstream sends instead.
#[derive(Clone)]
pub struct BroadcastData(std::sync::Arc<EncodedData>);

struct EncodedData {
    json: Box<str>,
    /// The MessagePack form, made when the first binary encoder asks for it.
    msgpack: std::sync::OnceLock<Result<Vec<u8>, crate::encoders::EncodeError>>,
}

impl BroadcastData {
    /// The data of a stream message (upstream `ToReplyFor`: `json.Valid`, then
    /// a `UseNumber` decode; `null` decodes to nil and is sent as a string too).
    pub fn new(data: &str) -> Self {
        match crate::gojson::canonical::canonical(data) {
            Some(json) => Self::encoded(json.into()),
            None => Self::encoded(crate::gojson::to_string(data).into()),
        }
    }

    /// [`BroadcastData::new`] of data the caller is done with: canonical JSON
    /// is kept without a copy.
    pub fn from_string(data: String) -> Self {
        if crate::gojson::canonical::is_canonical(&data) {
            Self::encoded(data.into())
        } else {
            let json = match crate::gojson::canonical::encode(&data) {
                Some(encoded) => encoded,
                None => crate::gojson::to_string(&data),
            };
            Self::encoded(json.into())
        }
    }

    fn encoded(json: Box<str>) -> Self {
        Self(std::sync::Arc::new(EncodedData { json, msgpack: std::sync::OnceLock::new() }))
    }

    /// The message as Go JSON.
    pub fn json(&self) -> &str {
        &self.0.json
    }

    /// The message when it is a string (data that was a JSON string, or was not JSON).
    pub fn as_str(&self) -> Option<std::borrow::Cow<'_, str>> {
        crate::gojson::canonical::string_content(self.json())
    }

    /// The JSON of the member `key` when the message is an object.
    pub fn member(&self, key: &str) -> Option<&str> {
        crate::gojson::canonical::member(self.json(), key)
    }

    /// Whether the message is a JSON object.
    pub fn is_object(&self) -> bool {
        self.json().starts_with('{')
    }

    /// The message as a value, for logs and for encoders that take values: its
    /// numbers are read as `serde_json` reads them, not kept as text.
    pub fn to_value(&self) -> serde_json::Value {
        serde_json::from_str(self.json()).unwrap_or_else(|_| serde_json::Value::String(self.json().to_owned()))
    }

    /// The message as MessagePack, encoded once for the broadcast.
    pub fn msgpack(&self) -> Result<&[u8], crate::encoders::EncodeError> {
        match self.0.msgpack.get_or_init(|| crate::encoders::msgpack::encode_json(self.json())) {
            Ok(packed) => Ok(packed),
            Err(e) => Err(e.clone()),
        }
    }
}

impl PartialEq for BroadcastData {
    fn eq(&self, other: &Self) -> bool {
        self.json() == other.json()
    }
}

impl std::fmt::Debug for BroadcastData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("BroadcastData").field(&self.json()).finish()
    }
}

/// An outgoing client message (upstream `common.Reply`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Reply {
    pub kind: String,
    pub identifier: String,
    /// Arbitrary JSON (`None`: absent). A broadcast's message is in
    /// [`Reply::broadcast`] instead.
    pub message: Option<serde_json::Value>,
    /// The message of a broadcast ([`StreamMessage::to_reply_for`]), encoded
    /// already; it takes the place of [`Reply::message`]. Read either through
    /// [`Reply::has_message`], [`Reply::write_message_json`],
    /// [`Reply::message_text`] and [`Reply::message_value`].
    pub broadcast: Option<BroadcastData>,
    pub presence: Option<PresenceEvent>,
    pub reason: String,
    pub reconnect: bool,
    pub stream_id: String,
    pub epoch: String,
    pub offset: u64,
    pub sid: String,
    pub restored: bool,
    pub restored_ids: Vec<String>,
}

impl Reply {
    /// Decodes a transmission into a reply (upstream `json.Unmarshal(raw, &reply)`):
    /// Go's rules as for [`Message::from_json`]; `message` numbers become `float64`.
    pub fn from_json(raw: &[u8]) -> Result<Reply, DecodeError> {
        json::decode_reply(raw)
    }
}

impl Reply {
    /// The answer to a client's ping (upstream `handleClientPing`).
    pub fn pong() -> Self {
        Self { kind: PONG_TYPE.to_owned(), ..Default::default() }
    }

    /// Whether the reply has a message: a value other than `null`, or a
    /// broadcast's data.
    pub fn has_message(&self) -> bool {
        self.broadcast.is_some() || self.message.as_ref().is_some_and(|v| !v.is_null())
    }

    /// Appends the message as Go JSON; `null` without one.
    pub fn write_message_json(&self, out: &mut Vec<u8>) {
        match &self.broadcast {
            Some(data) => out.extend_from_slice(data.json().as_bytes()),
            None => crate::gojson::write(out, &self.message),
        }
    }

    /// The message as text: a string as it is, any other value as Go JSON
    /// (`null` without a message).
    pub fn message_text(&self) -> String {
        match (&self.broadcast, &self.message) {
            (Some(data), _) => data.as_str().map_or_else(|| data.json().to_owned(), |s| s.into_owned()),
            (None, Some(serde_json::Value::String(s))) => s.clone(),
            (None, other) => crate::gojson::to_string(other),
        }
    }

    /// The message as a value (a broadcast's: [`BroadcastData::to_value`]).
    pub fn message_value(&self) -> Option<std::borrow::Cow<'_, serde_json::Value>> {
        match &self.broadcast {
            Some(data) => Some(std::borrow::Cow::Owned(data.to_value())),
            None => self.message.as_ref().map(std::borrow::Cow::Borrowed),
        }
    }
}

impl StreamMessage {
    /// Builds the client reply for a subscription identifier. The data is sent as
    /// JSON when valid (each number with its text), otherwise as a string.
    pub fn to_reply_for(&self, identifier: &str) -> Reply {
        self.to_reply_with(identifier, BroadcastData::new(&self.data))
    }

    /// [`StreamMessage::to_reply_for`] with the message's data encoded already:
    /// the replies of one broadcast share it.
    pub fn to_reply_with(&self, identifier: &str, data: BroadcastData) -> Reply {
        // Only include the stream if offset/epoch is present.
        let stream_id = if self.epoch.is_empty() { String::new() } else { self.stream.clone() };

        Reply {
            identifier: identifier.to_owned(),
            broadcast: Some(data),
            stream_id,
            offset: self.offset,
            epoch: self.epoch.clone(),
            ..Reply::default()
        }
    }
}

/// Upstream `ConfirmationMessage`.
pub fn confirmation_message(identifier: &str) -> String {
    json::typed_identifier_message(CONFIRMED_TYPE, identifier)
}

/// Upstream `RejectionMessage`.
pub fn rejection_message(identifier: &str) -> String {
    json::typed_identifier_message(REJECTED_TYPE, identifier)
}

// --- Pub/sub messages -------------------------------------------------------

// `RemoteCommandMessage` is defined above (shared with identity/streams/broker).

/// Payload of a remote disconnect command.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RemoteDisconnectMessage {
    pub identifier: String,
    pub reconnect: bool,
}

/// The remote command a whisper travels in between servers (Cabby): its
/// payload is the whisper's stream message. A receiving server delivers it
/// only to the subscriptions that take whispers on the stream; a server that
/// does not know the command delivers it to nobody.
pub const WHISPER_COMMAND: &str = "whisper";

impl RemoteCommandMessage {
    pub fn to_remote_disconnect_message(&self) -> Result<RemoteDisconnectMessage, DecodeError> {
        json::decode_remote_disconnect(self.payload.as_bytes())
    }

    /// The [`WHISPER_COMMAND`] carrying `msg`.
    pub fn whisper(msg: &StreamMessage) -> Self {
        Self { command: WHISPER_COMMAND.to_owned(), payload: crate::gojson::to_string(msg) }
    }

    /// Whispers arrive as raw JSON. Normalize their socket exclusion before
    /// passing the payload on to subscribers. Do not relay malformed whispers.
    pub fn normalize_whisper(&mut self) -> Result<(), DecodeError> {
        if self.command == WHISPER_COMMAND {
            let PubSubMessage::Stream(msg) = json::decode_pub_sub_message(self.payload.as_bytes())? else {
                return Err(DecodeError("a whisper's payload is not a stream message".into()));
            };
            self.payload = crate::gojson::to_string(&msg);
        }
        Ok(())
    }

    /// The stream message of a [`WHISPER_COMMAND`], marked as a whisper.
    pub fn to_whisper_message(&self) -> Result<StreamMessage, DecodeError> {
        match pub_sub_message_from_json(self.payload.as_bytes())? {
            PubSubMessage::Stream(mut msg) => {
                msg.meta.get_or_insert_with(StreamMessageMetadata::default).whisper = true;
                Ok(msg)
            }
            _ => Err(DecodeError("a whisper's payload is not a stream message".to_owned())),
        }
    }
}

/// A decoded pub/sub publication (upstream returns one of these as `interface{}`).
#[derive(Debug, Clone, PartialEq)]
pub enum PubSubMessage {
    Stream(StreamMessage),
    Batch(Vec<StreamMessage>),
    RemoteCommand(RemoteCommandMessage),
}

/// Upstream `PubSubMessageFromJSON`.
///
/// Tries, in order: a stream message with a stream, a batch whose first message has
/// a stream, and a remote command with a command.
pub fn pub_sub_message_from_json(raw: &[u8]) -> Result<PubSubMessage, DecodeError> {
    json::decode_pub_sub_message(raw)
}

// --- Log values -------------------------------------------------------------

/// A channel identifier (or a string containing one) shown with signed stream
/// digests masked (upstream `filteredIdentifier`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilteredIdentifier {
    val: String,
}

impl FilteredIdentifier {
    /// The identifier with signed stream digests masked (upstream `String()`).
    pub fn filtered(&self) -> String {
        if logger::LogFilter::global().enabled { mask_signed_stream_digests(&self.val) } else { self.val.clone() }
    }
}

impl LogValuer for FilteredIdentifier {
    fn log_value(&self) -> LogValue {
        LogValue::String(self.filtered())
    }
}

/// Upstream `FilteredIdentifier`.
pub fn filtered_identifier(identifier: &str) -> FilteredIdentifier {
    FilteredIdentifier { val: identifier.to_owned() }
}

/// Signed streams (Turbo Streams, CableReady, AnyCable signed streams) have the form
/// `<data>--<digest>` with a hex HMAC digest. Upstream masks every leftmost,
/// non-overlapping match of `--([0-9a-fA-F]{32,})`, which also covers escaped
/// identifiers (e.g. inside confirmation messages). A hand-written scan does the same
/// without a regex engine.
fn mask_signed_stream_digests(val: &str) -> String {
    const MIN_DIGEST: usize = 32;
    let bytes = val.as_bytes();
    let mut out: Option<String> = None;
    let mut last = 0;
    let mut i = 0;
    while i + 1 < bytes.len() {
        if bytes[i] == b'-' && bytes[i + 1] == b'-' {
            let start = i + 2;
            let end = start + bytes[start..].iter().take_while(|b| b.is_ascii_hexdigit()).count();
            if end - start >= MIN_DIGEST {
                let buf = out.get_or_insert_with(|| String::with_capacity(val.len()));
                buf.push_str(&val[last..start]);
                buf.push_str(&logger::mask_value(&val[start..end]));
                last = end;
                i = end;
                continue;
            }
        }
        i += 1;
    }
    match out {
        Some(mut buf) => {
            buf.push_str(&val[last..]);
            buf
        }
        None => val.to_owned(),
    }
}

/// Transmissions masked and truncated for logs (upstream `filteredTransmissions`).
pub fn filtered_transmissions(transmissions: &[String]) -> Vec<CompactValue> {
    transmissions.iter().map(|msg| logger::compact_value(&filtered_identifier(msg).filtered())).collect()
}

fn log_list<T: LogValuer>(values: &[T]) -> LogValue {
    LogValue::List(values.iter().map(LogValuer::log_value).collect())
}

fn compact_list(values: &[String]) -> LogValue {
    LogValue::List(values.iter().map(|v| logger::compact_value(v).log_value()).collect())
}

/// Upstream `logger.FilteredMap(state)`: only the (sorted) keys are shown.
fn filtered_state(state: Option<&StringMap>) -> LogValue {
    let sorted: Option<BTreeMap<String, String>> =
        state.map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect());
    logger::filtered_map(sorted.as_ref()).log_value()
}

impl LogValuer for CommandResult {
    fn log_value(&self) -> LogValue {
        LogValue::Group(vec![
            Attr::new("status", LogValue::String(self.status.name().to_owned())),
            Attr::new("streams", compact_list(&self.streams)),
            Attr::new("transmissions", log_list(&filtered_transmissions(&self.transmissions))),
            Attr::new("stopped_streams", compact_list(&self.stopped_streams)),
            Attr::new("stop_all_streams", LogValue::Bool(self.stop_all_streams)),
            Attr::new("broadcasts", log_list(&self.broadcasts)),
            Attr::new("disconnect", LogValue::Bool(self.disconnect)),
            Attr::new("disconnect_interest", LogValue::Int(self.disconnect_interest.into())),
            Attr::new("cstate", filtered_state(self.cstate.as_ref())),
            Attr::new("istate", filtered_state(self.istate.as_ref())),
        ])
    }
}

impl LogValuer for ConnectResult {
    fn log_value(&self) -> LogValue {
        LogValue::Group(vec![
            Attr::new("status", LogValue::String(self.status.name().to_owned())),
            Attr::new("transmissions", log_list(&filtered_transmissions(&self.transmissions))),
            Attr::new("broadcasts", log_list(&self.broadcasts)),
            Attr::new("identifier", LogValue::String(self.identifier.clone())),
            Attr::new("disconnect_interest", LogValue::Int(self.disconnect_interest.into())),
            Attr::new("cstate", filtered_state(self.cstate.as_ref())),
            Attr::new("istate", filtered_state(self.istate.as_ref())),
        ])
    }
}

impl LogValuer for StreamMessage {
    fn log_value(&self) -> LogValue {
        let mut attrs = vec![
            Attr::new("stream", LogValue::String(self.stream.clone())),
            Attr::new("data", logger::compact_value(&self.data).log_value()),
        ];
        if !self.epoch.is_empty() {
            attrs.push(Attr::new("offset", LogValue::Uint(self.offset)));
            attrs.push(Attr::new("epoch", LogValue::String(self.epoch.clone())));
        }
        if let Some(meta) = &self.meta {
            let meta = vec![Attr::new("exclude_socket", LogValue::String(meta.excluded_sid().to_owned()))];
            attrs.push(Attr::new("meta", LogValue::Group(meta)));
        }
        LogValue::Group(attrs)
    }
}

fn json_any(v: &Option<serde_json::Value>) -> logger::AnyValue {
    logger::AnyValue::Json(v.clone().unwrap_or(serde_json::Value::Null))
}

/// Go `%+v` of a `HistoryRequest` value (`{Since:0 Streams:map[]}`; map keys sorted).
fn history_plus_v(h: &HistoryRequest) -> String {
    let mut streams: Vec<_> = h.streams.iter().collect();
    streams.sort_unstable_by(|a, b| a.0.cmp(b.0));
    let streams: Vec<String> =
        streams.iter().map(|(k, p)| format!("{k}:{{Epoch:{} Offset:{}}}", p.epoch, p.offset)).collect();
    format!("{{Since:{} Streams:map[{}]}}", h.since, streams.join(" "))
}

/// Renders typed message data for logs (Go `%+v` of the payload pointer), or
/// `None` for payloads of other types.
pub type TypedDataFormatter = fn(&(dyn std::any::Any + Send + Sync)) -> Option<String>;

static TYPED_DATA_FORMATTERS: std::sync::RwLock<Vec<TypedDataFormatter>> = std::sync::RwLock::new(Vec::new());

/// Registers how a protocol's typed message data ([`MessageData::Typed`]) is
/// shown in logs (upstream logs the struct pointer with `%+v`).
pub fn register_typed_data_formatter(f: TypedDataFormatter) {
    let mut all = TYPED_DATA_FORMATTERS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    if !all.contains(&f) {
        all.push(f);
    }
}

fn typed_data_text(v: &(dyn std::any::Any + Send + Sync)) -> String {
    let all = TYPED_DATA_FORMATTERS.read().unwrap_or_else(std::sync::PoisonError::into_inner);
    all.iter().find_map(|f| f(v)).unwrap_or_else(|| "<typed>".to_owned())
}

impl LogValuer for Message {
    fn log_value(&self) -> LogValue {
        let data = match &self.data {
            Some(MessageData::Json(v)) => logger::compact_any(logger::AnyValue::Json(v.clone())).log_value(),
            Some(MessageData::Typed(v)) => logger::compact_value(&typed_data_text(v.as_ref())).log_value(),
            None => logger::compact_any(logger::AnyValue::Json(serde_json::Value::Null)).log_value(),
        };
        LogValue::Group(vec![
            Attr::new("command", LogValue::String(self.command.clone())),
            Attr::new("identifier", filtered_identifier(&self.identifier).log_value()),
            Attr::new("data", data),
            Attr::new("history", LogValue::String(history_plus_v(&self.history))),
        ])
    }
}

impl LogValuer for Reply {
    fn log_value(&self) -> LogValue {
        let mut attrs = Vec::new();
        if !self.kind.is_empty() {
            attrs.push(Attr::new("type", LogValue::String(self.kind.clone())));
        }
        if !self.identifier.is_empty() {
            attrs.push(Attr::new("identifier", filtered_identifier(&self.identifier).log_value()));
        }
        if let Some(message) = self.message_value() {
            attrs.push(Attr::new(
                "message",
                logger::compact_any(logger::AnyValue::Json(message.into_owned())).log_value(),
            ));
        }
        if !self.reason.is_empty() {
            attrs.push(Attr::new("reason", LogValue::String(self.reason.clone())));
            attrs.push(Attr::new("reconnect", LogValue::Bool(self.reconnect)));
        }
        if !self.stream_id.is_empty() {
            attrs.push(Attr::new("stream_id", LogValue::String(self.stream_id.clone())));
            attrs.push(Attr::new("epoch", LogValue::String(self.epoch.clone())));
            attrs.push(Attr::new("offset", LogValue::Uint(self.offset)));
        }
        if !self.sid.is_empty() {
            attrs.push(Attr::new("sid", LogValue::String(bare_sid(&self.sid).to_owned())));
            attrs.push(Attr::new("restored", LogValue::Bool(self.restored)));
            attrs.push(Attr::new(
                "restored_ids",
                LogValue::List(self.restored_ids.iter().map(|s| LogValue::String(s.clone())).collect()),
            ));
        }
        LogValue::Group(attrs)
    }
}

impl LogValuer for DisconnectMessage {
    fn log_value(&self) -> LogValue {
        LogValue::Group(vec![
            Attr::new("type", LogValue::String(self.kind.clone())),
            Attr::new("reason", LogValue::String(self.reason.clone())),
            Attr::new("reconnect", LogValue::Bool(self.reconnect)),
        ])
    }
}

impl LogValuer for PingMessage {
    fn log_value(&self) -> LogValue {
        LogValue::Group(vec![
            Attr::new("type", LogValue::String(self.kind.clone())),
            Attr::new(
                "message",
                match &self.message {
                    // An integer timestamp (Go int64), not a decoded float64.
                    Some(serde_json::Value::Number(n)) => LogValue::String(n.to_string()),
                    other => LogValue::String(logger::plus_v(&json_any(other))),
                },
            ),
        ])
    }
}

impl LogValuer for RemoteCommandMessage {
    /// The raw payload (`json.RawMessage`) is shown as written.
    fn log_value(&self) -> LogValue {
        LogValue::Group(vec![
            Attr::new("command", LogValue::String(self.command.clone())),
            Attr::new(
                "payload",
                LogValue::String(if self.command == WHISPER_COMMAND {
                    let mut cmd = self.clone();
                    if cmd.normalize_whisper().is_ok() { cmd.payload } else { String::new() }
                } else {
                    self.payload.clone()
                }),
            ),
        ])
    }
}

impl LogValuer for RemoteDisconnectMessage {
    fn log_value(&self) -> LogValue {
        LogValue::Group(vec![
            Attr::new("ids", LogValue::String(self.identifier.clone())),
            Attr::new("reconnect", LogValue::Bool(self.reconnect)),
        ])
    }
}

impl LogValuer for PresenceEvent {
    /// Upstream has no `LogValue` here: `%+v` of the pointer.
    fn log_value(&self) -> LogValue {
        let v = logger::AnyValue::Struct(vec![
            ("Type".to_owned(), logger::AnyValue::Json(serde_json::Value::String(self.kind.clone()))),
            ("Info".to_owned(), json_any(&self.info)),
            ("ID".to_owned(), logger::AnyValue::Json(serde_json::Value::String(self.id.clone()))),
        ]);
        LogValue::String(format!("&{}", logger::plus_v(&v)))
    }
}

// --- added for pusher/sse ---
// `EncodedMessage` below is the data enum of the upstream implementors; it
// implements the `encoders::EncodedMessage` / `EncodedMessageJson` traits. The hub
// wraps it in `encoders::CachedEncodedMessage` (re-exported as `hub::EncodedMessage`).
//
// Mirrors of upstream `common` (and the `encoders.EncodedMessage` / `ws.SentFrame`
// data shapes) needed by the pusher and sse translations. Go `interface{}` payloads
// are `serde_json::Value`; nil is `None`.

/// Reply message types (upstream `common.WelcomeType` etc.).
pub const WELCOME_TYPE: &str = "welcome";
pub const PING_TYPE: &str = "ping";
pub const PONG_TYPE: &str = "pong";
pub const DISCONNECT_TYPE: &str = "disconnect";
pub const CONFIRMED_TYPE: &str = "confirm_subscription";
pub const REJECTED_TYPE: &str = "reject_subscription";
pub const PRESENCE_TYPE: &str = "presence";

/// Disconnect reason sent on shutdown (upstream `common.SERVER_RESTART_REASON`).
pub const SERVER_RESTART_REASON: &str = "server_restart";
/// Disconnect reason for sessions that sent no handshake in time (upstream `IDLE_TIMEOUT_REASON`).
pub const IDLE_TIMEOUT_REASON: &str = "idle_timeout";
/// Disconnect reason for clients that stopped answering pings (upstream `NO_PONG_REASON`).
pub const NO_PONG_REASON: &str = "no_pong";
/// Disconnect reason for clients that cannot keep up with the send queue (upstream `SLOW_CLIENT_REASON`).
pub const SLOW_CLIENT_REASON: &str = "too_slow";
/// Disconnect reason for rejected connections (upstream `UNAUTHORIZED_REASON`).
pub const UNAUTHORIZED_REASON: &str = "unauthorized";

/// More outgoing message types (upstream `common.ErrorType` etc.).
pub const ERROR_TYPE: &str = "error";
pub const HISTORY_CONFIRMED_TYPE: &str = "confirm_history";
pub const HISTORY_REJECTED_TYPE: &str = "reject_history";

impl DisconnectMessage {
    /// Upstream `NewDisconnectMessage(reason, reconnect)`.
    pub fn new(reason: &str, reconnect: bool) -> Self {
        DisconnectMessage { kind: DISCONNECT_TYPE.to_owned(), reason: reason.to_owned(), reconnect }
    }
}

/// Upstream `DisconnectionMessage(reason, reconnect)`: the JSON transmission.
pub fn disconnection_message(reason: &str, reconnect: bool) -> String {
    crate::gojson::to_string(&DisconnectMessage::new(reason, reconnect))
}

/// Server ping (upstream `common.PingMessage`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PingMessage {
    /// Go `Type`.
    pub kind: String,
    pub message: Option<serde_json::Value>,
}

impl PingMessage {
    /// A ping that carries `timestamp`: the Unix time, in the unit the server
    /// is configured for (upstream `newPingMessage`).
    pub fn at(timestamp: u64) -> Self {
        Self { kind: PING_TYPE.to_owned(), message: Some(serde_json::Value::from(timestamp)) }
    }
}

/// Server disconnect notice (upstream `common.DisconnectMessage`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DisconnectMessage {
    /// Go `Type`.
    pub kind: String,
    pub reason: String,
    pub reconnect: bool,
}

/// A message an encoder can serialize (upstream `encoders.EncodedMessage`
/// implementors: `*common.Reply`, `*common.PingMessage`, `*common.DisconnectMessage`).
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // a data mirror; boxing would only add noise at call sites
pub enum EncodedMessage {
    Reply(Reply),
    Ping(PingMessage),
    Disconnect(DisconnectMessage),
}

pub use crate::encoders::{FrameType, SentFrame};

/// Go `Message.Data interface{}`: decoded JSON, or a typed payload attached by a
/// protocol decoder (Go stores a struct pointer, e.g. `*pusher.PusherSubscriptionData`).
#[derive(Clone)]
pub enum MessageData {
    Json(serde_json::Value),
    Typed(std::sync::Arc<dyn std::any::Any + Send + Sync>),
}

impl MessageData {
    /// The typed payload if it is a `T` (Go type assertion `msg.Data.(*T)`).
    pub fn downcast_ref<T: 'static>(&self) -> Option<&T> {
        match self {
            MessageData::Typed(v) => v.downcast_ref::<T>(),
            MessageData::Json(_) => None,
        }
    }
}

impl PartialEq for MessageData {
    /// JSON payloads compare by value; typed payloads only when they are the same
    /// allocation (Go compares interface pointers the same way).
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (MessageData::Json(a), MessageData::Json(b)) => a == b,
            (MessageData::Typed(a), MessageData::Typed(b)) => std::sync::Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl std::fmt::Debug for MessageData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MessageData::Json(v) => f.debug_tuple("Json").field(v).finish(),
            MessageData::Typed(_) => f.write_str("Typed(..)"),
        }
    }
}

/// Client command (upstream `common.Message`). `data` mirrors Go's `interface{}`:
/// decoded JSON, or a typed payload attached by a protocol decoder.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Message {
    pub command: String,
    pub identifier: String,
    pub data: Option<MessageData>,
    pub history: HistoryRequest,
    pub presence: Option<PresenceEvent>,
}
// --- added for hub/pubsub/broadcast ---
// (RemoteCommandMessage, RemoteDisconnectMessage, DisconnectMessage and Reply are
// defined above.)

/// Disconnect reason used by remote (broadcast) disconnects (upstream `common.REMOTE_DISCONNECT_REASON`).
pub const REMOTE_DISCONNECT_REASON: &str = "remote";
