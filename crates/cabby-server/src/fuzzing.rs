//! Entry points for the fuzz harness (`crates/cabby-fuzz-harness`): thin
//! wrappers around wire parsers that are private to this crate. Built with the
//! `fuzzing` feature (and in this crate's tests) only; not part of the public
//! API.

use cabby_core::common::{Message, PresenceEvent};

/// The URL of a connection request as the application receives it: without
/// the session restore credential (`sid=<...>--<...>`).
pub fn without_restore_credential(url: &str) -> String {
    crate::server::without_restore_credential(url.to_owned())
}

/// What cutting bytes into WebSocket frames gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameScan {
    /// The bytes read before the end of the input or the error.
    pub delivered: usize,
    /// The protocol error found, with gorilla/websocket's text.
    pub error: Option<String>,
    /// The close frame received: its code (1005 without one) and text.
    pub close: Option<(u16, String)>,
}

/// Cuts client bytes, read in `chunks`, into frames until the end of the input or a
/// protocol error.
pub fn scan_frames(chunks: Vec<Vec<u8>>) -> FrameScan {
    let (delivered, error, close) = crate::ws::reader_fuzzing::scan_reads(chunks);
    FrameScan { delivered, error, close }
}

/// Frames cut in one call: the protocol error with the number of bytes
/// before the offending frame, and the close frame received (code and text).
pub type FrameScanOnce = (Result<(), (usize, String)>, Option<(u16, String)>);

/// Cuts `data` into frames in one call.
pub fn scan_frames_once(data: &[u8]) -> FrameScanOnce {
    crate::ws::reader_fuzzing::scan_once(data)
}

/// What a WebSocket server reads from client bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebSocketRead {
    /// The messages read, with their opcode (1 text, 2 binary, 9 ping, 10
    /// pong) and payload.
    pub messages: Vec<(u8, Vec<u8>)>,
    /// How reading ended: `close <code> "<text>"`, `websocket: <protocol
    /// error>`, another read error, or `eof`.
    pub end: String,
}

/// Reads client bytes, cut in `chunks`, as the WebSocket endpoint does, with the limits
/// of the `[ws]` settings with this `max_message_size`.
pub fn read_websocket(chunks: Vec<Vec<u8>>, max_message_size: i64) -> WebSocketRead {
    let limits = crate::ws::read_limits(&crate::ws::Config { max_message_size, ..crate::ws::Config::new() });
    let (messages, end) = crate::ws::reader_fuzzing::read_messages(chunks, limits);
    WebSocketRead { messages, end }
}

/// The presence of a Pusher subscription's `channel_data`.
pub fn decode_user_presence(raw: &str) -> Result<PresenceEvent, String> {
    crate::pusher::decode_user_presence(raw).map_err(|e| e.to_string())
}

/// The string a Pusher REST request's signature covers.
pub fn pusher_string_to_sign(method: &http::Method, path: &[u8], pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    crate::pusher::string_to_sign(method, path, pairs)
}

/// The channels a Pusher REST event (the `POST .../events` body) goes to.
pub fn pusher_event_targets(body: &[u8]) -> Result<Vec<String>, String> {
    crate::pusher::PusherEvent::decode(body).map(|event| event.targets().to_vec()).map_err(|e| e.0)
}

/// The subscribe command of an SSE `GET` request, if any.
pub fn sse_subscribe_command(req: &crate::sse::Request, streams_channel: &str) -> Result<Option<Message>, String> {
    crate::sse::subscribe_command_from_get_request(req, streams_channel).map_err(|e| e.0)
}

/// The subscribe commands of an SSE `POST` body.
pub fn sse_subscribe_commands(body: &[u8]) -> Result<Vec<Message>, String> {
    crate::sse::subscribe_commands_from_post_body(body).map_err(|e| e.0)
}

/// Go `strconv.ParseUint(s, 10, 64)`, with Go's error text.
pub fn parse_uint(s: &str) -> Result<u64, String> {
    crate::sse::parse_uint(s)
}

/// Appends `data` as the value of an SSE `data:` field.
pub fn write_sse_data(out: &mut Vec<u8>, data: &[u8]) {
    crate::sse::write_sse_data(out, data);
}

/// The offset and the rest of a Durable Streams `<offset>\n<rest>` frame.
pub fn ds_split_frame(frame: &[u8]) -> Option<(&str, &[u8])> {
    crate::ds::split_frame(frame)
}

/// The offset and epoch of a Durable Streams `<offset>::<epoch>`.
pub fn ds_frame_position(offset: &str) -> Option<(u64, &str)> {
    crate::ds::frame_position(offset)
}
