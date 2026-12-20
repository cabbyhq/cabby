//! Action Cable's proto3 wire schema (see @anycable/protobuf-encoder/message.proto).
//! Both versions receive Message. Only the extended protocol sends Reply.

use std::borrow::Cow;
use std::collections::HashMap;

use prost::Message as _;
use serde::{Deserialize, Deserializer, de};
use serde_json::Value;

use super::{EncodeError, EncodedMessageJson, Encoder, SentFrame, msgpack};
use crate::common::{self, HistoryPosition, Message, MessageData};

#[derive(Clone, PartialEq, prost::Message)]
struct StreamHistoryRequest {
    #[prost(string, tag = "2")]
    epoch: String,
    #[prost(int64, tag = "3")]
    offset: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct HistoryRequest {
    #[prost(int64, tag = "1")]
    since: i64,
    #[prost(map = "string, message", tag = "2")]
    streams: HashMap<String, StreamHistoryRequest>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct WireMessage {
    #[prost(int32, tag = "1")]
    kind: i32,
    #[prost(int32, tag = "2")]
    command: i32,
    #[prost(string, tag = "3")]
    identifier: String,
    // Track presence to distinguish an explicitly empty string from absent data.
    #[prost(string, optional, tag = "4")]
    data: Option<String>,
    #[prost(bytes = "vec", tag = "5")]
    message: Vec<u8>,
    #[prost(string, tag = "6")]
    reason: String,
    #[prost(bool, tag = "7")]
    reconnect: bool,
    #[prost(message, optional, tag = "8")]
    history: Option<HistoryRequest>,
}

#[derive(Clone, PartialEq, prost::Message, Deserialize)]
#[serde(default)]
struct WireReply {
    #[prost(int32, tag = "1")]
    #[serde(rename = "type", deserialize_with = "decode_type")]
    kind: i32,
    #[prost(string, tag = "2")]
    identifier: String,
    #[prost(bytes = "vec", tag = "3")]
    #[serde(deserialize_with = "pack_message")]
    message: Vec<u8>,
    #[prost(string, tag = "4")]
    reason: String,
    #[prost(bool, tag = "5")]
    reconnect: bool,
    #[prost(string, tag = "6")]
    stream_id: String,
    #[prost(string, tag = "7")]
    epoch: String,
    #[prost(int64, tag = "8")]
    offset: i64,
    #[prost(string, tag = "9")]
    sid: String,
    #[prost(bool, tag = "10")]
    restored: bool,
    #[prost(string, repeated, tag = "11")]
    restored_ids: Vec<String>,
}

// Index in this table is the proto3 Type enum value.
const TYPES: [&str; 8] = [
    "",
    common::WELCOME_TYPE,
    common::DISCONNECT_TYPE,
    common::PING_TYPE,
    common::CONFIRMED_TYPE,
    common::REJECTED_TYPE,
    common::HISTORY_CONFIRMED_TYPE,
    common::HISTORY_REJECTED_TYPE,
];

fn type_id(kind: &str) -> Result<i32, EncodeError> {
    TYPES
        .iter()
        .position(|&name| name == kind)
        .map(|id| id as i32)
        .ok_or_else(|| EncodeError("unsupported Protobuf reply type".into()))
}

fn decode_type<'de, D: Deserializer<'de>>(de: D) -> Result<i32, D::Error> {
    type_id(&String::deserialize(de)?).map_err(de::Error::custom)
}

fn pack_message<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<u8>, D::Error> {
    // From the message's text: its numbers are packed by how they are written.
    let raw = Box::<serde_json::value::RawValue>::deserialize(de)?;
    msgpack::encode_text(raw.get()).map_err(de::Error::custom)
}

impl WireReply {
    fn encode_message(msg: &dyn EncodedMessageJson) -> Result<Self, EncodeError> {
        // Broadcasts can pack the borrowed payload directly, without building a
        // second JSON tree. Pings and disconnects have the same shape as RPC transmissions.
        let Some(reply) = msg.as_reply() else {
            return serde_json::from_value(msg.to_json_value()).map_err(|e| EncodeError(e.to_string()));
        };
        if reply.presence.is_some() {
            return Err(EncodeError("Protobuf does not support presence".into()));
        }
        Ok(Self {
            kind: type_id(&reply.kind)?,
            identifier: reply.identifier.clone(),
            message: match &reply.broadcast {
                Some(data) => data.msgpack()?.to_vec(),
                None => reply.message.as_ref().map(msgpack::encode).transpose()?.unwrap_or_default(),
            },
            reason: reply.reason.clone(),
            reconnect: reply.reconnect,
            stream_id: reply.stream_id.clone(),
            epoch: reply.epoch.clone(),
            offset: i64::try_from(reply.offset).map_err(|_| EncodeError("Protobuf offset exceeds int64".into()))?,
            sid: reply.sid.clone(),
            restored: reply.restored,
            restored_ids: reply.restored_ids.clone(),
        })
    }

    fn transmission(msg: &str) -> Result<Self, EncodeError> {
        serde_json::from_str(msg).map_err(|e| EncodeError(e.to_string()))
    }

    fn base_frame(self) -> SentFrame {
        let msg = WireMessage {
            kind: self.kind,
            identifier: self.identifier,
            message: self.message,
            reason: self.reason,
            reconnect: self.reconnect,
            ..Default::default()
        };
        SentFrame::binary(msg.encode_to_vec())
    }

    fn extended_frame(self) -> SentFrame {
        SentFrame::binary(self.encode_to_vec())
    }
}

const MAX_WHISPER_DEPTH: usize = 127;

fn check_whisper_depth(value: &Value, depth: usize) -> Result<(), EncodeError> {
    match value {
        Value::Array(items) => {
            let next =
                depth.checked_sub(1).ok_or_else(|| EncodeError("Protobuf whisper nesting limit exceeded".into()))?;
            for item in items {
                check_whisper_depth(item, next)?;
            }
        }
        Value::Object(map) => {
            let next =
                depth.checked_sub(1).ok_or_else(|| EncodeError("Protobuf whisper nesting limit exceeded".into()))?;
            for item in map.values() {
                check_whisper_depth(item, next)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// The value of a structured whisper: `None` for data that is not a JSON object
/// or array, and an error for one holding a number no `float64` holds, which
/// `serde_json` refuses as it reads it.
fn whisper_value(data: &str) -> Option<Result<Value, EncodeError>> {
    if !matches!(data.trim_start().as_bytes().first(), Some(b'{' | b'[')) {
        return None;
    }
    match serde_json::from_str(data) {
        Ok(value) => Some(Ok(value)),
        Err(e) => {
            let text = crate::gojson::number_out_of_range(data.as_bytes(), &e)?;
            crate::gojson::syntax::syntax_error(data.as_bytes()).is_none().then_some(Err(EncodeError(text)))
        }
    }
}

fn decode(payload: &[u8]) -> Result<Message, EncodeError> {
    let msg = WireMessage::decode(payload).map_err(|e| EncodeError(e.to_string()))?;
    let command = match msg.command {
        1 => "subscribe",
        2 => "unsubscribe",
        3 => "message",
        4 => "history",
        5 => common::PONG_TYPE,
        6 => common::WHISPER_COMMAND,
        _ => return Err(EncodeError("unknown Protobuf command".into())),
    };
    let data = match msg.data {
        Some(s) => {
            // The JS encoder stringifies structured whispers. Perform data, by
            // contrast, is the JSON string the application expects to receive,
            // so skip JSON parsing for non-whisper commands.
            if command == common::WHISPER_COMMAND
                && let Some(value) = whisper_value(&s)
            {
                let mut value = value?;
                crate::gojson::to_go_interface(&mut value).map_err(|e| EncodeError(e.to_string()))?;
                check_whisper_depth(&value, MAX_WHISPER_DEPTH)?;
                Some(MessageData::Json(value))
            } else {
                Some(MessageData::Json(Value::String(s)))
            }
        }
        None => None,
    };
    let mut result = Message { command: command.into(), identifier: msg.identifier, data, ..Default::default() };
    if let Some(history) = msg.history {
        result.history.since = history.since;
        for (stream, position) in history.streams {
            let offset = u64::try_from(position.offset).map_err(|_| EncodeError("negative Protobuf offset".into()))?;
            result.history.streams.insert(stream, HistoryPosition { epoch: position.epoch, offset });
        }
    }
    Ok(result)
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ProtobufEncoder;

impl Encoder for ProtobufEncoder {
    fn id(&self) -> String {
        self.id_str().into_owned()
    }

    fn id_str(&self) -> Cow<'_, str> {
        Cow::Borrowed("protobuf")
    }

    fn encode(&self, msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        Ok(WireReply::encode_message(msg)?.base_frame())
    }

    fn encode_transmission(&self, msg: &str) -> Result<SentFrame, EncodeError> {
        Ok(WireReply::transmission(msg)?.base_frame())
    }

    fn decode(&self, payload: &[u8]) -> Result<Message, EncodeError> {
        decode(payload)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ProtobufExtEncoder;

impl Encoder for ProtobufExtEncoder {
    fn id(&self) -> String {
        self.id_str().into_owned()
    }

    fn id_str(&self) -> Cow<'_, str> {
        Cow::Borrowed("protobuf2")
    }

    fn encode(&self, msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        Ok(WireReply::encode_message(msg)?.extended_frame())
    }

    fn encode_transmission(&self, msg: &str) -> Result<SentFrame, EncodeError> {
        Ok(WireReply::transmission(msg)?.extended_frame())
    }

    fn decode(&self, payload: &[u8]) -> Result<Message, EncodeError> {
        decode(payload)
    }
}

/// Client side of the wire protocol for socket tests and fuzzing of embedded bodies.
#[cfg(any(feature = "test-support", feature = "fuzzing"))]
pub fn decode_protobuf_reply(payload: &[u8], extended: bool) -> Result<common::Reply, EncodeError> {
    let reply = if extended {
        WireReply::decode(payload).map_err(|e| EncodeError(e.to_string()))?
    } else {
        let msg = WireMessage::decode(payload).map_err(|e| EncodeError(e.to_string()))?;
        WireReply {
            kind: msg.kind,
            identifier: msg.identifier,
            message: msg.message,
            reason: msg.reason,
            reconnect: msg.reconnect,
            ..Default::default()
        }
    };
    let kind = usize::try_from(reply.kind)
        .ok()
        .and_then(|i| TYPES.get(i))
        .ok_or_else(|| EncodeError("unknown Protobuf type".into()))?;
    Ok(common::Reply {
        kind: (*kind).into(),
        message: (!reply.message.is_empty()).then(|| msgpack::decode(&reply.message)).transpose()?,
        identifier: reply.identifier,
        reason: reply.reason,
        reconnect: reply.reconnect,
        stream_id: reply.stream_id,
        epoch: reply.epoch,
        offset: reply.offset.try_into().map_err(|_| EncodeError("negative Protobuf offset".into()))?,
        sid: reply.sid,
        restored: reply.restored,
        restored_ids: reply.restored_ids,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::common::{DisconnectMessage, FrameType, PingMessage, Reply};

    #[test]
    fn js_commands_use_the_same_schema_in_both_versions() {
        // Generated with @anycable/protobuf-encoder 0.6.1.
        let history = b"\x10\x04\x1a\x04room\x42\x12\x08\xd2\x09\x12\x0d\x0a\x04room\x12\x05\x12\x01e\x18\x02";
        let whisper = b"\x10\x06\x1a\x04room\x22\x0d{\"text\":\"hi\"}";
        for enc in [&ProtobufEncoder as &dyn Encoder, &ProtobufExtEncoder] {
            let msg = enc.decode(history).unwrap();
            assert_eq!(msg.command, "history");
            assert_eq!(msg.identifier, "room");
            assert_eq!(msg.history.since, 1234);
            assert_eq!(msg.history.streams["room"], HistoryPosition { epoch: "e".into(), offset: 2 });
            let msg = enc.decode(whisper).unwrap();
            assert_eq!(msg.command, "whisper");
            assert_eq!(msg.data, Some(MessageData::Json(json!({"text":"hi"}))));
            let msg = enc.decode(b"\x10\x03\x22\x02{}").unwrap();
            assert_eq!(msg.data, Some(MessageData::Json(json!("{}"))));
            for (command, tag) in
                [("subscribe", 1), ("unsubscribe", 2), ("message", 3), ("history", 4), ("pong", 5), ("whisper", 6)]
            {
                assert_eq!(enc.decode(&[0x10, tag]).unwrap().command, command);
            }
            for raw in [&[][..], &[0x10, 7], &[0x10, 0x80], &[0x10, 1, 0x1a, 1, 255], &[0x42, 255, 255, 255, 255, 15]] {
                assert!(enc.decode(raw).is_err());
            }
        }
        let negative = WireMessage {
            command: 4,
            history: Some(HistoryRequest {
                since: 0,
                streams: HashMap::from([("room".into(), StreamHistoryRequest { epoch: "e".into(), offset: -1 })]),
            }),
            ..Default::default()
        };
        assert!(decode(&negative.encode_to_vec()).is_err());
        let overflow_whisper = WireMessage {
            command: 6,
            identifier: "room".into(),
            data: Some(r#"{"x":1e400}"#.into()),
            ..Default::default()
        };
        assert!(decode(&overflow_whisper.encode_to_vec()).is_err());
        let max_whisper = WireMessage {
            command: 6,
            identifier: "room".into(),
            data: Some(format!("{}0{}", "[".repeat(MAX_WHISPER_DEPTH), "]".repeat(MAX_WHISPER_DEPTH))),
            ..Default::default()
        };
        let decoded_whisper = decode(&max_whisper.encode_to_vec()).unwrap();
        let Some(MessageData::Json(body)) = decoded_whisper.data else { panic!("expected whisper json") };
        assert!(
            msgpack::MsgpackEncoder
                .encode(&Reply { identifier: "room".into(), message: Some(body), ..Default::default() })
                .is_ok()
        );
    }

    #[test]
    fn distinct_binary_envelopes_and_messagepack_bodies() {
        assert_eq!(ProtobufEncoder.id(), "protobuf");
        assert_eq!(ProtobufExtEncoder.id(), "protobuf2");
        let ping = PingMessage { kind: "ping".into(), message: Some(json!(1700000000)) };
        let disconnect = DisconnectMessage::new("bye", true);
        let reply = Reply {
            identifier: "r".into(),
            message: Some(json!({"n":42})),
            sid: "i--t".into(),
            restored: true,
            restored_ids: vec!["r".into(), "s".into()],
            epoch: "e".into(),
            offset: 2,
            stream_id: "a".into(),
            ..Default::default()
        };
        for (msg, base, ext) in [
            (
                &ping as &dyn EncodedMessageJson,
                &b"\x08\x03\x2a\x05\xce\x65\x53\xf1\x00"[..],
                &b"\x08\x03\x1a\x05\xce\x65\x53\xf1\x00"[..],
            ),
            (&disconnect, b"\x08\x02\x32\x03bye\x38\x01", b"\x08\x02\x22\x03bye\x28\x01"),
            (
                &reply,
                b"\x1a\x01r\x2a\x04\x81\xa1n\x2a",
                b"\x12\x01r\x1a\x04\x81\xa1n\x2a\x32\x01a\x3a\x01e\x40\x02\x4a\x04i--t\x50\x01\x5a\x01r\x5a\x01s",
            ),
        ] {
            for (enc, expected) in [(&ProtobufEncoder as &dyn Encoder, base), (&ProtobufExtEncoder, ext)] {
                let frame = enc.encode(msg).unwrap();
                assert_eq!(frame.frame_type, FrameType::Binary);
                assert_eq!(frame.payload.as_ref(), expected);
                assert_eq!(frame, enc.encode_transmission(&msg.to_json_value().to_string()).unwrap());
            }
        }
    }

    #[test]
    fn transmission_types_and_limits() {
        for (code, kind) in [
            (1, "welcome"),
            (2, "disconnect"),
            (3, "ping"),
            (4, "confirm_subscription"),
            (5, "reject_subscription"),
            (6, "confirm_history"),
            (7, "reject_history"),
        ] {
            let text = json!({"type":kind}).to_string();
            for enc in [&ProtobufEncoder as &dyn Encoder, &ProtobufExtEncoder] {
                assert_eq!(enc.encode_transmission(&text).unwrap().payload.as_ref(), &[8, code]);
            }
        }
        assert!(ProtobufEncoder.encode_transmission("bad").is_err());
        assert!(ProtobufExtEncoder.encode_transmission(r#"{"type":"presence"}"#).is_err());
        assert!(ProtobufExtEncoder.encode(&Reply { offset: u64::MAX, ..Default::default() }).is_err());
        assert!(ProtobufEncoder.encode(&Reply { kind: "other".into(), ..Default::default() }).is_err());
    }
}
