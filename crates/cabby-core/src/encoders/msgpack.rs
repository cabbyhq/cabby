//! MessagePack for Action Cable envelopes and Protobuf message bodies.
//! Maps have string keys. Binary values become arrays of bytes in the JSON
//! data model, which has no separate byte-string type.

use std::borrow::Cow;

use serde_json::{Map, Number, Value};

use super::{EncodeError, EncodedMessageJson, Encoder, Message, Reply, SentFrame};
use crate::gojson::canonical;

const MAX_DEPTH: usize = 128;
// Bound the expansion of tiny values even if the WebSocket size limit is disabled.
const MAX_VALUES: usize = 262_144;

#[derive(Debug, Clone, Copy, Default)]
pub struct MsgpackEncoder;

impl Encoder for MsgpackEncoder {
    fn id(&self) -> String {
        self.id_str().into_owned()
    }

    fn id_str(&self) -> Cow<'_, str> {
        Cow::Borrowed("msgpack")
    }

    fn encode(&self, msg: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
        let Some((reply, data)) = msg.as_reply().and_then(|r| Some((r, r.broadcast.as_ref()?))) else {
            return encode(&msg.to_json_value()).map(SentFrame::binary);
        };
        // A broadcast: the reply's other fields around the data, packed once
        // for the broadcast, where the map's sorted keys put `message`.
        let rest = Reply { broadcast: None, message: None, ..reply.clone() }.to_json_value();
        let fields = rest.as_object().ok_or_else(|| EncodeError("a reply is a map".into()))?;
        let mut out = Vec::with_capacity(data.json().len() + 96);
        write_len(&mut out, fields.len() + 1, 0x80, 0xde)?;
        let mut data = Some(data);
        for (key, item) in fields {
            if key.as_str() > MESSAGE
                && let Some(data) = data.take()
            {
                write_str(&mut out, MESSAGE)?;
                out.extend_from_slice(data.msgpack()?);
            }
            write_str(&mut out, key)?;
            write_value(&mut out, item, MAX_DEPTH - 1)?;
        }
        if let Some(data) = data {
            write_str(&mut out, MESSAGE)?;
            out.extend_from_slice(data.msgpack()?);
        }
        Ok(SentFrame::binary(out))
    }

    fn encode_transmission(&self, msg: &str) -> Result<SentFrame, EncodeError> {
        encode_text(msg).map(SentFrame::binary)
    }

    fn decode(&self, payload: &[u8]) -> Result<Message, EncodeError> {
        let value = decode(payload)?;
        if !value.is_object() {
            return Err(EncodeError("expected a MessagePack command map".into()));
        }
        Message::from_value(value).map_err(|e| EncodeError(e.0))
    }
}

const MESSAGE: &str = "message";

/// Encode JSON text as its value would be: a map's keys sorted (a repeated
/// key keeps its last value), each number by its text ([`encode_json`]).
pub(crate) fn encode_text(text: &str) -> Result<Vec<u8>, EncodeError> {
    match canonical::canonical(text) {
        Some(json) => encode_json(&json),
        None if text.trim_matches([' ', '\n', '\t', '\r']) == "null" => Ok(vec![0xc0]),
        // The failure `serde_json` reports for text that is not JSON.
        None => Err(EncodeError(match serde_json::from_str::<Value>(text) {
            Err(e) => e.to_string(),
            Ok(_) => "invalid JSON".to_owned(),
        })),
    }
}

/// Encode canonical JSON ([`canonical`]) without building its value, in one
/// pass over the text: maps keep its key order, and a number is an integer
/// when its text is one (so `-0` is the integer zero), a float otherwise.
pub fn encode_json(json: &str) -> Result<Vec<u8>, EncodeError> {
    let mut out = Vec::with_capacity(json.len());
    let mut text = Text { json, at: 0 };
    text.value(&mut out, MAX_DEPTH)?;
    if text.at == json.len() { Ok(out) } else { Err(not_canonical()) }
}

fn not_canonical() -> EncodeError {
    EncodeError("JSON text that is not canonical".into())
}

/// Canonical JSON text being encoded, and how far it has been read.
struct Text<'a> {
    json: &'a str,
    at: usize,
}

impl<'a> Text<'a> {
    fn peek(&self) -> Option<u8> {
        self.json.as_bytes().get(self.at).copied()
    }

    /// Reads the string at the cursor.
    fn string(&mut self) -> Result<std::borrow::Cow<'a, str>, EncodeError> {
        let end = canonical::string_end(self.json, self.at);
        let token = self.json.get(self.at..end).ok_or_else(not_canonical)?;
        self.at = end;
        canonical::string_content(token).ok_or_else(not_canonical)
    }

    /// Encodes the value at the cursor. Every step moves the cursor or
    /// fails, whatever the text.
    fn value(&mut self, out: &mut Vec<u8>, depth: usize) -> Result<(), EncodeError> {
        match self.peek().ok_or_else(not_canonical)? {
            b'"' => write_str(out, &self.string()?)?,
            open @ (b'{' | b'[') => {
                let depth = descend(depth)?;
                let (close, fix, tag16) = if open == b'{' { (b'}', 0x80, 0xde) } else { (b']', 0x90, 0xdc) };
                let header = out.len();
                out.push(fix);
                self.at += 1;
                let mut len = 0;
                while self.peek() != Some(close) {
                    // Past the comma between two items.
                    self.at += usize::from(len > 0);
                    if open == b'{' {
                        write_str(out, &self.string()?)?;
                        // Past the colon.
                        self.at += 1;
                    }
                    self.value(out, depth)?;
                    len += 1;
                }
                self.at += 1;
                set_len(out, header, len, tag16)?;
            }
            b't' => self.literal(out, 0xc3, 4),
            b'f' => self.literal(out, 0xc2, 5),
            b'n' => self.literal(out, 0xc0, 4),
            _ => {
                let rest = self.json.get(self.at..).ok_or_else(not_canonical)?;
                let len = rest.find([',', ']', '}']).unwrap_or(rest.len());
                write_number_text(out, &rest[..len])?;
                self.at += len;
            }
        }
        Ok(())
    }

    fn literal(&mut self, out: &mut Vec<u8>, byte: u8, len: usize) {
        out.push(byte);
        self.at += len;
    }
}

/// Sets the length of the map or array whose items were written after its
/// one-byte header at `at`: the short form holds up to 15 items, a longer
/// header takes its place otherwise.
fn set_len(out: &mut Vec<u8>, at: usize, len: usize, tag16: u8) -> Result<(), EncodeError> {
    if len < 16 {
        out[at] |= len as u8;
        return Ok(());
    }
    let mut header = Vec::with_capacity(5);
    write_len(&mut header, len, 0, tag16)?;
    out.splice(at..=at, header);
    Ok(())
}

fn write_number_text(out: &mut Vec<u8>, text: &str) -> Result<(), EncodeError> {
    if let Ok(n) = text.parse::<u64>() {
        write_u64(out, n);
    } else if let Ok(n) = text.parse::<i64>() {
        write_i64(out, n);
    } else {
        let f = text.parse::<f64>().ok().filter(|f| f.is_finite()).ok_or_else(non_finite)?;
        tagged(out, 0xcb, &f.to_be_bytes());
    }
    Ok(())
}

/// Encode one JSON value, retaining the full signed and unsigned integer ranges.
pub fn encode(value: &Value) -> Result<Vec<u8>, EncodeError> {
    let mut out = Vec::new();
    write_value(&mut out, value, MAX_DEPTH)?;
    Ok(out)
}

fn write_value(out: &mut Vec<u8>, value: &Value, depth: usize) -> Result<(), EncodeError> {
    match value {
        Value::Null => out.push(0xc0),
        Value::Bool(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
        Value::Number(n) => write_number(out, n)?,
        Value::String(s) => write_str(out, s)?,
        Value::Array(items) => {
            let depth = descend(depth)?;
            write_len(out, items.len(), 0x90, 0xdc)?;
            for item in items {
                write_value(out, item, depth)?;
            }
        }
        Value::Object(map) => {
            let depth = descend(depth)?;
            write_len(out, map.len(), 0x80, 0xde)?;
            for (key, item) in map {
                write_str(out, key)?;
                write_value(out, item, depth)?;
            }
        }
    }
    Ok(())
}

fn tagged(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
    out.push(tag);
    out.extend_from_slice(bytes);
}

fn write_u64(out: &mut Vec<u8>, n: u64) {
    match n {
        0..=127 => out.push(n as u8),
        128..=255 => tagged(out, 0xcc, &[n as u8]),
        256..=65535 => tagged(out, 0xcd, &(n as u16).to_be_bytes()),
        65536..=0xffff_ffff => tagged(out, 0xce, &(n as u32).to_be_bytes()),
        _ => tagged(out, 0xcf, &n.to_be_bytes()),
    }
}

fn write_i64(out: &mut Vec<u8>, n: i64) {
    match n {
        -32.. => out.push(n as u8),
        -128.. => tagged(out, 0xd0, &[n as u8]),
        -32768.. => tagged(out, 0xd1, &(n as i16).to_be_bytes()),
        -2147483648.. => tagged(out, 0xd2, &(n as i32).to_be_bytes()),
        _ => tagged(out, 0xd3, &n.to_be_bytes()),
    }
}

fn write_number(out: &mut Vec<u8>, n: &Number) -> Result<(), EncodeError> {
    if let Some(n) = n.as_u64() {
        write_u64(out, n);
    } else if let Some(n) = n.as_i64() {
        write_i64(out, n);
    } else {
        let f = n.as_f64().filter(|f| f.is_finite()).ok_or_else(non_finite)?;
        tagged(out, 0xcb, &f.to_be_bytes());
    }
    Ok(())
}

fn non_finite() -> EncodeError {
    EncodeError("non-finite MessagePack number".into())
}

fn write_str(out: &mut Vec<u8>, s: &str) -> Result<(), EncodeError> {
    match s.len() {
        0..=31 => out.push(0xa0 | s.len() as u8),
        32..=255 => tagged(out, 0xd9, &[s.len() as u8]),
        len => write_len(out, len, 0xa0, 0xda)?,
    }
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn write_len(out: &mut Vec<u8>, len: usize, fix: u8, tag16: u8) -> Result<(), EncodeError> {
    if len < 16 {
        out.push(fix | len as u8);
    } else if let Ok(n) = u16::try_from(len) {
        tagged(out, tag16, &n.to_be_bytes());
    } else {
        let n = u32::try_from(len).map_err(|_| EncodeError("MessagePack length exceeds u32".into()))?;
        tagged(out, tag16 + 1, &n.to_be_bytes());
    }
    Ok(())
}

fn descend(depth: usize) -> Result<usize, EncodeError> {
    depth.checked_sub(1).ok_or_else(|| EncodeError("MessagePack nesting limit exceeded".into()))
}

/// Decode exactly one value, rejecting truncated, unsupported and trailing data.
pub fn decode(input: &[u8]) -> Result<Value, EncodeError> {
    let mut decoder = Decoder { input, budget: MAX_VALUES };
    let value = decoder.value(MAX_DEPTH)?;
    if !decoder.input.is_empty() {
        return Err(EncodeError("trailing MessagePack bytes".into()));
    }
    Ok(value)
}

struct Decoder<'a> {
    input: &'a [u8],
    budget: usize,
}

fn eof() -> EncodeError {
    EncodeError("unexpected end of MessagePack input".into())
}

impl<'a> Decoder<'a> {
    fn bytes(&mut self, len: usize) -> Result<&'a [u8], EncodeError> {
        let (bytes, rest) = self.input.split_at_checked(len).ok_or_else(eof)?;
        self.input = rest;
        Ok(bytes)
    }

    fn read<const N: usize>(&mut self) -> Result<[u8; N], EncodeError> {
        self.bytes(N)?.try_into().map_err(|_| eof())
    }

    fn charge(&mut self, count: usize) -> Result<(), EncodeError> {
        self.budget =
            self.budget.checked_sub(count).ok_or_else(|| EncodeError("MessagePack value limit exceeded".into()))?;
        Ok(())
    }

    fn len(&mut self, tag: u8) -> Result<usize, EncodeError> {
        Ok(match tag {
            0x80..=0x9f => (tag & 15) as usize,
            0xa0..=0xbf => (tag & 31) as usize,
            0xc4 | 0xd9 => self.read::<1>()?[0] as usize,
            0xc5 | 0xda | 0xdc | 0xde => u16::from_be_bytes(self.read()?) as usize,
            _ => u32::from_be_bytes(self.read()?) as usize,
        })
    }

    fn string(&mut self, tag: u8) -> Result<String, EncodeError> {
        if !matches!(tag, 0xa0..=0xbf | 0xd9..=0xdb) {
            return Err(EncodeError("expected a MessagePack string key".into()));
        }
        let len = self.len(tag)?;
        std::str::from_utf8(self.bytes(len)?).map(str::to_owned).map_err(|e| EncodeError(e.to_string()))
    }

    fn value(&mut self, depth: usize) -> Result<Value, EncodeError> {
        self.charge(1)?;
        let [tag] = self.read()?;
        Ok(match tag {
            0x00..=0x7f | 0xe0..=0xff => Value::from(tag as i8),
            0xc0 => Value::Null,
            0xc2 | 0xc3 => Value::Bool(tag == 0xc3),
            0xcc => Value::from(self.read::<1>()?[0]),
            0xcd => Value::from(u16::from_be_bytes(self.read()?)),
            0xce => Value::from(u32::from_be_bytes(self.read()?)),
            0xcf => Value::from(u64::from_be_bytes(self.read()?)),
            0xd0 => Value::from(i8::from_be_bytes(self.read()?)),
            0xd1 => Value::from(i16::from_be_bytes(self.read()?)),
            0xd2 => Value::from(i32::from_be_bytes(self.read()?)),
            0xd3 => Value::from(i64::from_be_bytes(self.read()?)),
            0xca | 0xcb => {
                let f = if tag == 0xca {
                    f32::from_be_bytes(self.read()?) as f64
                } else {
                    f64::from_be_bytes(self.read()?)
                };
                Value::Number(Number::from_f64(f).ok_or_else(non_finite)?)
            }
            0xa0..=0xbf | 0xd9..=0xdb => Value::String(self.string(tag)?),
            0xc4..=0xc6 => {
                descend(depth)?;
                let len = self.len(tag)?;
                let bytes = self.bytes(len)?;
                self.charge(len)?;
                Value::Array(bytes.iter().copied().map(Value::from).collect())
            }
            0x90..=0x9f | 0xdc | 0xdd => {
                let depth = descend(depth)?;
                let len = self.len(tag)?;
                if len > self.input.len() {
                    return Err(eof());
                }
                let mut items = Vec::new();
                for _ in 0..len {
                    items.push(self.value(depth)?);
                }
                Value::Array(items)
            }
            0x80..=0x8f | 0xde | 0xdf => {
                let depth = descend(depth)?;
                let len = self.len(tag)?;
                if len > self.input.len() / 2 {
                    return Err(eof());
                }
                let mut map = Map::new();
                for _ in 0..len {
                    self.charge(1)?;
                    let [key_tag] = self.read()?;
                    let key = self.string(key_tag)?;
                    if map.contains_key(&key) {
                        return Err(EncodeError("duplicate MessagePack map key".into()));
                    }
                    map.insert(key, self.value(depth)?);
                }
                Value::Object(map)
            }
            0xc1 => return Err(EncodeError("reserved MessagePack marker".into())),
            0xc7..=0xc9 | 0xd4..=0xd8 => return Err(EncodeError("unsupported MessagePack extension".into())),
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::common::{DisconnectMessage, FrameType, PingMessage, Reply};

    fn round_trip(value: Value, tag: u8) {
        let bytes = encode(&value).unwrap();
        assert_eq!(bytes[0], tag);
        assert_eq!(decode(&bytes).unwrap(), value);
    }

    #[test]
    fn scalar_widths_and_compound_values() {
        for (n, tag) in [
            (0, 0),
            (127, 127),
            (128, 0xcc),
            (255, 0xcc),
            (256, 0xcd),
            (65535, 0xcd),
            (65536, 0xce),
            (u32::MAX as u64, 0xce),
            (u32::MAX as u64 + 1, 0xcf),
            (u64::MAX, 0xcf),
        ] {
            round_trip(n.into(), tag);
        }
        for (n, tag) in [
            (-1, 0xff),
            (-32, 0xe0),
            (-33, 0xd0),
            (-128, 0xd0),
            (-129, 0xd1),
            (-32768, 0xd1),
            (-32769, 0xd2),
            (i32::MIN as i64, 0xd2),
            (i32::MIN as i64 - 1, 0xd3),
            (i64::MIN, 0xd3),
        ] {
            round_trip(n.into(), tag);
        }
        round_trip(json!(-1.25), 0xcb);
        assert_eq!(decode(&[0xca, 0x3f, 0xc0, 0, 0]).unwrap(), json!(1.5));
        round_trip(json!({"👍":[true,false,null,[],{},{"x":1.75}]}), 0x81);
        for (len, tag) in [(0, 0xa0), (31, 0xbf), (32, 0xd9), (255, 0xd9), (256, 0xda), (65535, 0xda), (65536, 0xdb)] {
            round_trip("x".repeat(len).into(), tag);
        }
        for (len, array, map) in [(15, 0x9f, 0x8f), (16, 0xdc, 0xde), (65536, 0xdd, 0xdf)] {
            round_trip(Value::Array(vec![Value::Null; len]), array);
            round_trip(Value::Object((0..len).map(|n| (n.to_string(), Value::Null)).collect()), map);
        }
        for header in [&[0xc4, 2][..], &[0xc5, 0, 2], &[0xc6, 0, 0, 0, 2]] {
            assert_eq!(decode(&[header, &[0, 255]].concat()).unwrap(), json!([0, 255]));
        }
    }

    #[test]
    fn truncated_invalid_and_excessive_inputs() {
        let value = json!({"room":["test",true,123456789,-40,1.25]});
        let bytes = encode(&value).unwrap();
        for len in 0..bytes.len() {
            assert!(decode(&bytes[..len]).is_err());
        }
        for tag in [0xc6, 0xdb, 0xdd, 0xdf] {
            assert_eq!(decode(&[tag, 255, 255, 255, 255]), Err(eof()));
        }
        for bytes in [
            &[0xc0, 0][..],
            &[0xc1],
            &[0x81, 0, 0],
            &[0xa1, 255],
            &[0xc7],
            &[0xd4],
            &[0xca, 127, 128, 0, 0],
            &[0xcb, 127, 248, 0, 0, 0, 0, 0, 0],
        ] {
            assert!(decode(bytes).is_err(), "{bytes:?}");
        }
        let mut deep = vec![0x91; MAX_DEPTH];
        deep.push(0);
        let value = decode(&deep).unwrap();
        assert_eq!(encode(&value).unwrap(), deep);
        assert!(encode(&Value::Array(vec![value])).is_err());
        deep.insert(0, 0x91);
        assert!(decode(&deep).is_err());
        let mut bin = Vec::with_capacity(MAX_VALUES + 5);
        bin.push(0xc6);
        bin.extend_from_slice(&(MAX_VALUES as u32).to_be_bytes());
        bin.resize(MAX_VALUES + 5, 0);
        assert!(decode(&bin).is_err());
        // Duplicate map keys are rejected.
        assert!(decode(b"\x82\xa1a\x01\xa1a\x02").is_err());
        assert!(MsgpackEncoder.decode(b"\x82\xa7command\x01\xa7command\xa9subscribe").is_err());
        assert!(MsgpackEncoder.decode(&[0xc0]).is_err());
        assert!(MsgpackEncoder.decode(b"\x81\xa7command\x01").is_err());
    }

    #[test]
    fn commands_use_json_field_rules() {
        // @anycable/msgpack-encoder 0.5.0
        let whisper = b"\x83\xa7command\xa7whisper\xaaidentifier\xa4room\xa4data\x81\xa4text\xa2hi";
        assert_eq!(
            MsgpackEncoder.decode(whisper).unwrap(),
            Message::from_json(br#"{"command":"whisper","identifier":"room","data":{"text":"hi"}}"#).unwrap()
        );
        for input in [
            json!({"Command":"message","identifier":"room","data":"{\"action\":\"speak\"}"}),
            json!({"command":"join","presence":{"id":"bob","type":"join","info":{"x":0.1}},"unknown":false}),
            json!({"command":"subscribe","history":{"since":-1,"streams":{"abc":{"offset":u64::MAX,"epoch":"e"}}}}),
            json!({"command":"whisper","data":{"x":[null,42,0.125]}}),
        ] {
            assert_eq!(
                MsgpackEncoder.decode(&encode(&input).unwrap()).unwrap(),
                Message::from_json(input.to_string().as_bytes()).unwrap()
            );
        }
    }

    #[test]
    fn binary_replies_and_transmissions() {
        assert_eq!(MsgpackEncoder.id(), "msgpack");
        let reply = Reply {
            identifier: "room".into(),
            message: Some(json!({"hi":1})),
            sid: "id--token".into(),
            restored: true,
            restored_ids: vec!["room".into()],
            epoch: "e".into(),
            offset: 2,
            stream_id: "room".into(),
            ..Default::default()
        };
        let ping = PingMessage { kind: "ping".into(), message: Some(json!(1700000000)) };
        let disconnect = DisconnectMessage::new("remote", false);
        for msg in [&reply as &dyn EncodedMessageJson, &ping, &disconnect] {
            let frame = MsgpackEncoder.encode(msg).unwrap();
            assert_eq!(frame.frame_type, FrameType::Binary);
            assert_eq!(decode(&frame.payload).unwrap(), msg.to_json_value());
            assert_eq!(frame, MsgpackEncoder.encode_transmission(&msg.to_json_value().to_string()).unwrap());
        }
        assert!(MsgpackEncoder.encode_transmission("{").is_err());
    }
}
