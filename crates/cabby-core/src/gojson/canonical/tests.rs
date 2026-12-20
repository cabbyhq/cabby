use std::borrow::Cow;

use serde_json::Value;

use super::generator::{Rng, chosen, document, recorded_documents};
use super::*;
use crate::common::{BroadcastData, Reply, StreamMessage};
use crate::encoders::{Encoder, Json, MsgpackEncoder, ProtobufEncoder, ProtobufExtEncoder, msgpack};
use crate::gojson;

/// What Cabby 1.1.0 sent for each of [`recorded_documents`], when it decoded
/// broadcast data into a `serde_json` value that kept each number's text and
/// encoded that value again. A line is the document, the reply's `message`
/// (`=`: the document itself, `!`: the document as a string) and the FNV-1a
/// hashes of the MessagePack and Protobuf frames (or `E` and the failure),
/// tab-separated, with `\x<hex>;` for characters that are not printable ASCII.
const RECORDED: &str = include_str!("recorded.tsv");

fn printable(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 || (c as u32) >= 0x7f => out.push_str(&format!("\\x{:x};", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3))
}

fn reply(data: &str) -> Reply {
    StreamMessage { stream: "s".into(), data: data.into(), ..StreamMessage::default() }.to_reply_for("id")
}

fn frame_hash(encoder: &dyn Encoder, reply: &Reply) -> String {
    match encoder.encode(reply) {
        Ok(frame) => format!("{:016x}", fnv(&frame.payload)),
        Err(e) => format!("E{}", printable(&e.0)),
    }
}

/// Every recorded document gives the bytes 1.1.0 gave: as JSON, MessagePack
/// and Protobuf, through the reply's `Serialize` impl and through the
/// encoder's direct writer.
#[test]
fn broadcast_data_is_encoded_as_in_1_1_0() {
    let docs = recorded_documents();
    let lines: Vec<&str> = RECORDED.lines().collect();
    assert_eq!(docs.len(), lines.len());
    let (mut verbatim, mut encoded, mut strings) = (0, 0, 0);
    for (doc, line) in docs.iter().zip(lines) {
        let columns: Vec<&str> = line.split('\t').collect();
        assert_eq!(printable(doc), columns[0], "the recorded documents are the generator's");
        let expected = match columns[1] {
            "=" => doc.clone(),
            "!" => gojson::to_string(doc),
            other => other.to_owned(),
        };
        let reply = reply(doc);
        let message = reply.broadcast.as_ref().expect("a broadcast's data").json();
        assert_eq!(expected, if columns[1].len() > 1 { printable(message) } else { message.to_owned() }, "{doc:?}");
        match columns[1] {
            "=" => verbatim += 1,
            "!" => strings += 1,
            _ => encoded += 1,
        }
        // Data sent as it is was found canonical without being encoded.
        assert_eq!(columns[1] == "=", is_canonical(doc), "{doc:?}");
        assert_eq!(columns[1] == "!", canonical(doc).is_none(), "{doc:?}");

        let json = format!(r#"{{"identifier":"id","message":{message}}}"#);
        assert_eq!(json, gojson::to_string(&reply), "{doc:?}");
        assert_eq!(json.as_bytes(), &Json.encode(&reply).unwrap().payload[..], "{doc:?}");
        assert_eq!(columns[2], frame_hash(&MsgpackEncoder, &reply), "MessagePack of {doc:?}");
        assert_eq!(columns[3], frame_hash(&ProtobufEncoder, &reply), "Protobuf of {doc:?}");
    }
    assert!(verbatim > 500 && encoded > 300 && strings > 100, "{verbatim} {encoded} {strings}");
}

/// Number text as `serde_json` (no `arbitrary_precision`) and the Go formatter
/// write it back: such a document's value, encoded, is the canonical form.
fn survives_a_value(doc: &str) -> bool {
    fn numbers_survive(b: &[u8]) -> bool {
        let mut i = 0;
        let mut in_string = false;
        while i < b.len() {
            match b[i] {
                b'\\' if in_string => i += 1,
                b'"' => in_string = !in_string,
                b'-' | b'0'..=b'9' if !in_string => {
                    let end = b[i..].iter().position(|c| !matches!(c, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E'));
                    let end = end.map_or(b.len(), |n| i + n);
                    let text = std::str::from_utf8(&b[i..end]).unwrap();
                    let kept = text.parse::<u64>().is_ok_and(|n| n.to_string() == text)
                        || text.parse::<i64>().is_ok_and(|n| n.to_string() == text && n != 0);
                    if !kept {
                        return false;
                    }
                    i = end;
                    continue;
                }
                _ => {}
            }
            i += 1;
        }
        true
    }
    numbers_survive(doc.as_bytes()) && !doc.contains("$serde_json::private")
}

/// Random documents, checked against `serde_json` wherever a value can stand
/// in for the text (documents whose numbers are plain integers), and against
/// the encoder's own properties everywhere: what it writes is canonical, and
/// canonical data is what it writes.
#[test]
fn random_documents_are_encoded_as_their_values_are() {
    let mut rng = Rng::new(7);
    let (mut canonical_docs, mut compared, mut invalid) = (0, 0, 0);
    for _ in 0..20_000 {
        let doc = document(&mut rng);
        let value = serde_json::from_str::<Value>(&doc);
        let form = canonical(&doc);

        match &form {
            Some(form) => {
                assert!(is_canonical(form), "the encoding of {doc:?} is not canonical: {form:?}");
                assert_eq!(Some(form.as_ref()), encode(form).as_deref(), "encoding {doc:?} twice");
                assert_eq!(matches!(form, Cow::Borrowed(_)), is_canonical(&doc), "{doc:?}");
                // Canonical is exactly what the encoder leaves as it is.
                assert_eq!(is_canonical(&doc), encode(&doc).as_deref() == Some(doc.as_str()), "{doc:?}");
                if is_canonical(&doc) {
                    canonical_docs += 1;
                    assert_eq!(Some(doc.as_str()), encode(&doc).as_deref(), "canonical {doc:?}");
                }
            }
            None => {
                invalid += 1;
                assert!(!is_canonical(&doc), "{doc:?}");
                // `serde_json` agrees, but for a number no `f64` holds, which
                // it refuses and the encoder copies.
                assert!(value.as_ref().map_or(true, Value::is_null), "{doc:?} is JSON: {value:?}");
            }
        }
        // The plain form differs in its escapes only.
        let plain = encode_plain(&doc);
        assert_eq!(form.is_some() || value.as_ref().is_ok_and(Value::is_null), plain.is_some(), "{doc:?}");
        if let (Some(form), Some(plain)) = (&form, &plain) {
            assert_eq!(Some(form.as_ref()), encode(plain).as_deref(), "{doc:?}");
            assert_eq!(Some(plain), encode_plain(form).as_ref(), "{doc:?}");
        }
        if let (Some(form), Ok(value), true) = (&form, &value, survives_a_value(&doc)) {
            compared += 1;
            assert_eq!(Some(value.to_string()), plain, "{doc:?}");
            assert_eq!(gojson::to_string(value), form.as_ref(), "{doc:?}");
            let packed = msgpack::encode_json(form).unwrap();
            assert_eq!(msgpack::encode(value).unwrap(), packed, "MessagePack of {doc:?}");
            assert_eq!(*value, msgpack::decode(&packed).unwrap(), "{doc:?}");
            // The members and elements read from the text are the value's.
            if let Value::Object(object) = value {
                let read: Vec<(String, Value)> =
                    members(form).map(|(k, v)| (k.into_owned(), serde_json::from_str(v).unwrap())).collect();
                assert_eq!(object.clone().into_iter().collect::<Vec<_>>(), read, "{doc:?}");
                for key in object.keys() {
                    assert_eq!(
                        Some(&object[key]),
                        member(form, key).map(|v| serde_json::from_str(v).unwrap()).as_ref()
                    );
                }
                assert_eq!(None, member(form, "no such key"));
                assert!(matches!(without_member(form, "no such key"), Cow::Borrowed(_)));
                for key in object.keys() {
                    let mut rest = object.clone();
                    rest.remove(key);
                    assert_eq!(gojson::to_string(&rest), without_member(form, key), "{doc:?} without {key:?}");
                }
            }
            if let Value::Array(items) = value {
                let read: Vec<Value> = elements(form).map(|v| serde_json::from_str(v).unwrap()).collect();
                assert_eq!(*items, read, "{doc:?}");
            }
            if let Value::String(s) = value {
                assert_eq!(Some(s.as_str()), string_content(form).as_deref(), "{doc:?}");
            }
        } else if let (Err(refused), Some(_)) = (&value, &form) {
            // Valid JSON to the encoder only: a number outside `f64`'s range.
            assert!(refused.to_string().starts_with("number out of range"), "{doc:?}");
        }
    }
    assert!(canonical_docs > 5000 && compared > 5000 && invalid > 1000, "{canonical_docs} {compared} {invalid}");
}

/// The plain form is what `serde_json` writes: sorted keys and number text
/// as in the canonical form, without Go's escapes.
#[test]
fn the_plain_form_has_serde_jsons_escapes() {
    let doc = "{ \"b\": \"<a> & \\u003c \\u2028 \u{2028}\u{2029} \\u00e9 \\/ \\u0001 \\n\", \"a<\": [1.50, 1E2, -0, 12345678901234567890123] }";
    assert_eq!(
        Some("{\"a<\":[1.50,1e+2,-0,12345678901234567890123],\"b\":\"<a> & < \u{2028} \u{2028}\u{2029} \u{e9} / \\u0001 \\n\"}".to_owned()),
        encode_plain(doc)
    );
    assert_eq!(
        Some("{\"a\\u003c\":[1.50,1e+2,-0,12345678901234567890123],\"b\":\"\\u003ca\\u003e \\u0026 \\u003c \\u2028 \\u2028\\u2029 \u{e9} / \\u0001 \\n\"}".to_owned()),
        encode(doc)
    );
    assert_eq!(Some("null".to_owned()), encode_plain(" null "));
    assert_eq!(None, encode(" null "));
    assert_eq!(None, encode_plain("{"));
}

/// A member is removed with its comma, whichever member it is.
#[test]
fn a_member_is_removed_from_canonical_text() {
    let object = r#"{"a":[1,{"b":2}],"b":"x,\"}","more":false}"#;
    assert_eq!(r#"{"b":"x,\"}","more":false}"#, without_member(object, "a"));
    assert_eq!(r#"{"a":[1,{"b":2}],"more":false}"#, without_member(object, "b"));
    assert_eq!(r#"{"a":[1,{"b":2}],"b":"x,\"}"}"#, without_member(object, "more"));
    assert_eq!("{}", without_member(r#"{"more":true}"#, "more"));
    assert_eq!("{}", without_member("{}", "more"));
    assert_eq!(r#"["more"]"#, without_member(r#"["more"]"#, "more"));
    assert_eq!("null", without_member("null", "more"));
}

/// A string token ends at its closing quote, whatever backslashes precede
/// the quotes inside it.
#[test]
fn a_string_token_ends_at_its_closing_quote() {
    for (text, token) in [
        (r#""abc",1"#, r#""abc""#),
        (r#""","#, r#""""#),
        // An escaped quote, then the closing one.
        (r#""a\"b","#, r#""a\"b""#),
        // An escaped backslash before the closing quote.
        (r#""a\\"]"#, r#""a\\""#),
        (r#""a\\\"b\"":"#, r#""a\\\"b\"""#),
        (r#""\\\\",""#, r#""\\\\""#),
        (r#""\\\"\\",1"#, r#""\\\"\\""#),
        ("\"\u{e9}\u{2028}\\\"\u{1F600}\"}", "\"\u{e9}\u{2028}\\\"\u{1F600}\""),
    ] {
        assert_eq!(token, &text[..string_end(text, 0)], "{text}");
    }
    assert_eq!(4, string_end("\"abc", 0), "no closing quote");
    assert_eq!(3, string_end("\"a\\", 0));
    assert_eq!(1, string_end("\"", 0));
    assert_eq!(0, string_end("", 0));
}

/// Packing takes canonical JSON; any other text is refused, or packed as
/// some value, without a panic and without end.
#[test]
fn text_that_is_not_canonical_does_not_stop_the_packer() {
    let mut rng = Rng::new(23);
    for _ in 0..4000 {
        let doc = document(&mut rng);
        let _ = msgpack::encode_json(&doc);
        for cut in (0..doc.len().min(48)).filter(|cut| doc.is_char_boundary(*cut)) {
            let _ = msgpack::encode_json(&doc[..cut]);
            let _ = msgpack::encode_json(&doc[cut..]);
        }
    }
    for text in [
        "",
        "{",
        "[",
        "{\"a\"",
        "{\"a\":",
        "{\"a\"}",
        "[1,",
        "[1,]",
        "[,",
        "[1 2]",
        "\"abc",
        "\"a\\",
        "[[[[",
        "{{{{",
        ",",
        ":",
        "}",
        "]",
        "tru",
        "t",
        "nul",
        "\u{e9}",
        "[\u{e9}]",
        "{\"\u{e9}\":\u{e9}}",
        "[t\u{e9}]",
        "{1:2}",
        "[\"a\"\"b\"]",
    ] {
        assert!(msgpack::encode_json(text).is_err(), "{text:?}");
    }
    assert!(msgpack::encode_json("[1]]").is_err(), "text after the value");
    assert_eq!(Ok(vec![0x91, 0x01]), msgpack::encode_json("[1]"));
}

/// The reply of a broadcast is the same bytes through each way of writing
/// it, whatever its other fields.
#[test]
fn replies_are_written_alike_by_every_path() {
    let mut rng = Rng::new(11);
    for _ in 0..2000 {
        let doc = document(&mut rng);
        let pick = |rng: &mut Rng, values: &[&str]| values[rng.below(values.len())].to_owned();
        let reply = Reply {
            kind: pick(&mut rng, &["", "", "presence", "<x>"]),
            identifier: pick(&mut rng, &["", "{\"channel\":\"Chat\"}", "a&b"]),
            broadcast: Some(BroadcastData::new(&doc)),
            reason: pick(&mut rng, &["", "", "r"]),
            reconnect: rng.chance(20),
            stream_id: pick(&mut rng, &["", "s", "s\u{2028}"]),
            epoch: pick(&mut rng, &["", "e1"]),
            offset: rng.below(3) as u64,
            sid: pick(&mut rng, &["", "sid"]),
            restored: rng.chance(20),
            restored_ids: if rng.chance(20) { vec!["a".into(), "<b>".into()] } else { Vec::new() },
            presence: rng.chance(10).then(|| crate::common::PresenceEvent {
                kind: "join".into(),
                id: "1".into(),
                info: Some(serde_json::json!({"n": 1})),
            }),
            ..Reply::default()
        };
        let through_serde = gojson::to_vec(&reply);
        assert_eq!(through_serde, Json.encode(&reply).unwrap().payload, "{doc:?}");
        assert_eq!(through_serde, crate::common::EncodedMessage::Reply(reply.clone()).to_json(), "{doc:?}");

        // The same reply with its message as a value, where a value holds it.
        let data = reply.broadcast.as_ref().unwrap();
        if !survives_a_value(data.json()) {
            continue;
        }
        let value = Reply { message: Some(data.to_value()), broadcast: None, ..reply.clone() };
        assert_eq!(gojson::to_vec(&value), through_serde, "{doc:?}");
        assert_eq!(value.message_text(), reply.message_text(), "{doc:?}");
        let mut written = (Vec::new(), Vec::new());
        value.write_message_json(&mut written.0);
        reply.write_message_json(&mut written.1);
        assert_eq!(written.0, written.1, "{doc:?}");
        for encoder in [&MsgpackEncoder as &dyn Encoder, &ProtobufEncoder, &ProtobufExtEncoder] {
            if reply.presence.is_some() && encoder.id() != "msgpack" {
                assert!(encoder.encode(&reply).is_err());
                continue;
            }
            match (encoder.encode(&value), encoder.encode(&reply)) {
                (Ok(a), Ok(b)) => assert_eq!(a, b, "{} of {doc:?}", encoder.id()),
                (a, b) => assert_eq!(a.is_err(), b.is_err(), "{} of {doc:?}", encoder.id()),
            }
        }
    }
}

#[test]
fn canonical_data_is_recognized() {
    for doc in [
        r#"{"a":1,"b":[true,false,null],"c":{"d":"e"}}"#,
        r#"[1,-1,0,1.50,-0,1e+2,1.5e-7,123456789012345678901234567890]"#,
        r#""\u003cb\u003e \u0026 \u2028\u2029 \"\\\b\f\n\r\t\u0000\u001f é 😀""#,
        r#"{"":1,"A":2,"a":3,"aa":4,"b":5,"é":6}"#,
        "true",
        "0",
        r#""""#,
        "[]",
        "{}",
        "[[],{}]",
    ] {
        assert!(is_canonical(doc), "{doc}");
        assert_eq!(Some(Cow::Borrowed(doc)), canonical(doc));
        assert_eq!(Some(doc), encode(doc).as_deref());
    }
}

/// Each of these is JSON that the encoder writes otherwise, or is not JSON.
#[test]
fn other_data_is_not_canonical() {
    for (doc, encoded) in [
        (r#"{"a": 1}"#, Some(r#"{"a":1}"#)),
        (" 1", Some("1")),
        ("1\n", Some("1")),
        (r#"{"b":1,"a":2}"#, Some(r#"{"a":2,"b":1}"#)),
        (r#"{"a":1,"a":2}"#, Some(r#"{"a":2}"#)),
        (r#"{"a":1,"b":2,"a":3}"#, Some(r#"{"a":3,"b":2}"#)),
        (r#"{"b":{"d":1,"c":2},"a":[{"z":1,"y":2}]}"#, Some(r#"{"a":[{"y":2,"z":1}],"b":{"c":2,"d":1}}"#)),
        (r#"{"\u0061":1}"#, Some(r#"{"a":1}"#)),
        (r#"{"b":1,"\u0061":2}"#, Some(r#"{"a":2,"b":1}"#)),
        (r#"{"a\n":1,"a":2}"#, Some(r#"{"a":2,"a\n":1}"#)),
        ("\"<\"", Some(r#""\u003c""#)),
        ("\">\"", Some(r#""\u003e""#)),
        ("\"&\"", Some(r#""\u0026""#)),
        ("\"\u{2028}\u{2029}\"", Some(r#""\u2028\u2029""#)),
        ("\"\u{2027}\u{202a}\u{e9}\"", None),
        (r#""\/""#, Some(r#""/""#)),
        (r#""\u003C""#, Some(r#""\u003c""#)),
        (r#""\u0041\u00e9\u4e2d""#, Some("\"A\u{e9}\u{4e2d}\"")),
        (r#""\ud83d\ude00""#, Some("\"\u{1f600}\"")),
        (r#""\u0008\u0009\u000a\u000c\u000d""#, Some(r#""\b\t\n\f\r""#)),
        (r#""\u001F""#, Some(r#""\u001f""#)),
        (r#""\u007f""#, Some("\"\u{7f}\"")),
        ("1E2", Some("1e+2")),
        ("1e2", Some("1e+2")),
        ("1E-2", Some("1e-2")),
        ("1.0e5", Some("1.0e+5")),
        ("[1e999,-0.0]", Some("[1e+999,-0.0]")),
    ] {
        match encoded {
            // Canonical after all: named here for the characters next to those that are not.
            None => assert!(is_canonical(doc), "{doc}"),
            Some(encoded) => {
                assert!(!is_canonical(doc), "{doc}");
                assert_eq!(Some(encoded), encode(doc).as_deref(), "{doc}");
                assert!(is_canonical(encoded), "{encoded}");
            }
        }
    }
    for doc in [
        "",
        " ",
        "null",
        " null\n",
        "nul",
        "nulll",
        "tru",
        "True",
        "01",
        "-",
        "1.",
        ".5",
        "1e",
        "1e+",
        "+1",
        "0x1",
        "1 2",
        "[1,]",
        "[,1]",
        "[1 2]",
        "{\"a\":1,}",
        "{,}",
        "{\"a\"}",
        "{\"a\":}",
        "{a:1}",
        "{1:1}",
        "{\"a\":1 \"b\":2}",
        "[",
        "]",
        "{",
        "}",
        "\"",
        "\"a",
        "\"\\\"",
        "\"\\x\"",
        "\"\\u12\"",
        "\"\\u12g4\"",
        "\"\\ud800\"",
        "\"\\udc00\"",
        "\"\\ud800\\u0041\"",
        "\"\\ud800x\"",
        "\"\\ud800\\ud800\"",
        "\"a\nb\"",
        "\"\t\"",
        "\"\u{0}\"",
        "\u{feff}1",
        "[1]]",
        "{}{}",
        "1,",
        "\"a\"\"b\"",
        "[\"a\" \"b\"]",
        "{\"a\":1}x",
        "'a'",
        "[1e]",
        "-a",
        "--1",
        "1e1.5",
    ] {
        assert!(!is_canonical(doc), "{doc:?}");
        assert_eq!(None, encode(doc), "{doc:?}");
        assert!(serde_json::from_str::<Value>(doc).map_or(true, |v| v.is_null()), "{doc:?}");
        // Sent as a string, as upstream sends data that is not JSON.
        assert_eq!(gojson::to_string(doc), BroadcastData::new(doc).json(), "{doc:?}");
    }
}

/// Keys are in order by what they say, not by how an escape is written:
/// `\n` (a line feed) sorts before `!`, U+2028 after every ASCII character.
#[test]
fn keys_with_escapes_sort_by_their_content() {
    let key_bytes = |written: &str| KeyBytes::of(written.as_bytes()).collect::<Vec<u8>>();
    assert_eq!(
        b"a\"\\\x08\x0c\n\r\t\x00\x1f<>&\xe2\x80\xa8\xe2\x80\xa9z".to_vec(),
        key_bytes(r#"a\"\\\b\f\n\r\t\u0000\u001f\u003c\u003e\u0026\u2028\u2029z"#)
    );
    for (doc, in_order) in [
        (r#"{"a\n":1,"a!":2}"#, true),
        (r#"{"a!":1,"a\n":2}"#, false),
        (r#"{"a":1,"a\u0000":2}"#, true),
        (r#"{"\u003c":1,"=":2}"#, true),
        (r#"{"=":1,"\u003c":2}"#, false),
        (r#"{"z":1,"\u2028":2,"\u2028a":3,"\u2029":4,"\u2029\u0000":5}"#, true),
        (r#"{"\u2028":1,"z":2}"#, false),
        (r#"{"\u2029":1,"\u2028":2}"#, false),
        (r#"{"\u2028":1,"\u2028":2}"#, false),
        (r#"{"\"":1,"\\":2,"a":3}"#, true),
    ] {
        assert_eq!(in_order, is_canonical(doc), "{doc}");
        let encoded = encode(doc).expect("JSON");
        assert_eq!(in_order, encoded == doc, "{doc}");
        assert!(is_canonical(&encoded), "{encoded}");
        assert_eq!(gojson::to_string(&serde_json::from_str::<Value>(doc).unwrap()), encoded);
    }
}

/// `serde_json` reads 127 arrays and objects inside one another, and no more.
#[test]
fn nesting_has_serde_jsons_limit() {
    for (open, close) in [("[", "]"), ("{\"a\":", "}")] {
        let nested = |n: usize| format!("{}1{}", open.repeat(n), close.repeat(n));
        let at_limit = nested(MAX_DEPTH);
        assert!(is_canonical(&at_limit));
        assert_eq!(Some(at_limit.as_str()), encode(&at_limit).as_deref());
        assert!(serde_json::from_str::<Value>(&at_limit).is_ok());

        let too_deep = nested(MAX_DEPTH + 1);
        assert!(!is_canonical(&too_deep));
        assert_eq!(None, encode(&too_deep));
        assert!(serde_json::from_str::<Value>(&too_deep).is_err());
    }
}

/// Go keeps an object whose only key is one `serde_json` reads its own
/// number or raw value from; so does the encoder. 1.1.0 sent the number
/// (`10`) or the raw value (`[1]`) alone.
#[test]
fn serde_jsons_private_keys_are_keys() {
    for doc in [r#"{"$serde_json::private::Number":"10"}"#, r#"{"$serde_json::private::RawValue":"[1]"}"#] {
        assert!(is_canonical(doc));
        assert_eq!(format!(r#"{{"identifier":"id","message":{doc}}}"#), gojson::to_string(&reply(doc)));
    }
}

#[test]
fn canonical_text_is_read_by_member_and_element() {
    let json = r#"{"a":[1,"x,y",{"b":"}"}],"data":{"n":1.50,"s":"a\"b"},"event":"msg\n","z":null}"#;
    assert!(is_canonical(json));
    let read: Vec<(String, &str)> = members(json).map(|(k, v)| (k.into_owned(), v)).collect();
    assert_eq!(
        vec![
            ("a".to_owned(), r#"[1,"x,y",{"b":"}"}]"#),
            ("data".to_owned(), r#"{"n":1.50,"s":"a\"b"}"#),
            ("event".to_owned(), r#""msg\n""#),
            ("z".to_owned(), "null"),
        ],
        read
    );
    assert_eq!(Some(r#"{"n":1.50,"s":"a\"b"}"#), member(json, "data"));
    assert_eq!(Some("1.50"), member(member(json, "data").unwrap(), "n"));
    assert_eq!(Some(Cow::Borrowed("msg\n")), member(json, "event").and_then(string_content));
    assert_eq!(None, member(json, "b"));
    assert_eq!(vec!["1", r#""x,y""#, r#"{"b":"}"}"#], elements(member(json, "a").unwrap()).collect::<Vec<_>>());
    assert_eq!(0, members("{}").count() + members("[1]").count() + members("1").count());
    assert_eq!(0, elements("[]").count() + elements("{\"a\":1}").count() + elements("\"a\"").count());
    assert_eq!(None, string_content("1"));
    assert_eq!(None, string_content("\""));
    assert_eq!(Some(Cow::Borrowed("")), string_content("\"\""));
}

/// MessagePack from the text: an integer when the text is one, whatever its
/// sign or size, a float otherwise; a number no `f64` holds is refused.
#[test]
fn numbers_are_packed_by_their_text() {
    let packed = |json: &str| msgpack::encode_json(json).unwrap();
    assert_eq!(vec![0x00], packed("0"));
    assert_eq!(vec![0x00], packed("-0"));
    assert_eq!(vec![0xff], packed("-1"));
    assert_eq!([&[0xcf][..], &u64::MAX.to_be_bytes()].concat(), packed("18446744073709551615"));
    assert_eq!([&[0xd3][..], &i64::MIN.to_be_bytes()].concat(), packed("-9223372036854775808"));
    assert_eq!([&[0xcb][..], &1.8446744073709552e19f64.to_be_bytes()].concat(), packed("18446744073709551616"));
    assert_eq!([&[0xcb][..], &1.0f64.to_be_bytes()].concat(), packed("1.0"));
    assert_eq!([&[0xcb][..], &100.0f64.to_be_bytes()].concat(), packed("1e+2"));
    assert_eq!([&[0xcb][..], &(-0.0f64).to_be_bytes()].concat(), packed("-0.0"));
    assert_eq!("non-finite MessagePack number", msgpack::encode_json("[1e+999]").unwrap_err().0);
    // Sixteen items need the longer header.
    let long = format!("[{}]", vec!["1"; 16].join(","));
    assert_eq!([&[0xdc, 0, 16][..], &[1; 16]].concat(), packed(&long));
    let object = format!("{{{}}}", (10..26).map(|i| format!("\"{i}\":{{}}")).collect::<Vec<_>>().join(","));
    assert_eq!(&[0xde, 0, 16, 0xa2, b'1', b'0', 0x80], &packed(&object)[..7]);
}

#[test]
fn the_chosen_documents_cover_each_outcome() {
    let docs = chosen();
    assert!(docs.iter().any(|d| is_canonical(d)));
    assert!(docs.iter().any(|d| !is_canonical(d) && encode(d).is_some()));
    assert!(docs.iter().any(|d| encode(d).is_none()));
}
