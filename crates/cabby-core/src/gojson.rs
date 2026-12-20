//! Go `encoding/json` compatibility helpers.
//!
//! Output written with [`to_vec`] / [`to_string`] is byte-identical to Go's
//! `json.Marshal` for the same shapes: compact, HTML-escaped (`<`, `>`, `&`,
//! U+2028, U+2029) and with Go's float formatting. Key order is whatever the
//! `Serialize` impl produces; `serde_json::Map` (no `preserve_order`) and
//! `BTreeMap` sort keys bytewise, as Go does for maps.
//!
//! Decoding helpers model Go's struct decoding: case-insensitive field names
//! ([`field_index`]) and `interface{}` values decoded as `float64`
//! ([`to_go_interface`]).

use std::io;

pub mod canonical;
pub mod deep;
pub mod syntax;

use serde::Serialize;
use serde::de::{DeserializeSeed, Visitor};
use serde_json::ser::Formatter;
use serde_json::{Number, Value};

/// A compact formatter matching Go's `json.Marshal` escaping and float output.
#[derive(Debug, Clone, Copy, Default)]
pub struct GoFormatter;

impl Formatter for GoFormatter {
    fn write_string_fragment<W>(&mut self, writer: &mut W, fragment: &str) -> io::Result<()>
    where
        W: ?Sized + io::Write,
    {
        let bytes = fragment.as_bytes();
        let mut start = 0;
        let mut i = 0;
        while i < bytes.len() {
            let (escape, len): (&[u8], usize) = match bytes[i] {
                b'<' => (b"\\u003c", 1),
                b'>' => (b"\\u003e", 1),
                b'&' => (b"\\u0026", 1),
                // U+2028 / U+2029 are E2 80 A8 / E2 80 A9 in UTF-8.
                0xE2 if bytes.get(i + 1) == Some(&0x80) && matches!(bytes.get(i + 2), Some(0xA8 | 0xA9)) => {
                    (if bytes[i + 2] == 0xA8 { b"\\u2028" } else { b"\\u2029" }, 3)
                }
                _ => {
                    i += 1;
                    continue;
                }
            };
            writer.write_all(&bytes[start..i])?;
            writer.write_all(escape)?;
            i += len;
            start = i;
        }
        writer.write_all(&bytes[start..])
    }

    fn write_f64<W>(&mut self, writer: &mut W, value: f64) -> io::Result<()>
    where
        W: ?Sized + io::Write,
    {
        writer.write_all(format_float(value).as_bytes())
    }

    fn write_f32<W>(&mut self, writer: &mut W, value: f32) -> io::Result<()>
    where
        W: ?Sized + io::Write,
    {
        writer.write_all(format_float32(value).as_bytes())
    }
}

/// Go's `omitempty` test for the shapes generated from the RPC proto: the zero
/// value of strings, numbers, bools, slices and maps, and a nil (`None`) message.
/// Used as `#[serde(skip_serializing_if = "...")]`.
pub fn is_zero<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

/// Serializes a string map with sorted keys, as Go's `encoding/json` writes maps.
/// Used as `#[serde(serialize_with = "...")]`.
pub fn sorted_string_map<S: serde::Serializer>(
    map: &std::collections::HashMap<String, String>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let sorted: std::collections::BTreeMap<&str, &str> = map.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    serializer.collect_map(sorted)
}

/// Serializes `value` exactly as Go's `json.Marshal` would.
pub fn to_vec<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    write(&mut out, value);
    out
}

/// Appends the Go JSON encoding of `value` to `out`.
pub fn write<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) {
    let mut ser = serde_json::Serializer::with_formatter(out, GoFormatter);
    // Writing to a Vec cannot fail, and the shapes serialized here have string keys only.
    value.serialize(&mut ser).expect("JSON encoding into a buffer");
}

/// Serializes `value` exactly as Go's `json.Marshal` would, as a string.
pub fn to_string<T: Serialize + ?Sized>(value: &T) -> String {
    // The serializer only writes valid UTF-8.
    String::from_utf8(to_vec(value)).expect("JSON is UTF-8")
}

/// Go's `float64` JSON formatting (`encoding/json` `floatEncoder`): shortest
/// round-trip digits, plain notation for `1e-6 <= |f| < 1e21`, exponent otherwise.
pub fn format_float(f: f64) -> String {
    if !f.is_finite() {
        // Go refuses to encode these; `null` keeps the output valid JSON.
        return "null".to_owned();
    }
    let abs = f.abs();
    if abs == 0.0 || (1e-6..1e21).contains(&abs) {
        // Rust's Display is the shortest round-trip form without an exponent; Go
        // prints negative zero as "-0", which Display does too.
        format!("{f}")
    } else {
        exponent_form(format!("{f:e}"))
    }
}

/// Go's `float32` JSON formatting.
pub fn format_float32(f: f32) -> String {
    if !f.is_finite() {
        return "null".to_owned();
    }
    let abs = f.abs();
    if abs == 0.0 || (1e-6..1e21).contains(&abs) { format!("{f}") } else { exponent_form(format!("{f:e}")) }
}

/// Rust writes `1e21` / `1e-7`; Go writes `1e+21` / `1e-7`.
fn exponent_form(s: String) -> String {
    match s.find('e') {
        Some(pos) if !s[pos + 1..].starts_with('-') => format!("{}e+{}", &s[..pos], &s[pos + 1..]),
        _ => s,
    }
}

/// Converts the numbers of a decoded value to Go's `interface{}` semantics: Go
/// decodes JSON numbers into `float64` (no `UseNumber`), so each number becomes
/// the nearest `float64` ([`go_number`]).
pub fn to_go_interface(value: &mut Value) -> Result<(), String> {
    match value {
        Value::Number(n) => {
            // An integer converts as Go parses its digits: to the nearest float64.
            let f = n.as_f64().ok_or_else(|| number_error(&n.to_string()))?;
            *n = go_number(f).ok_or_else(|| number_error(&n.to_string()))?;
            Ok(())
        }
        Value::Array(items) => items.iter_mut().try_for_each(to_go_interface),
        Value::Object(map) => map.values_mut().try_for_each(to_go_interface),
        _ => Ok(()),
    }
}

/// A Go `float64` as a JSON number that [`GoFormatter`] writes as Go's
/// `json.Marshal` does: whole numbers with `|f| < 2^53` are exact in `f64` and
/// convert directly to `u64`/`i64`; larger whole floats derive their integer
/// from Go's shortest round-trip decimal (`format_float`) when representable,
/// otherwise staying a float so [`GoFormatter`] writes `format_float(f)`.
/// `None` for a value that is not finite.
pub fn go_number(f: f64) -> Option<Number> {
    const EXACT_INT_LIMIT: f64 = 9_007_199_254_740_992.0; // 2^53
    if f.fract() == 0.0 && !(f == 0.0 && f.is_sign_negative()) {
        if (0.0..EXACT_INT_LIMIT).contains(&f) {
            return Some(Number::from(f as u64));
        }
        if (-EXACT_INT_LIMIT..0.0).contains(&f) {
            return Some(Number::from(f as i64));
        }
        if f.is_finite() {
            let text = format_float(f);
            if let Ok(u) = text.parse::<u64>() {
                return Some(Number::from(u));
            }
            if let Ok(i) = text.parse::<i64>() {
                return Some(Number::from(i));
            }
        }
    }
    Number::from_f64(f)
}

fn number_error(text: &str) -> String {
    format!("json: cannot unmarshal number {text} into Go value of type float64")
}

/// The text of a decoding failure for a number no `float64` holds, which
/// `serde_json` refuses as it reads it: Go names the number. `None` for other
/// failures.
pub fn number_out_of_range(input: &[u8], e: &serde_json::Error) -> Option<String> {
    if !(e.classify() == serde_json::error::Category::Syntax && e.to_string().starts_with("number out of range")) {
        return None;
    }
    let line = input.split(|b| *b == b'\n').nth(e.line().checked_sub(1)?)?;
    let is_number = |b: &u8| matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-');
    // The failure is reported inside the number or right after it.
    let at = e.column().min(line.len()).checked_sub(1)?;
    let start = line[..at].iter().rposition(|b| !is_number(b)).map_or(0, |i| i + 1);
    let end = line[at..].iter().position(|b| !is_number(b)).map_or(line.len(), |i| at + i);
    let text = std::str::from_utf8(&line[start..end]).ok().filter(|t| !t.is_empty())?;
    Some(number_error(text))
}

/// Decodes a Go `interface{}` value: `null` is nil (`None`), and a number is a
/// `float64`, as [`to_go_interface`] makes it, without a second pass over the
/// value.
#[derive(Debug, Clone, Copy)]
pub struct GoInterface;

impl<'de> DeserializeSeed<'de> for GoInterface {
    type Value = Option<Value>;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        let value = deserializer.deserialize_any(GoValue)?;
        Ok((!value.is_null()).then_some(value))
    }
}

/// A value inside a Go `interface{}`: `null` stays `null` there.
struct GoValue;

impl<'de> DeserializeSeed<'de> for GoValue {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl GoValue {
    fn number<E: serde::de::Error>(f: f64, text: impl std::fmt::Display) -> Result<Value, E> {
        go_number(f).map(Value::Number).ok_or_else(|| E::custom(number_error(&text.to_string())))
    }
}

impl<'de> Visitor<'de> for GoValue {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Value, E> {
        Self::number(v as f64, v)
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Value, E> {
        Self::number(v as f64, v)
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Value, E> {
        Self::number(v, v)
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_some<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1024));
        while let Some(item) = seq.next_element_seed(GoValue)? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut object = serde_json::Map::new();
        while let Some(key) = map.next_key::<String>()? {
            object.insert(key, map.next_value_seed(GoValue)?);
        }
        Ok(Value::Object(object))
    }
}

/// The index of the struct field `key` names, matched the way Go's decoder does:
/// exactly or case-insensitively (Go `foldName`). `fields` are ASCII lowercase.
pub fn field_index(key: &str, fields: &[&str]) -> Option<usize> {
    fields.iter().position(|f| *f == key).or_else(|| fields.iter().position(|f| fold_eq(key, f)))
}

/// Go folds names with `unicode.ToUpper(unicode.ToLower(r))`; besides ASCII, only
/// a few code points fold into ASCII letters.
fn fold_eq(key: &str, field: &str) -> bool {
    let mut expected = field.bytes();
    for c in key.chars() {
        let folded = match c {
            c if c.is_ascii() => c.to_ascii_uppercase(),
            '\u{17F}' => 'S',             // LATIN SMALL LETTER LONG S
            '\u{212A}' => 'K',            // KELVIN SIGN
            '\u{130}' | '\u{131}' => 'I', // dotted capital I, dotless small i
            _ => return false,
        };
        match expected.next() {
            Some(b) if b.to_ascii_uppercase() as char == folded => {}
            _ => return false,
        }
    }
    expected.next().is_none()
}

/// Deserializes a map key into the index of the matching struct field (`None`:
/// unknown key, which Go ignores). Borrowed keys are matched without allocating.
#[derive(Debug, Clone, Copy)]
pub struct FieldKey(pub &'static [&'static str]);

impl<'de> DeserializeSeed<'de> for FieldKey {
    type Value = Option<usize>;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for FieldKey {
    type Value = Option<usize>;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a field name")
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(field_index(v, self.0))
    }
}

/// Decodes `input` the way Go's `json.Unmarshal` fills a struct whose fields are
/// all `string`s, named (ASCII lowercase) by `fields`: keys match exactly or
/// case-insensitively, in document order (a later key overwrites), unknown keys
/// and `null` values are ignored, and `null` input leaves every field empty.
/// A non-string value for a field is an error after the whole object was decoded
/// (Go's `UnmarshalTypeError`); so is input that is not an object or not JSON.
/// `type_name` is the Go struct name used in error texts.
pub fn decode_string_fields<const N: usize>(
    input: &str,
    type_name: &'static str,
    fields: &'static [&'static str; N],
) -> Result<[String; N], String> {
    use serde::Deserializer as _;
    use serde::de::{IgnoredAny, MapAccess};

    struct StringFields<const N: usize> {
        type_name: &'static str,
        fields: &'static [&'static str; N],
    }

    fn kind(v: &Value) -> &'static str {
        match v {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Number(_) => "number",
            Value::String(_) => "string",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
        }
    }

    impl<'de, const N: usize> Visitor<'de> for StringFields<N> {
        type Value = Result<[String; N], String>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a JSON object for Go type {}", self.type_name)
        }

        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(Ok(std::array::from_fn(|_| String::new())))
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut out: [String; N] = std::array::from_fn(|_| String::new());
            let mut type_error: Option<String> = None;
            while let Some(key) = map.next_key_seed(FieldKey(self.fields))? {
                let Some(i) = key else {
                    map.next_value::<IgnoredAny>()?;
                    continue;
                };
                match map.next_value::<Value>()? {
                    Value::String(s) => out[i] = s,
                    Value::Null => {}
                    other => {
                        type_error.get_or_insert_with(|| {
                            format!(
                                "json: cannot unmarshal {} into Go struct field {}.{} of type string",
                                kind(&other),
                                self.type_name,
                                self.fields[i]
                            )
                        });
                    }
                }
            }
            Ok(type_error.map_or(Ok(out), Err))
        }
    }

    // Objects (and `null`) are visited straight from the text, so keys are seen in
    // document order. Anything else is only classified for the error.
    let starts_object = matches!(input.trim_start().as_bytes().first(), Some(b'{' | b'n'));
    let mut de = serde_json::Deserializer::from_str(input);
    if !starts_object {
        let value: Value = serde::Deserialize::deserialize(&mut de).map_err(|e| e.to_string())?;
        de.end().map_err(|e| e.to_string())?;
        return Err(format!("json: cannot unmarshal {} into Go value of type {type_name}", kind(&value)));
    }
    let decoded = de.deserialize_any(StringFields { type_name, fields }).map_err(|e| e.to_string())?;
    de.end().map_err(|e| e.to_string())?;
    // Unknown keys were skipped without a nesting limit; Go's check of the
    // whole document wins over a type error.
    deep::check_go_depth(input.as_bytes())?;
    decoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn decodes_string_fields_like_go() {
        const F: &[&str; 2] = &["stream_name", "signed_stream_name"];
        let d = |s: &str| decode_string_fields(s, "T", F);
        assert_eq!(Ok(["a".to_owned(), String::new()]), d(r#"{"stream_name":"a","x":[1]}"#));
        assert_eq!(Ok(["b".to_owned(), String::new()]), d(r#"{"stream_name":"a","STREAM_NAME":"b"}"#));
        assert_eq!(Ok([String::new(), String::new()]), d("null"));
        assert_eq!(Ok(["a".to_owned(), String::new()]), d(r#"{"stream_name":"a","signed_stream_name":null}"#));
        assert!(d(r#"{"stream_name":1}"#).is_err());
        assert!(d(r#"["a"]"#).is_err());
        assert!(d(r#""a""#).is_err());
        assert!(d("{").is_err());
        assert!(d(r#"{} x"#).is_err());
    }

    /// A document nested deeper than Go's limit fails, also when the deep
    /// part is a key Go ignores, on both ordinary and deep-nesting threads.
    #[test]
    fn string_fields_nested_past_go_limit_fail() {
        use deep::MAX_NESTING_DEPTH;
        let doc = |n: usize| format!(r#"{{"channel":"a","x":{}{}}}"#, "[".repeat(n), "]".repeat(n));
        let d = |s: &str| decode_string_fields(s, "T", &["channel"]);
        let ok_doc = doc(MAX_NESTING_DEPTH - 1);
        let too_deep = doc(MAX_NESTING_DEPTH);
        assert_eq!(Ok(["a".to_owned()]), d(&ok_doc));
        assert_eq!(Err("invalid character '[' exceeded max depth".to_owned()), d(&too_deep));
        let _exclusive = deep::exclusive();
        let (deep_ok, deep_err) = deep::with_deep_nesting(|| (d(&ok_doc), d(&too_deep))).unwrap();
        assert_eq!(Ok(["a".to_owned()]), deep_ok);
        assert_eq!(Err("invalid character '[' exceeded max depth".to_owned()), deep_err);
    }

    #[test]
    fn escapes_html_like_go() {
        assert_eq!(
            "\"\\u003ca\\u003e \\u0026 \\u2028\\u2029 \u{e9}\\n\"",
            to_string("<a> & \u{2028}\u{2029} \u{e9}\n")
        );
        assert_eq!("{\"\\u003c\":1}", to_string(&json!({"<": 1})));
    }

    #[test]
    fn formats_floats_like_go() {
        assert_eq!("1", format_float(1.0));
        assert_eq!("-0", format_float(-0.0));
        assert_eq!("0.1", format_float(0.1));
        assert_eq!("2675291807195072000", format_float(2675291807195071852.0));
        assert_eq!("1e+21", format_float(1e21));
        assert_eq!("1.5e-7", format_float(1.5e-7));
        assert_eq!("0.000001", format_float(1e-6));
    }

    /// A decoded value holds each number as an integer or as the nearest
    /// `float64`; number text is kept by [`canonical`] only.
    #[test]
    fn values_do_not_keep_number_text() {
        let text = r#"{"b":1.10,"a":2675291807195071852123,"c":1e2}"#;
        let v: Value = serde_json::from_str(text).unwrap();
        assert_eq!(r#"{"a":2.675291807195072e+21,"b":1.1,"c":100}"#, to_string(&v));
        assert_eq!(Some(r#"{"a":2675291807195071852123,"b":1.10,"c":1e+2}"#.into()), canonical::encode(text));
    }

    #[test]
    fn interface_numbers_are_floats() {
        let text = r#"[1.10, 1e2, 2675291807195071852, 3, -0, -0.0, 18446744073709551615, -9223372036854775808, 1234567890123456789, 12345678901234567890, 9223372036854775807, -9223372036854775809, 4611686018427387904]"#;
        let expected = "[1.1,100,2675291807195072000,3,-0,-0,18446744073709552000,-9223372036854776000,1234567890123456800,12345678901234567000,9223372036854776000,-9223372036854776000,4611686018427388000]";
        let mut v: Value = serde_json::from_str(text).unwrap();
        to_go_interface(&mut v).unwrap();
        assert_eq!(expected, to_string(&v));
        assert!(v[1].is_u64() && v[2].is_u64() && v[4].is_f64() && v[6].is_f64() && v[7].is_f64());
        let mut de = serde_json::Deserializer::from_str(text);
        let seeded = GoInterface.deserialize(&mut de).unwrap();
        assert_eq!(Some(expected.to_owned()), seeded.as_ref().map(to_string));
        assert_eq!(Some(v), seeded);
        assert_eq!(None, GoInterface.deserialize(&mut serde_json::Deserializer::from_str("null")).unwrap());
    }

    /// `serde_json` refuses a number no `float64` holds as it reads it; the
    /// failure names the number as Go does.
    #[test]
    fn a_number_out_of_range_is_named() {
        for (text, number) in [
            ("1e999", "1e999"),
            ("[1, -1E+400]", "-1E+400"),
            ("{\"a\":\n [2.5e309]}", "2.5e309"),
            ("  17e999  ", "17e999"),
        ] {
            let e = serde_json::from_str::<Value>(text).unwrap_err();
            assert_eq!(
                Some(format!("json: cannot unmarshal number {number} into Go value of type float64")),
                number_out_of_range(text.as_bytes(), &e),
                "{text}"
            );
        }
        let e = serde_json::from_str::<Value>("[1,").unwrap_err();
        assert_eq!(None, number_out_of_range(b"[1,", &e));
    }

    /// Floats are read correctly rounded (`float_roundtrip`), as Go's
    /// `strconv.ParseFloat` and Rust's `str::parse` read them.
    #[test]
    fn floats_are_read_correctly_rounded() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut texts: Vec<String> = [
            "0.1",
            "1.10",
            "2.675291807195072e21",
            "5e-324",
            "2.2250738585072011e-308",
            "1.7976931348623157e308",
            "9007199254740993.0",
            "0.30000000000000004",
            "123456789012345678901234567890.5",
            "1e23",
            "8.5e-5",
            "4.9406564584124654e-324",
            "0.000001",
            "100000000000000000000.0",
            "1.0000000000000002",
        ]
        .map(str::to_owned)
        .into();
        for _ in 0..20_000 {
            let digits = 1 + next() % 25;
            let mut text: String = (0..digits).map(|_| char::from(b'0' + (next() % 10) as u8)).collect();
            text = text.trim_start_matches('0').to_owned();
            if text.is_empty() {
                text.push('7');
            }
            text.insert(1 + (next() as usize) % text.len(), '.');
            text.push_str(&format!("5e{}", (next() % 600) as i64 - 300));
            texts.push(text);
            texts.push(format!("{:e}", f64::from_bits(next() >> 1)));
        }
        for text in texts {
            let expected: f64 = text.parse().unwrap();
            if !expected.is_finite() {
                continue;
            }
            let read: f64 = serde_json::from_str(&text).unwrap();
            assert_eq!(expected.to_bits(), read.to_bits(), "{text}");
            let Value::Number(n) = serde_json::from_str(&text).unwrap() else { panic!("{text}") };
            assert_eq!(Some(expected), n.as_f64(), "{text}");
        }
    }

    #[test]
    fn folds_field_names() {
        let fields = &["command", "streams", "identifier"];
        assert_eq!(Some(0), field_index("command", fields));
        assert_eq!(Some(0), field_index("COMMAND", fields));
        assert_eq!(Some(1), field_index("\u{17F}treams", fields));
        assert_eq!(Some(2), field_index("\u{131}dentifier", fields));
        assert_eq!(None, field_index("commands", fields));
        assert_eq!(None, field_index("comman", fields));
        assert_eq!(None, field_index("çommand", fields));
    }
}
