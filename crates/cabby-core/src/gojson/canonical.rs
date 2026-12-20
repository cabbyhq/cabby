//! Broadcast data as the JSON its subscribers receive, without a document tree.
//!
//! Upstream decodes a broadcast's data (`UseNumber`) and encodes the value
//! again with `json.Marshal`: compact, object keys sorted bytewise (a repeated
//! key keeps its last value), strings escaped as [`super::GoFormatter`] does,
//! and each number with the text it was written with (D-010: the exponent
//! marker becomes `e` followed by its sign). The text that comes out is
//! *canonical*: encoding it again gives the same bytes.
//!
//! Data that is canonical already, which [`is_canonical`] finds in one pass
//! without allocating, is sent as it is. Other JSON is written again by
//! [`encode`]: one pass into one buffer, an object's members moved into order
//! afterwards only when they were not. Either way no value is built, and no
//! number is parsed.
//!
//! JSON is what `serde_json` reads into a value: RFC 8259, an escaped
//! surrogate only as half of a pair, and at most 127 arrays and objects
//! inside one another.

use std::borrow::Cow;

#[cfg(test)]
pub(crate) mod generator;
#[cfg(test)]
mod tests;

/// Arrays and objects inside one another, as deep as `serde_json` reads them.
const MAX_DEPTH: usize = 127;

/// The canonical form of `data`: `data` itself when it is canonical, or its
/// encoding. `None` for data that is not JSON, and for `null`, which upstream
/// sends as a string like data that is not JSON.
pub fn canonical(data: &str) -> Option<Cow<'_, str>> {
    if is_canonical(data) { Some(Cow::Borrowed(data)) } else { encode(data).map(Cow::Owned) }
}

/// Bytes of a string that are not copied as they are: the quote, the
/// backslash, control characters, the characters Go escapes for HTML, and the
/// first byte of U+2028 and U+2029.
const fn attention() -> [bool; 256] {
    let mut table = [false; 256];
    let mut i = 0;
    while i < 0x20 {
        table[i] = true;
        i += 1;
    }
    table[b'"' as usize] = true;
    table[b'\\' as usize] = true;
    table[b'<' as usize] = true;
    table[b'>' as usize] = true;
    table[b'&' as usize] = true;
    table[0xE2] = true;
    table
}

static ATTENTION: [bool; 256] = attention();

/// U+2028 or U+2029 at `i` (`E2 80 A8`, `E2 80 A9`): its last byte.
fn line_separator(b: &[u8], i: usize) -> Option<u8> {
    match (b.get(i + 1), b.get(i + 2)) {
        (Some(0x80), Some(last @ (0xA8 | 0xA9))) => Some(*last),
        _ => None,
    }
}

// --- Canonical already? -----------------------------------------------------

/// Whether `data` is JSON, other than `null`, in the very bytes the encoder
/// writes for it: no whitespace, keys ascending and each once, every string
/// and number as [`encode`] writes it. One pass, nothing allocated. A `false`
/// says nothing about whether `data` is JSON.
pub fn is_canonical(data: &str) -> bool {
    let mut check = Check { b: data.as_bytes(), i: 0 };
    check.value(MAX_DEPTH) && check.i == data.len() && data != "null"
}

struct Check<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Check<'a> {
    fn peek(&self) -> u8 {
        // No JSON token holds a NUL byte, so the end of the data reads as one.
        self.b.get(self.i).copied().unwrap_or(0)
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == byte;
        self.i += usize::from(found);
        found
    }

    fn literal(&mut self, text: &[u8]) -> bool {
        let found = self.b[self.i..].starts_with(text);
        self.i += text.len();
        found
    }

    fn value(&mut self, depth: usize) -> bool {
        match self.peek() {
            b'"' => self.string().is_some(),
            b'{' => depth > 0 && self.object(depth - 1),
            b'[' => depth > 0 && self.array(depth - 1),
            b't' => self.literal(b"true"),
            b'f' => self.literal(b"false"),
            b'n' => self.literal(b"null"),
            b'-' | b'0'..=b'9' => self.number(),
            _ => false,
        }
    }

    fn digits(&mut self) -> bool {
        let start = self.i;
        while self.peek().is_ascii_digit() {
            self.i += 1;
        }
        self.i > start
    }

    /// `-?(0|[1-9][0-9]*)(\.[0-9]+)?(e[+-][0-9]+)?`. What follows is the
    /// caller's to check: a digit after a leading zero ends no value.
    fn number(&mut self) -> bool {
        self.eat(b'-');
        if !self.eat(b'0') && !self.digits() {
            return false;
        }
        if self.eat(b'.') && !self.digits() {
            return false;
        }
        if self.eat(b'e') {
            return (self.eat(b'+') || self.eat(b'-')) && self.digits();
        }
        true
    }

    /// A string as the encoder writes it; whether it has an escape.
    fn string(&mut self) -> Option<bool> {
        self.i += 1;
        let mut escaped = false;
        loop {
            while !ATTENTION[usize::from(*self.b.get(self.i)?)] {
                self.i += 1;
            }
            match self.b[self.i] {
                b'"' => {
                    self.i += 1;
                    return Some(escaped);
                }
                b'\\' => {
                    escaped = true;
                    match *self.b.get(self.i + 1)? {
                        b'"' | b'\\' | b'b' | b'f' | b'n' | b'r' | b't' => self.i += 2,
                        b'u' => {
                            let hex = self.b.get(self.i + 2..self.i + 6)?;
                            let written = match hex {
                                b"003c" | b"003e" | b"0026" | b"2028" | b"2029" => true,
                                // Control characters without a short escape.
                                [b'0', b'0', b'0', low] => matches!(low, b'0'..=b'7' | b'b' | b'e' | b'f'),
                                [b'0', b'0', b'1', low] => matches!(low, b'0'..=b'9' | b'a'..=b'f'),
                                _ => false,
                            };
                            if !written {
                                return None;
                            }
                            self.i += 6;
                        }
                        _ => return None,
                    }
                }
                0xE2 if line_separator(self.b, self.i).is_none() => self.i += 1,
                _ => return None,
            }
        }
    }

    fn array(&mut self, depth: usize) -> bool {
        self.i += 1;
        if self.eat(b']') {
            return true;
        }
        loop {
            if !self.value(depth) {
                return false;
            }
            if !self.eat(b',') {
                return self.eat(b']');
            }
        }
    }

    fn object(&mut self, depth: usize) -> bool {
        self.i += 1;
        if self.eat(b'}') {
            return true;
        }
        let mut last: Option<(&'a [u8], bool)> = None;
        loop {
            let start = self.i + 1;
            if self.peek() != b'"' {
                return false;
            }
            let Some(escaped) = self.string() else { return false };
            let key = &self.b[start..self.i - 1];
            let ascending = match last {
                None => true,
                // Keys sort by their content, which an escape stands for.
                Some((last, last_escaped)) if escaped || last_escaped => KeyBytes::of(last).lt(KeyBytes::of(key)),
                Some((last, _)) => last < key,
            };
            if !ascending {
                return false;
            }
            last = Some((key, escaped));
            if !self.eat(b':') || !self.value(depth) {
                return false;
            }
            if !self.eat(b',') {
                return self.eat(b'}');
            }
        }
    }
}

/// The bytes of a key's content, read from the key as the encoder writes it:
/// each of its escapes stands for one character.
struct KeyBytes<'a> {
    written: std::slice::Iter<'a, u8>,
    /// The last byte of U+2028 or U+2029, whose escape stands for three
    /// bytes, and how many of the two after the first are still to come.
    separator: u8,
    pending: u8,
}

impl<'a> KeyBytes<'a> {
    fn of(written: &'a [u8]) -> Self {
        Self { written: written.iter(), separator: 0, pending: 0 }
    }
}

impl Iterator for KeyBytes<'_> {
    type Item = u8;

    fn next(&mut self) -> Option<u8> {
        if self.pending > 0 {
            self.pending -= 1;
            return Some(if self.pending == 1 { 0x80 } else { self.separator });
        }
        let byte = *self.written.next()?;
        if byte != b'\\' {
            return Some(byte);
        }
        Some(match *self.written.next()? {
            b'b' => 0x08,
            b'f' => 0x0c,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'u' => {
                let mut code = 0u32;
                for _ in 0..4 {
                    code = code << 4 | char::from(*self.written.next()?).to_digit(16)?;
                }
                match code {
                    0x2028 | 0x2029 => {
                        self.separator = if code == 0x2028 { 0xA8 } else { 0xA9 };
                        self.pending = 2;
                        0xE2
                    }
                    code => code as u8,
                }
            }
            // The quote and the backslash stand for themselves.
            other => other,
        })
    }
}

// --- Encoding ---------------------------------------------------------------

/// The canonical form of `data`; `None` for data that is not JSON, and for `null`.
pub fn encode(data: &str) -> Option<String> {
    encode_as(data, true).filter(|out| out != "null")
}

/// `data` as `serde_json` writes the value it holds, each number with its
/// text: the canonical form without Go's escapes for `<`, `>`, `&`, U+2028
/// and U+2029. `None` for data that is not JSON; `null` is `null`.
pub fn encode_plain(data: &str) -> Option<String> {
    encode_as(data, false)
}

fn encode_as(data: &str, html: bool) -> Option<String> {
    let mut encoder = Encoder {
        src: data,
        b: data.as_bytes(),
        i: 0,
        out: String::with_capacity(data.len() + data.len() / 8),
        members: Vec::new(),
        moved: String::new(),
        html,
    };
    encoder.whitespace();
    encoder.value(MAX_DEPTH)?;
    encoder.whitespace();
    (encoder.i == data.len()).then_some(encoder.out)
}

/// One member of an object being encoded: its key, and where `"key":value`
/// lies in the output.
struct Member<'a> {
    key: Cow<'a, str>,
    start: usize,
    end: usize,
}

struct Encoder<'a> {
    src: &'a str,
    b: &'a [u8],
    i: usize,
    out: String,
    /// The members of the objects being encoded, the innermost object's last.
    members: Vec<Member<'a>>,
    /// An object's encoded members while they are put in order.
    moved: String,
    /// Whether the characters Go escapes for HTML, U+2028 and U+2029 are
    /// written as escapes.
    html: bool,
}

/// Writes `c` as the encoder writes a character of a string, with Go's
/// escapes for HTML and line separators when `html` is set.
fn write_char(out: &mut String, c: char, html: bool) {
    match c {
        '<' | '>' | '&' | '\u{2028}' | '\u{2029}' if !html => out.push(c),
        '"' => out.push_str("\\\""),
        '\\' => out.push_str("\\\\"),
        '\u{8}' => out.push_str("\\b"),
        '\u{c}' => out.push_str("\\f"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        '<' => out.push_str("\\u003c"),
        '>' => out.push_str("\\u003e"),
        '&' => out.push_str("\\u0026"),
        '\u{2028}' => out.push_str("\\u2028"),
        '\u{2029}' => out.push_str("\\u2029"),
        c if c < ' ' => {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.push_str("\\u00");
            out.push(HEX[c as usize >> 4] as char);
            out.push(HEX[c as usize & 15] as char);
        }
        c => out.push(c),
    }
}

impl<'a> Encoder<'a> {
    fn peek(&self) -> u8 {
        self.b.get(self.i).copied().unwrap_or(0)
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == byte;
        self.i += usize::from(found);
        found
    }

    fn whitespace(&mut self) {
        while matches!(self.peek(), b' ' | b'\n' | b'\t' | b'\r') {
            self.i += 1;
        }
    }

    fn value(&mut self, depth: usize) -> Option<()> {
        match self.peek() {
            b'"' => self.string(),
            b'{' if depth > 0 => self.object(depth - 1),
            b'[' if depth > 0 => self.array(depth - 1),
            b't' => self.literal("true"),
            b'f' => self.literal("false"),
            b'n' => self.literal("null"),
            b'-' | b'0'..=b'9' => self.number(),
            _ => None,
        }
    }

    fn literal(&mut self, text: &'static str) -> Option<()> {
        self.b[self.i..].starts_with(text.as_bytes()).then(|| {
            self.i += text.len();
            self.out.push_str(text);
        })
    }

    fn digits(&mut self) -> Option<()> {
        let start = self.i;
        while self.peek().is_ascii_digit() {
            self.i += 1;
        }
        (self.i > start).then(|| self.out.push_str(&self.src[start..self.i]))
    }

    /// A number with its digits as written; the exponent marker becomes `e`
    /// followed by its sign.
    fn number(&mut self) -> Option<()> {
        if self.eat(b'-') {
            self.out.push('-');
        }
        if self.eat(b'0') {
            self.out.push('0');
            // Nothing but one zero starts with a zero.
            if self.peek().is_ascii_digit() {
                return None;
            }
        } else {
            self.digits()?;
        }
        if self.eat(b'.') {
            self.out.push('.');
            self.digits()?;
        }
        if self.eat(b'e') || self.eat(b'E') {
            self.out.push('e');
            let negative = self.eat(b'-');
            if !negative {
                self.eat(b'+');
            }
            self.out.push(if negative { '-' } else { '+' });
            self.digits()?;
        }
        Some(())
    }

    fn hex4(&mut self) -> Option<u32> {
        let hex = self.src.get(self.i..self.i + 4)?;
        // `from_str_radix` alone would take a sign.
        let code = hex.bytes().all(|b| b.is_ascii_hexdigit()).then(|| u32::from_str_radix(hex, 16).ok())??;
        self.i += 4;
        Some(code)
    }

    /// The character of a `\u` escape, whose four digits start at `i`: a
    /// surrogate only as the first half of a pair.
    fn unicode_escape(&mut self) -> Option<char> {
        let code = match self.hex4()? {
            high @ 0xD800..=0xDBFF => {
                if !(self.eat(b'\\') && self.eat(b'u')) {
                    return None;
                }
                let low = self.hex4()?;
                if !(0xDC00..=0xDFFF).contains(&low) {
                    return None;
                }
                0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00)
            }
            code => code,
        };
        // A lone second half is no character.
        char::from_u32(code)
    }

    fn string(&mut self) -> Option<()> {
        self.i += 1;
        self.out.push('"');
        let mut copied = self.i;
        loop {
            while !ATTENTION[usize::from(*self.b.get(self.i)?)] {
                self.i += 1;
            }
            let separator = if self.b[self.i] == 0xE2 { line_separator(self.b, self.i) } else { None };
            let escaped = match self.b[self.i] {
                // Another character of three bytes is copied with the rest.
                0xE2 => self.html && separator.is_some(),
                b'<' | b'>' | b'&' => self.html,
                _ => true,
            };
            if !escaped {
                self.i += 1;
                continue;
            }
            self.out.push_str(&self.src[copied..self.i]);
            match self.b[self.i] {
                b'"' => {
                    self.i += 1;
                    self.out.push('"');
                    return Some(());
                }
                b'\\' => {
                    self.i += 2;
                    let c = match *self.b.get(self.i - 1)? {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => self.unicode_escape()?,
                        _ => return None,
                    };
                    write_char(&mut self.out, c, self.html);
                }
                c @ (b'<' | b'>' | b'&') => {
                    self.i += 1;
                    write_char(&mut self.out, c as char, true);
                }
                0xE2 => {
                    self.i += 3;
                    self.out.push_str(if separator == Some(0xA8) { "\\u2028" } else { "\\u2029" });
                }
                // A control character is not allowed in a string.
                _ => return None,
            }
            copied = self.i;
        }
    }

    fn array(&mut self, depth: usize) -> Option<()> {
        self.i += 1;
        self.out.push('[');
        self.whitespace();
        if self.eat(b']') {
            self.out.push(']');
            return Some(());
        }
        loop {
            self.value(depth)?;
            self.whitespace();
            if self.eat(b']') {
                self.out.push(']');
                return Some(());
            }
            if !self.eat(b',') {
                return None;
            }
            self.out.push(',');
            self.whitespace();
        }
    }

    fn object(&mut self, depth: usize) -> Option<()> {
        self.i += 1;
        self.out.push('{');
        self.whitespace();
        if self.eat(b'}') {
            self.out.push('}');
            return Some(());
        }
        let first = self.members.len();
        let mut ordered = true;
        loop {
            if self.peek() != b'"' {
                return None;
            }
            if self.members.len() > first {
                self.out.push(',');
            }
            let (start, token) = (self.out.len(), self.i);
            self.string()?;
            let written = &self.src[token + 1..self.i - 1];
            let key = if written.contains('\\') {
                // The token is a JSON string: the encoder has just read it.
                Cow::Owned(serde_json::from_str::<String>(&self.src[token..self.i]).ok()?)
            } else {
                Cow::Borrowed(written)
            };
            self.whitespace();
            if !self.eat(b':') {
                return None;
            }
            self.out.push(':');
            self.whitespace();
            self.value(depth)?;
            ordered &= self.members[first..].last().is_none_or(|last| last.key < key);
            self.members.push(Member { key, start, end: self.out.len() });
            self.whitespace();
            if self.eat(b'}') {
                break;
            }
            if !self.eat(b',') {
                return None;
            }
            self.whitespace();
        }
        if !ordered {
            self.put_in_order(first);
        }
        self.members.truncate(first);
        self.out.push('}');
        Some(())
    }

    /// Writes the members from `first` on again in the order of their keys,
    /// the last one of those with the same key.
    fn put_in_order(&mut self, first: usize) {
        let base = self.members[first].start;
        self.moved.clear();
        self.moved.push_str(&self.out[base..]);
        self.out.truncate(base);
        let members = &mut self.members[first..];
        // Stable: members with the same key stay in the order they were written in.
        members.sort_by(|a, b| a.key.cmp(&b.key));
        let mut written = false;
        for (i, member) in members.iter().enumerate() {
            if members.get(i + 1).is_some_and(|next| next.key == member.key) {
                continue;
            }
            if written {
                self.out.push(',');
            }
            written = true;
            self.out.push_str(&self.moved[member.start - base..member.end - base]);
        }
    }
}

// --- Reading canonical text -------------------------------------------------

/// The end of the string token of compact JSON that starts at `start`: past
/// its closing quote, or the end of the text when it has none.
pub(crate) fn string_end(text: &str, start: usize) -> usize {
    let b = text.as_bytes();
    let mut i = start + 1;
    loop {
        let Some(quote) = text.get(i..).and_then(|rest| rest.find('"')) else { return b.len() };
        let quote = i + quote;
        // A quote after an odd number of backslashes is an escaped one.
        let escapes = b[i..quote].iter().rev().take_while(|c| **c == b'\\').count();
        i = quote + 1;
        if escapes % 2 == 0 {
            return i;
        }
    }
}

/// The end of the value of compact JSON that starts at `i`: the comma or the
/// closing bracket after it, or the end of the text.
fn value_end(text: &str, mut i: usize) -> usize {
    let b = text.as_bytes();
    let mut depth = 0usize;
    loop {
        match b.get(i) {
            None => return b.len(),
            Some(b'"') => {
                i = string_end(text, i);
                if depth == 0 {
                    return i;
                }
            }
            Some(b'{' | b'[') => {
                depth += 1;
                i += 1;
            }
            Some(b'}' | b']') => {
                if depth == 0 {
                    return i;
                }
                depth -= 1;
                i += 1;
                if depth == 0 {
                    return i;
                }
            }
            Some(b',') if depth == 0 => return i,
            Some(_) => i += 1,
        }
    }
}

/// The content of a canonical string token (`"…"`); `None` for another value.
pub fn string_content(token: &str) -> Option<Cow<'_, str>> {
    let inner = token.strip_prefix('"')?.strip_suffix('"')?;
    if inner.contains('\\') {
        serde_json::from_str::<String>(token).ok().map(Cow::Owned)
    } else {
        Some(Cow::Borrowed(inner))
    }
}

/// Where the members of a canonical object lie, in order: each key's token
/// and its value. Nothing for a value that is not an object.
fn member_spans(canonical: &str) -> impl Iterator<Item = (std::ops::Range<usize>, std::ops::Range<usize>)> {
    let b = canonical.as_bytes();
    let mut i = if b.first() == Some(&b'{') && b.get(1) != Some(&b'}') { 1 } else { b.len() };
    std::iter::from_fn(move || {
        if i >= b.len() {
            return None;
        }
        let key_end = value_end(canonical, i);
        // Past the colon.
        let start = key_end + 1;
        let end = value_end(canonical, start);
        let spans = (i..key_end, start..end);
        // Past the comma, or the closing brace.
        i = end + 1;
        Some(spans)
    })
}

/// The members of a canonical object, in order: each key (its content) and
/// its value's text. Nothing for a value that is not an object.
pub fn members(canonical: &str) -> impl Iterator<Item = (Cow<'_, str>, &str)> {
    member_spans(canonical)
        .map_while(|(key, value)| Some((string_content(canonical.get(key)?)?, canonical.get(value)?)))
}

/// The text of the member `key` of a canonical object.
pub fn member<'a>(canonical: &'a str, key: &str) -> Option<&'a str> {
    members(canonical).find(|(k, _)| k == key).map(|(_, value)| value)
}

/// A canonical object without its member `key`; any other value as it is.
pub fn without_member<'a>(canonical: &'a str, key: &str) -> Cow<'a, str> {
    let is_key = |span: &std::ops::Range<usize>| {
        canonical.get(span.clone()).and_then(string_content).is_some_and(|content| content == key)
    };
    let Some((name, value)) = member_spans(canonical).find(|(name, _)| is_key(name)) else {
        return Cow::Borrowed(canonical);
    };
    // The member goes with the comma after it, or the one before the last member.
    let (start, end) = match canonical.as_bytes().get(value.end) {
        Some(b',') => (name.start, value.end + 1),
        _ if name.start > 1 => (name.start - 1, value.end),
        _ => (name.start, value.end),
    };
    match (canonical.get(..start), canonical.get(end..)) {
        (Some(before), Some(after)) => Cow::Owned([before, after].concat()),
        _ => Cow::Borrowed(canonical),
    }
}

/// The elements of a canonical array, in order; nothing for another value.
pub fn elements(canonical: &str) -> impl Iterator<Item = &str> {
    let b = canonical.as_bytes();
    let mut i = if b.first() == Some(&b'[') && b.get(1) != Some(&b']') { 1 } else { b.len() };
    std::iter::from_fn(move || {
        if i >= b.len() {
            return None;
        }
        let end = value_end(canonical, i);
        let value = canonical.get(i..end)?;
        i = end + 1;
        Some(value)
    })
}

/// Canonical JSON as a value for a serializer. `serde_json` writes the text
/// as it is; a serializer of another kind gets its members and elements one
/// by one, each number as `serde_json` reads its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Json<'a>(pub &'a str);

impl serde::Serialize for Json<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeMap, SerializeSeq};
        use serde_json::value::RawValue;
        // `serde_json` reads no raw value from an object whose first key
        // starts with its own marker for one: that object is written member
        // by member.
        if let Ok(raw) = serde_json::from_str::<&RawValue>(self.0) {
            return raw.serialize(s);
        }
        match self.0.as_bytes().first() {
            Some(b'{') => {
                let mut map = s.serialize_map(None)?;
                for (key, value) in members(self.0) {
                    map.serialize_entry(&*key, &Json(value))?;
                }
                map.end()
            }
            Some(b'[') => {
                let mut seq = s.serialize_seq(None)?;
                for value in elements(self.0) {
                    seq.serialize_element(&Json(value))?;
                }
                seq.end()
            }
            _ => Err(S::Error::custom("not canonical JSON")),
        }
    }
}
