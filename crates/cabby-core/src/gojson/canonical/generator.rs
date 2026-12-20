//! Random broadcast data for the tests of [`super`]: JSON documents written
//! the ways publishers write them (compact or spaced, keys in any order, any
//! escape, any number form), and documents that are not quite JSON.

/// A small deterministic generator (xorshift64*), so that a failure names its seed.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    /// True `percent` times in a hundred.
    pub(crate) fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

/// How one document is written.
struct Style {
    /// Percent of the places that may hold whitespace that do.
    whitespace: usize,
    /// Keys are written in ascending order, each once.
    sorted: bool,
    /// Percent of strings and numbers written in a form the encoder would not write.
    odd: usize,
    /// Percent of tokens that are not JSON.
    broken: usize,
}

const NUMBERS: &[&str] = &[
    "0",
    "1",
    "-1",
    "7",
    "42",
    "-273",
    "1700000000",
    "9007199254740993",
    "18446744073709551615",
    "18446744073709551616",
    "-9223372036854775808",
    "-9223372036854775809",
    "123456789012345678901234567890",
    "0.5",
    "-0.25",
    "3.14159",
    "0.1",
    "1.5e+300",
    "1e-7",
    "2.5e-10",
    "1e+21",
    "6.02e+23",
    "4.9e-324",
];

const ODD_NUMBERS: &[&str] = &[
    "-0", "-0.0", "0.0", "1.0", "1.50", "100.000", "1E2", "1e2", "1E+2", "1e-2", "1E-2", "0e0", "0E+0", "-1.5E10",
    "1e999", "-1e999", "1e-999", "1.0e+1", "12e00", "0.000000", "1e+0002",
];

const BROKEN_NUMBERS: &[&str] =
    &["01", "-", "1.", ".5", "1e", "1e+", "+1", "0x10", "1.e3", "--1", "1_000", "NaN", "-01"];

const PLAIN: &[&str] = &[
    "a",
    "b",
    "c",
    "d",
    "k",
    "z",
    "A",
    "Z",
    "0",
    "9",
    " ",
    "_",
    "-",
    "/",
    ".",
    ":",
    ",",
    "{",
    "}",
    "[",
    "]",
    "'",
    "~",
    "\u{7f}",
    "\u{e9}",
    "\u{df}",
    "\u{4e2d}",
    "\u{1f600}",
    "\u{fffd}",
    "\u{2027}",
    "\u{202a}",
    "\u{e000}",
    "\\\"",
    "\\\\",
    "\\n",
    "\\r",
    "\\t",
    "\\b",
    "\\f",
    "\\u0000",
    "\\u0001",
    "\\u000b",
    "\\u001f",
    "\\u003c",
    "\\u003e",
    "\\u0026",
    "\\u2028",
    "\\u2029",
];

const ODD: &[&str] = &[
    "<",
    ">",
    "&",
    "\u{2028}",
    "\u{2029}",
    "\\/",
    "\\u0008",
    "\\u0009",
    "\\u000a",
    "\\u000A",
    "\\u000c",
    "\\u000d",
    "\\u001F",
    "\\u003C",
    "\\u003E",
    "\\u0041",
    "\\u0061",
    "\\u007f",
    "\\u00e9",
    "\\u00E9",
    "\\u4e2d",
    "\\u2027",
    "\\ud83d\\ude00",
    "\\uD83D\\uDE00",
    "\\u0022",
    "\\u005c",
    "\\u0020",
    "\\uffff",
    "\\ue000",
];

const BROKEN: &[&str] = &[
    "\\ud800",
    "\\udc00",
    "\\ud83d",
    "\\ud83dx",
    "\\ud83d\\u0041",
    "\\ude00\\ud83d",
    "\\x41",
    "\\u12",
    "\\u12g4",
    "\\a",
    "\u{1}",
    "\n",
    "\t",
    "\u{1f}",
    "\\",
];

const KEYS: &[&str] =
    &["a", "b", "c", "aa", "ab", "B", "id", "type", "data", "event", "info", "z", "\u{e9}", "", "10", "9"];

const ODD_KEYS: &[&str] =
    &["\\u0061", "\\u0062", "<", "a\\u0000", "a\\n", "\\/", "\\u00e9", "\u{2028}", "a&b", "\\u003c"];

fn whitespace(rng: &mut Rng, style: &Style, out: &mut String) {
    while rng.chance(style.whitespace) {
        out.push_str(rng.pick(&[" ", " ", "\n", "\t", "\r", "  "]));
    }
}

fn string(rng: &mut Rng, style: &Style, out: &mut String) {
    out.push('"');
    let len = if rng.chance(5) { 20 + rng.below(40) } else { rng.below(6) };
    for _ in 0..len {
        let piece = if rng.chance(style.broken) {
            rng.pick(BROKEN)
        } else if rng.chance(style.odd) {
            rng.pick(ODD)
        } else {
            rng.pick(PLAIN)
        };
        out.push_str(piece);
    }
    out.push('"');
}

fn key(rng: &mut Rng, style: &Style, out: &mut String) {
    if rng.chance(style.broken) {
        return out.push_str(rng.pick(&["a", "1", "null", "\"\\ud800\"", "'a'", "\"a\n\""]));
    }
    out.push('"');
    out.push_str(if rng.chance(style.odd) { rng.pick(ODD_KEYS) } else { rng.pick(KEYS) });
    if rng.chance(15) {
        out.push_str(rng.pick(KEYS));
    }
    out.push('"');
}

fn number(rng: &mut Rng, style: &Style, out: &mut String) {
    if rng.chance(style.broken) {
        out.push_str(rng.pick(BROKEN_NUMBERS));
    } else if rng.chance(style.odd) {
        out.push_str(rng.pick(ODD_NUMBERS));
    } else if rng.chance(30) {
        out.push_str(&(rng.next() as i64 >> rng.below(64)).to_string());
    } else {
        out.push_str(rng.pick(NUMBERS));
    }
}

fn value(rng: &mut Rng, style: &Style, depth: usize, out: &mut String) {
    let kind = if depth == 0 { rng.below(6) } else { rng.below(10) };
    match kind {
        0 => {
            out.push_str(if rng.chance(style.broken) { rng.pick(&["nul", "True", "undefined", "nil"]) } else { "null" })
        }
        1 => out.push_str(rng.pick(&["true", "false"])),
        2 | 3 => number(rng, style, out),
        4 | 5 => string(rng, style, out),
        6 | 7 => {
            out.push('[');
            let len = rng.below(5);
            for i in 0..len {
                whitespace(rng, style, out);
                value(rng, style, depth - 1, out);
                whitespace(rng, style, out);
                if i + 1 < len || rng.chance(style.broken) {
                    out.push(',');
                }
            }
            whitespace(rng, style, out);
            out.push(if rng.chance(style.broken) { '}' } else { ']' });
        }
        _ => {
            out.push('{');
            let len = rng.below(6);
            let mut keys: Vec<String> = (0..len)
                .map(|_| {
                    let mut k = String::new();
                    key(rng, style, &mut k);
                    k
                })
                .collect();
            if style.sorted {
                keys.sort();
                keys.dedup();
            }
            let len = keys.len();
            for (i, k) in keys.iter().enumerate() {
                whitespace(rng, style, out);
                out.push_str(k);
                whitespace(rng, style, out);
                out.push(if rng.chance(style.broken) { '=' } else { ':' });
                whitespace(rng, style, out);
                value(rng, style, depth - 1, out);
                whitespace(rng, style, out);
                if i + 1 < len || rng.chance(style.broken) {
                    out.push(',');
                }
            }
            whitespace(rng, style, out);
            out.push('}');
        }
    }
}

/// One document: most are JSON, some compact with sorted keys (what the
/// encoder itself writes), some spaced or unsorted, a few damaged.
pub(crate) fn document(rng: &mut Rng) -> String {
    let style = match rng.below(10) {
        0..=2 => Style { whitespace: 0, sorted: true, odd: 0, broken: 0 },
        3 => Style { whitespace: 0, sorted: true, odd: 10, broken: 0 },
        4 | 5 => Style { whitespace: 0, sorted: false, odd: 5, broken: 0 },
        6 => Style { whitespace: 25, sorted: false, odd: 25, broken: 0 },
        7 => Style { whitespace: 10, sorted: true, odd: 50, broken: 0 },
        8 => Style { whitespace: 5, sorted: false, odd: 10, broken: 2 },
        _ => Style { whitespace: 0, sorted: false, odd: 0, broken: 0 },
    };
    let mut out = String::new();
    whitespace(rng, &style, &mut out);
    let depth = if rng.chance(15) { 0 } else { 1 + rng.below(4) };
    // Publishers send objects and arrays far more often than bare values.
    if depth > 0 && rng.chance(70) {
        loop {
            let start = out.len();
            value(rng, &style, depth, &mut out);
            if out[start..].starts_with(['{', '[']) {
                break;
            }
            out.truncate(start);
        }
    } else {
        value(rng, &style, depth, &mut out);
    }
    whitespace(rng, &style, &mut out);
    if rng.chance(6) {
        damage(rng, &mut out);
    }
    out
}

/// Removes, inserts or replaces one character, or cuts the document short.
fn damage(rng: &mut Rng, doc: &mut String) {
    let mut chars: Vec<char> = doc.chars().collect();
    let junk = ['{', '}', '[', ']', ',', ':', '"', '\\', ' ', '0', 'e', '.', '-', 'n', 'u'];
    let at = if chars.is_empty() { 0 } else { rng.below(chars.len()) };
    match rng.below(4) {
        0 if !chars.is_empty() => {
            chars.remove(at);
        }
        1 => chars.insert(at, junk[rng.below(junk.len())]),
        2 if !chars.is_empty() => chars[at] = junk[rng.below(junk.len())],
        _ => chars.truncate(at),
    }
    *doc = chars.into_iter().collect();
}

/// Documents chosen by hand: the limits of nesting, bare values, and the
/// forms the generator reaches rarely.
pub(crate) fn chosen() -> Vec<String> {
    let mut docs: Vec<String> = [
        "",
        " ",
        "null",
        " null ",
        "nul",
        "true",
        "false",
        "0",
        "-0",
        "1.50",
        "1E2",
        "1e2",
        "1e-2",
        "123abc",
        "\"\"",
        "\"a\"",
        "\"<a href=\\\"x\\\">&amp;</a>\"",
        "\"\\u003cdiv\\u003e\\u0026\\u2028\\u2029\"",
        "\"\\u003Cdiv\\u003E\"",
        "\"\u{2028}\u{2029}\"",
        "\"\\ud800\"",
        "\"\\udc00\"",
        "\"\\ud83d\\ude00\"",
        "\"\u{1f600}\"",
        "\"\\/\"",
        "\"\\u007f\u{7f}\"",
        "\"\\b\\f\\n\\r\\t\\u0008\\u000c\\u000a\\u000d\\u0009\\u000b\"",
        "[]",
        "{}",
        "[ ]",
        "{ }",
        "[1,2,3]",
        "[1, 2, 3]",
        "[1,2,3,]",
        "[,]",
        "{\"a\":1}",
        "{\"a\": 1}",
        "{\"a\":1,}",
        "{\"a\":1,\"a\":2}",
        "{\"a\":1,\"b\":2,\"a\":3}",
        "{\"b\":1,\"a\":2}",
        "{\"b\":null, \"a\":[1.50, -0]}",
        "{\"a\":{\"b\":{\"c\":[{\"z\":1,\"y\":2}]}}}",
        "{\"ab\":1,\"a\":2,\"b\":3,\"\":4}",
        "{\"\\u0061\":1,\"b\":2}",
        "{\"b\":1,\"\\u0061\":2}",
        "{\"a\":1,\"\\u0061\":2}",
        "{\"a\\n\":1,\"a\":2}",
        "{\"<\":1,\"=\":2,\">\":3}",
        "{\"\u{e9}\":1,\"z\":2,\"\u{1f600}\":3,\"\u{ffff}\":4}",
        "{\"a\":1}{\"b\":2}",
        "{\"a\":1} x",
        "{\"a\":1}\n",
        "{\"id\":10,\"type\":\"join\",\"info\":{\"name\":\"<b>\",\"n\":1.0}}",
        "{\"event\":\"msg\",\"data\":{\"text\":\"hi\",\"n\":1E3}}",
        "{\"event\":\"msg\",\"data\":\"{\\\"a\\\":1}\"}",
        "{\"data\":null,\"event\":\"e\"}",
        "[1e999,-1e999,1e-999]",
        "[18446744073709551615,18446744073709551616,-9223372036854775808,-9223372036854775809]",
        "[0.1,0.10,1.0,100,1e2,1E+2,1e+2]",
        "\u{feff}{}",
        "{\"a\":\"\u{1}\"}",
        "{\"a\":\"\\u0001\"}",
        "[\"\\u00e9\",\"\u{e9}\",\"\\u00E9\"]",
        "{\"message\":\"hello\",\"user\":\"bob\",\"at\":1700000000}",
        "{\"user\":\"bob\",\"message\":\"hello\",\"at\":1700000000}",
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    for n in [1, 2, 126, 127, 128, 129, 200] {
        docs.push(format!("{}{}", "[".repeat(n), "]".repeat(n)));
        docs.push(format!("{}1{}", "{\"a\":".repeat(n), "}".repeat(n)));
        docs.push(format!("{}{}", "[{\"b\":2,\"a\":".repeat(n / 2), "}]".repeat(n / 2)));
        docs.push(format!("{}\"x\"{}", "[".repeat(n), "]".repeat(n)));
    }
    docs
}

/// The documents of the recorded comparison, in order.
pub(crate) fn recorded_documents() -> Vec<String> {
    let mut docs = chosen();
    let mut rng = Rng::new(0x00CA_BB1E);
    docs.extend((0..1400).map(|_| document(&mut rng)));
    docs
}
