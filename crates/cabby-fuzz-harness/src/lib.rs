//! Cabby's wire-parser fuzz targets.
//!
//! Each `run_<target>` takes the fuzzer's bytes, feeds them to one family of
//! parsers and checks the properties Cabby relies on (no panic, bounded
//! output, failing closed). The `fuzz/` package wraps each one in a
//! `libfuzzer_sys::fuzz_target!` (nightly, `cargo fuzz`), and
//! `tests/corpus_replay.rs` runs every file of `fuzz/corpus/<target>/` and
//! `fuzz/regressions/<target>/` through the same function on stable Rust.
//!
//! Inputs that carry several fields separate them with NUL bytes; targets with
//! modes read the mode from the first byte (an ASCII digit selects its
//! value). `fuzz/README.md` describes each target's input.

use cabby_core::encoders::{
    Encoder, MsgpackEncoder, ProtobufEncoder, ProtobufExtEncoder, decode_protobuf_reply, msgpack,
};

mod gojson_deep;
mod gorilla_frames;
mod gourl;
mod input;
mod jwt;
mod message_verifier;
mod pusher;
mod sse_ds;

/// Go `net/url` ports, the session URL's restore credential and the
/// `allowed_origins` matcher.
pub fn run_gourl(data: &[u8]) {
    gourl::run(data);
}

/// JSON nesting: Go's syntax check, client messages and replies on ordinary
/// threads (serde_json's limit) and on a 64 MiB deep-nesting thread (Go's).
pub fn run_gojson_deep(data: &[u8]) {
    gojson_deep::run(data);
}

/// WebSocket client frames through the gorilla/websocket frame checks and
/// tungstenite, whole and cut in chunks.
pub fn run_gorilla_frames(data: &[u8]) {
    gorilla_frames::run(data);
}

/// HMAC JWT verification and the JWT identifier, raw tokens and tokens signed
/// with a test key.
pub fn run_jwt(data: &[u8]) {
    jwt::run(data);
}

/// The Rails-compatible message verifier, raw messages and messages signed
/// with the input's key.
pub fn run_message_verifier(data: &[u8]) {
    message_verifier::run(data);
}

/// The Pusher protocol encoder, presence data, signatures, the REST API (raw
/// and correctly signed requests) and cache channel refusals.
pub fn run_pusher(data: &[u8]) {
    pusher::run(data);
}

/// SSE subscribe requests and encoding, Durable Streams parameters, offsets,
/// cursors and frames, and connection request info.
pub fn run_sse_ds(data: &[u8]) {
    sse_ds::run(data);
}

/// A raw MessagePack value and the command envelope built from it.
pub fn run_msgpack_decode(data: &[u8]) {
    if let Ok(value) = msgpack::decode(data) {
        let canonical = msgpack::encode(&value).expect("decoded value fits MessagePack");
        assert_eq!(msgpack::decode(&canonical).unwrap(), value);
        let _ = MsgpackEncoder.decode(data);
    } else {
        assert!(MsgpackEncoder.decode(data).is_err());
    }
}

/// A raw Protobuf command, also read as both reply layouts to exercise
/// embedded MessagePack bodies that only the receiving client reads.
pub fn run_protobuf_decode(data: &[u8]) {
    assert_eq!(ProtobufEncoder.decode(data), ProtobufExtEncoder.decode(data));
    for extended in [false, true] {
        let _ = decode_protobuf_reply(data, extended);
    }
}

/// A target: its name (`fuzz/fuzz_targets/<name>.rs`, `fuzz/corpus/<name>/`),
/// its `run_*` function and its `-max_len`.
pub type Target = (&'static str, fn(&[u8]), usize);

/// Every target.
pub const TARGETS: &[Target] = &[
    ("fuzz_gourl", run_gourl, 8192),
    ("fuzz_gojson_deep", run_gojson_deep, 65536),
    ("fuzz_gorilla_frames", run_gorilla_frames, 131_072),
    ("fuzz_jwt", run_jwt, 140_000),
    ("fuzz_message_verifier", run_message_verifier, 65536),
    ("fuzz_msgpack_decode", run_msgpack_decode, 65536),
    ("fuzz_protobuf_decode", run_protobuf_decode, 65536),
    ("fuzz_pusher", run_pusher, 131_072),
    ("fuzz_sse_ds", run_sse_ds, 65536),
];
