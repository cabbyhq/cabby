//! `fuzz_gojson_deep`: mode `0` takes the rest of the input as a JSON
//! document; mode `1` builds one from `<shape><depth>:<leaf>`, `<leaf>`
//! nested `<depth>` levels deep (the wrapping object included) in arrays
//! (`a`), objects (`o`), a client message's `data` (`m`), its presence `info`
//! (`p`), a reply's `message` (`r`) or an identifier field (`s`).
//!
//! The document is decoded on the calling thread, where serde_json's limit
//! (128 levels) applies, and on one worker thread with a 64 MiB stack, the
//! deep-nesting thread's, where Go's limit ([`MAX_NESTING_DEPTH`]) applies.
//! The worker is started once and reused: what it keeps from a document is
//! sent back, so it must be bounded ([`MAX_KEPT_DEPTH`]).

use std::any::Any;
use std::borrow::Cow;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Mutex, OnceLock, PoisonError};

use cabby_core::common::{Message, MessageData, Reply};
use cabby_core::fuzzing::{MAX_KEPT_DEPTH, MAX_NESTING_DEPTH, enter_deep_thread, nests_deeper};
use cabby_core::gojson::{self, deep, syntax};
use serde_json::Value;

use crate::input::{json_depth, mode};

/// serde_json's nesting limit on ordinary threads: a document this deep fails.
const DEFAULT_LIMIT: usize = 128;

/// The deepest document mode `1` builds: past Go's limit.
const MAX_BUILT_DEPTH: usize = MAX_NESTING_DEPTH + 8;

/// The deep-nesting thread's stack (`gojson::deep`).
const DEEP_STACK_SIZE: usize = 64 << 20;

pub(crate) fn run(data: &[u8]) {
    let Some((mode, rest)) = mode(data, 2) else { return };
    let doc: Cow<'_, [u8]> = match mode {
        1 => build(rest).map_or(Cow::Borrowed(rest), Cow::Owned),
        _ => Cow::Borrowed(rest),
    };
    let depth = json_depth(&doc);
    ordinary_thread(&doc, depth);
    let kept = on_deep_thread(doc.into_owned());
    // Dropped here, on a thread with an ordinary stack.
    for value in &kept {
        assert!(!nests_deeper(value, MAX_KEPT_DEPTH), "a value kept from the deep thread nests too deep");
    }
    drop(kept);
}

/// The document mode `1` describes, if `rest` is `<shape><depth>:<leaf>`.
fn build(rest: &[u8]) -> Option<Vec<u8>> {
    let (&shape, rest) = rest.split_first()?;
    let colon = rest.iter().position(|b| *b == b':')?;
    let digits = std::str::from_utf8(&rest[..colon]).ok().filter(|d| (1..=6).contains(&d.len()))?;
    let depth = digits.parse::<usize>().ok()?.clamp(1, MAX_BUILT_DEPTH);
    let leaf: &[u8] = match &rest[colon + 1..] {
        [] => b"1",
        leaf => leaf,
    };
    let arrays = |n: usize| [b"[".repeat(n), leaf.to_vec(), b"]".repeat(n)].concat();
    let wrap = |head: &[u8], inner: Vec<u8>, tail: &[u8]| [head, &inner, tail].concat();
    Some(match shape {
        b'o' => [br#"{"a":"#.repeat(depth), leaf.to_vec(), b"}".repeat(depth)].concat(),
        b'm' => wrap(br#"{"command":"message","identifier":"{}","data":"#, arrays(depth - 1), b"}"),
        b'p' => wrap(
            br#"{"command":"join","presence":{"type":"join","id":"1","info":"#,
            arrays(depth.saturating_sub(2)),
            b"}}",
        ),
        b'r' => wrap(br#"{"identifier":"{}","message":"#, arrays(depth - 1), b"}"),
        b's' => wrap(br#"{"stream":"x","channel":"#, arrays(depth - 1), b"}"),
        _ => arrays(depth),
    })
}

/// An ordinary thread: the values decoded stay within serde_json's limit (a
/// deeper one fails with the error that sends the message to a deep-nesting
/// thread), a document nested past Go's limit fails as in Go (also in a field
/// that is skipped), and Go's syntax error wins over a decoding error.
fn ordinary_thread(doc: &[u8], depth: usize) {
    let syntax = syntax::syntax_error(doc);
    let message = Message::from_json(doc);
    let reply = Reply::from_json(doc);
    let fields = std::str::from_utf8(doc).ok().map(|s| gojson::decode_string_fields(s, "T", &["channel", "stream"]));

    for error in [message.as_ref().err().map(|e| &e.0), reply.as_ref().err().map(|e| &e.0)].into_iter().flatten() {
        if deep::hit_default_limit(error) {
            assert!(depth >= DEFAULT_LIMIT, "the nesting limit hit at {depth} levels: {error}");
        }
    }
    if depth > MAX_NESTING_DEPTH {
        assert!(message.is_err(), "a message nested {depth} levels decoded");
        assert!(reply.is_err(), "a reply nested {depth} levels decoded");
        assert!(fields.as_ref().is_none_or(Result::is_err), "fields nested {depth} levels decoded");
    }
    if let Ok(message) = &message {
        let data = match &message.data {
            Some(MessageData::Json(data)) => Some(data),
            _ => None,
        };
        let info = message.presence.as_ref().and_then(|p| p.info.as_ref());
        for value in data.into_iter().chain(info) {
            assert!(!nests_deeper(value, DEFAULT_LIMIT), "a value nested past serde_json's limit decoded");
        }
    }
    if let Some(value) = reply.as_ref().ok().and_then(|r| r.message.as_ref()) {
        assert!(!nests_deeper(value, DEFAULT_LIMIT), "a reply message nested past serde_json's limit decoded");
    }
    if let Some(syntax) = syntax {
        assert_eq!(Some(&syntax), message.as_ref().err().map(|e| &e.0), "message error for a syntax error");
        assert_eq!(Some(&syntax), reply.as_ref().err().map(|e| &e.0), "reply error for a syntax error");
    }
}

/// What the deep thread keeps from a document: bounded values only.
type Kept = Vec<Value>;

type Job = Vec<u8>;
type Done = Result<Kept, Box<dyn Any + Send>>;

/// The worker: one thread with the deep-nesting stack, started on first use.
fn worker() -> &'static Mutex<(Sender<Job>, Receiver<Done>)> {
    static WORKER: OnceLock<Mutex<(Sender<Job>, Receiver<Done>)>> = OnceLock::new();
    WORKER.get_or_init(|| {
        let (jobs, job_rx) = mpsc::channel::<Job>();
        let (done_tx, done) = mpsc::channel::<Done>();
        std::thread::Builder::new()
            .name("cabby-fuzz-deep-json".into())
            .stack_size(DEEP_STACK_SIZE)
            .spawn(move || {
                enter_deep_thread();
                for doc in job_rx {
                    let result = panic::catch_unwind(AssertUnwindSafe(|| deep_thread(&doc)));
                    if done_tx.send(result).is_err() {
                        return;
                    }
                }
            })
            .expect("the deep-nesting worker starts");
        Mutex::new((jobs, done))
    })
}

/// Runs [`deep_thread`] on the worker; its panic is the caller's.
fn on_deep_thread(doc: Vec<u8>) -> Kept {
    let channels = worker().lock().unwrap_or_else(PoisonError::into_inner);
    channels.0.send(doc).expect("the deep-nesting worker is running");
    match channels.1.recv().expect("the deep-nesting worker answers") {
        Ok(kept) => kept,
        Err(panic) => {
            drop(channels);
            panic::resume_unwind(panic)
        }
    }
}

/// Go's limit: the deserializer refuses a document nested deeper than
/// [`MAX_NESTING_DEPTH`] up front, and decodes the others without overflowing
/// the stack; numbers become Go's `float64`; the values kept are bounded, and
/// the rest is dropped here.
fn deep_thread(doc: &[u8]) -> Kept {
    let depth = json_depth(doc);
    let mut kept = Vec::new();
    match deep::deserializer(doc) {
        Err(e) => {
            assert!(depth > MAX_NESTING_DEPTH, "a document nested {depth} levels was refused: {e}");
            assert!(e.ends_with("exceeded max depth"), "unexpected error {e:?}");
        }
        Ok(mut de) => {
            assert!(depth <= MAX_NESTING_DEPTH, "a document nested {depth} levels was accepted");
            let parsed = <Value as serde::Deserialize>::deserialize(&mut de).and_then(|v| de.end().map(|()| v));
            if let Ok(mut value) = parsed {
                let _ = gojson::to_go_interface(&mut value);
                kept.push(keep(&value));
                drop(value);
            }
        }
    }
    let message = Message::from_json(doc);
    let reply = Reply::from_json(doc);
    if let Ok(text) = std::str::from_utf8(doc) {
        let fields = gojson::decode_string_fields(text, "T", &["channel", "stream_name"]);
        if depth > MAX_NESTING_DEPTH {
            assert!(fields.is_err(), "string fields nested {depth} levels decoded on the deep thread");
        }
    }
    if depth > MAX_NESTING_DEPTH {
        assert!(message.is_err() && reply.is_err(), "a document nested {depth} levels decoded on the deep thread");
    }
    if let Ok(message) = message {
        if let Some(MessageData::Json(data)) = &message.data {
            kept.push(keep(data));
        }
        if let Some(info) = message.presence.as_ref().and_then(|p| p.info.as_ref()) {
            kept.push(keep(info));
        }
    }
    if let Some(value) = reply.ok().and_then(|r| r.message) {
        kept.push(keep(&value));
    }
    kept
}

/// [`deep::bounded`], checked.
fn keep(value: &Value) -> Value {
    let kept = deep::bounded(value);
    assert!(!nests_deeper(&kept, MAX_KEPT_DEPTH), "bounded() kept a value nested deeper than {MAX_KEPT_DEPTH}");
    kept
}
