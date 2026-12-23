//! What the log shows of Pusher sign-ins that fail (D-251). The log sink and
//! level are global, so these run in a process of their own.

use std::sync::{Arc, Barrier, Mutex};
use std::time::Instant;

use cabby_core::encoders::SentFrame;
use cabby_core::gojson::deep;
use cabby_core::logger::{self, Level, Record};
use cabby_server::node::{Config, Connection, ConnectionError, Node, Session, SessionOption};
use cabby_server::pusher::Encoder;
use serde_json::json;

static RECORDS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn record(r: &Record<'_>) {
    let attrs: Vec<_> = r.attrs.iter().map(ToString::to_string).collect();
    RECORDS.lock().unwrap().push(format!("{} {}", r.msg, attrs.join(" ")));
}

/// A connection whose writes time out.
struct Stalled;

impl Connection for Stalled {
    fn write(&self, _: &[u8], _: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("i/o timeout".into()))
    }
    fn write_binary(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
        self.write(msg, deadline)
    }
    fn write_ping(&self, deadline: Instant) -> Result<(), ConnectionError> {
        self.write(b"", deadline)
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("i/o timeout".into()))
    }
    fn close(&self, _: i32, _: &str) {}
}

/// The records with the message `msg`, taken once there are `n`.
fn records(msg: &str, n: usize) -> Vec<String> {
    let deadline = Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let found: Vec<_> = RECORDS.lock().unwrap().iter().filter(|r| r.starts_with(msg)).cloned().collect();
        if found.len() >= n {
            return found;
        }
        assert!(Instant::now() < deadline, "{} of {n} records: {msg}", found.len());
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

#[test]
fn deviation_d251_failures_do_not_log_a_sign_in() {
    logger::set_sink(record);
    logger::set_min_level(Some(Level::Debug));
    let node = Node::new(Config::new(), Vec::new());
    let session = || {
        let encoder = SessionOption::Encoder(Arc::new(Encoder::new()));
        let session = Session::new(&node, Arc::new(Stalled), "/app/k", None, "1.1", vec![encoder]);
        session.mark_pusher();
        session
    };
    let deep_value = format!("{}{}", "[".repeat(200), "]".repeat(200));
    let message = |event: &str| {
        format!(
            r#"{{"event":"{event}","data":{{"auth":"key:signature","user_data":"{{\"id\":\"ada\"}}","x":{deep_value}}}}}"#
        )
    };

    // Every thread that decodes deep messages is taken.
    let (taken, done) =
        (Barrier::new(deep::MAX_CONCURRENT_DEEP_THREADS + 1), Barrier::new(deep::MAX_CONCURRENT_DEEP_THREADS + 1));
    std::thread::scope(|scope| {
        for _ in 0..deep::MAX_CONCURRENT_DEEP_THREADS {
            scope.spawn(|| {
                deep::with_deep_nesting(|| {
                    taken.wait();
                    done.wait();
                })
            });
        }
        taken.wait();
        let session = session();
        let read = ["pusher:signin", r"pusher:\u0073ignin", "pusher:subscribe"]
            .map(|event| session.read_message(message(event).as_bytes()));
        done.wait();
        assert!(read.iter().all(Result::is_ok), "{read:?}");
    });
    let busy = records("failed to handle incoming message", 3);
    assert_eq!(3, busy.len());

    // A client that takes nothing, not even the answer to its sign-in.
    for frame in [
        json!({"event": "pusher:signin_success", "data": json!({"user_data": r#"{"id":"ada"}"#}).to_string()}),
        json!({"event": "orders", "data": "{}"}),
    ] {
        let session = session();
        session.send_frame(SentFrame::text(frame.to_string()));
        session.send_messages();
    }
    let stalled = records("write timed out", 2);
    assert_eq!(2, stalled.len());

    let all = RECORDS.lock().unwrap().join("\n");
    let shown = busy[2].clone();
    assert!(shown.contains("pusher:subscribe"), "other messages are shown: {shown}");
    assert!(stalled.iter().any(|r| r.contains("orders")), "{stalled:?}");
    let all = all.replace(&shown, "");
    for private in ["signature", "ada"] {
        assert!(!all.contains(private), "{all}");
    }
}
