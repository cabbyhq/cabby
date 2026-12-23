//! Exercise the WebSocket endpoint and read the exact HTTP requests on the wire.
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use super::*;
use crate::pusher::webhooks::Worker;

const SENT: &str = "pusher_webhook_sent_total";
const FAILED: &str = "pusher_webhook_failed_total";
const DROPPED: &str = "pusher_webhook_dropped_total";

fn wait(test: impl Fn() -> bool) {
    let start = Instant::now();
    while !test() {
        assert!(start.elapsed() < IO_DEADLINE, "timed out waiting for webhook state");
        std::thread::sleep(Duration::from_millis(2));
    }
}

pub(super) struct Receiver {
    listener: TcpListener,
    worker: Worker,
    pub(super) app: App,
}

impl Receiver {
    fn new(configure: impl FnOnce(&mut Config)) -> Self {
        let streams = cabby_core::streams::Config { public: true, ..cabby_core::streams::Config::new() };
        let node = crate::node::Config { whisper_rate: 1, whisper_burst: 6, ..crate::node::Config::new() };
        Self::of(configured_app(&ws::Config::new(), Some(&streams), "", node, 1), configure)
    }

    /// Receives the webhooks of `app`.
    pub(super) fn of(mut app: App, configure: impl FnOnce(&mut Config)) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        app.conf.webhook_url = format!("http://{}/hook?q=1", listener.local_addr().unwrap());
        app.conf.webhook_allow_private_ips = true;
        app.conf.webhook_batch_window = 0;
        configure(&mut app.conf);
        let worker =
            Worker::start(&app.conf, &app.node, app.cluster.as_deref(), &app.metrics, &server::runtime_handle())
                .unwrap();
        app.join();
        Self { listener, worker, app }
    }

    fn read(&self) -> (TcpStream, Vec<u8>) {
        let start = Instant::now();
        let socket = loop {
            match self.listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && start.elapsed() < IO_DEADLINE => {
                    std::thread::sleep(Duration::from_millis(2))
                }
                Err(e) => panic!("waiting for webhook: {e}"),
            }
        };
        socket.set_nonblocking(false).unwrap();
        socket.set_read_timeout(Some(IO_DEADLINE)).unwrap();
        let mut reader = BufReader::new(socket);
        let mut lines = reader.by_ref().lines().map(Result::unwrap);
        assert_eq!(lines.next().unwrap(), "POST /hook?q=1 HTTP/1.1");
        let headers: BTreeMap<_, _> = lines
            .take_while(|l| !l.is_empty())
            .map(|line| {
                let (name, value) = line.split_once(": ").unwrap();
                (name.to_ascii_lowercase(), value.to_owned())
            })
            .collect();
        assert_eq!(headers["host"], self.listener.local_addr().unwrap().to_string());
        assert_eq!(headers["user-agent"], "Cabby");
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["x-pusher-key"], self.app.conf.app_key);
        let mut raw = vec![0; headers["content-length"].parse().unwrap()];
        assert!(raw.len() <= 256 * 1024);
        reader.read_exact(&mut raw).unwrap();
        let verifier = Verifier::new(&self.app.conf.app_key, &self.app.conf.secret);
        assert_eq!(headers["x-pusher-signature"], verifier.sign_bytes(&raw));
        (reader.into_inner(), raw)
    }

    fn respond(&self, status: u16) -> Vec<u8> {
        let (mut socket, raw) = self.read();
        write!(socket, "HTTP/1.1 {status} Test\r\nLocation: /other\r\nContent-Length: 0\r\n\r\n").unwrap();
        raw
    }

    pub(super) fn batch(&self) -> Vec<Value> {
        let value: Value = serde_json::from_slice(&self.respond(200)).unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        assert!(now.abs_diff(value["time_ms"].as_u64().unwrap()) < 10_000);
        value["events"].as_array().unwrap().clone()
    }

    pub(super) fn events(&self, n: usize) -> Vec<Value> {
        let mut events = Vec::new();
        while events.len() < n {
            events.extend(self.batch());
        }
        assert_eq!(events.len(), n);
        events
    }

    pub(super) fn subscribe(&self, ws: &mut Client, sid: &str, channel: &str) {
        let member = channel.starts_with("presence-").then_some(r#"{"user_id":42}"#);
        assert!(self.app.subscribe(ws, sid, channel, member).contains("subscription_succeeded"));
    }

    pub(super) fn finish(&self, sent: u64, failed: u64) {
        server::runtime_handle().block_on(self.worker.shutdown(IO_DEADLINE)).unwrap();
        assert_eq!(self.app.counter(SENT), sent);
        assert_eq!(self.app.counter(FAILED), failed);
        assert_eq!(self.listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    }
}

#[test]
fn deviation_d247_occupancy_and_isolation() {
    let r = Receiver::new(|_| {});
    let node = &r.app.node;
    let cable = Session::new(node, Arc::new(Discard), "/cable", None, "ac", Vec::new());
    node.authenticated(&cable, "ac");
    let identifier = json!({"channel":"$pubsub","stream_name":"orders"}).to_string();
    node.subscribe(
        &cable,
        &Message { command: "subscribe".into(), identifier: identifier.clone(), ..Default::default() },
    )
    .unwrap();
    assert_eq!(node.hub().stream_identifier_count("orders", &identifier), 1);
    let (mut a, aid) = r.app.connect();
    let (mut b, bid) = r.app.connect();
    r.subscribe(&mut a, &aid, "orders");
    r.subscribe(&mut b, &bid, "orders");
    assert_eq!(r.batch(), [json!({"name":"channel_occupied","channel":"orders"})]);
    send(&mut a, r#"{"event":"pusher:unsubscribe","data":{"channel":"orders"}}"#);
    send(&mut b, r#"{"event":"pusher:unsubscribe","data":{"channel":"orders"}}"#);
    assert_eq!(r.batch(), [json!({"name":"channel_vacated","channel":"orders"})]);
    r.subscribe(&mut a, &aid, "private-room");
    send(&mut a, r#"{"event":"client-hidden","channel":"private-room","data":"private"}"#);
    drop(a);
    assert_eq!(
        r.events(2),
        [
            json!({"name":"channel_occupied","channel":"private-room"}),
            json!({"name":"channel_vacated","channel":"private-room"})
        ]
    );
    r.finish(4, 0);
}

#[test]
fn deviation_d247_membership_and_expiry() {
    let r = Receiver::new(|c| c.webhook_events = "member_added,member_removed".into());
    let (mut a, aid) = r.app.connect();
    let (mut b, bid) = r.app.connect();
    let room = "presence-room";
    let member = |name: &str| json!({"name":name,"channel":room,"user_id":"42"});
    r.subscribe(&mut a, &aid, room);
    r.subscribe(&mut b, &bid, room);
    r.app.node.broker().presence_add(room, "cable", "other", Value::Null).unwrap();
    r.app.node.broker().presence_remove(room, "cable").unwrap();
    assert_eq!(r.batch(), [member("member_added")]);
    let leave = r#"{"event":"pusher:unsubscribe","data":{"channel":"presence-room"}}"#;
    send(&mut a, leave);
    send(&mut b, leave);
    assert_eq!(r.batch(), [member("member_removed")]);
    let (mut c, cid) = r.app.connect();
    r.subscribe(&mut c, &cid, room);
    assert_eq!(r.batch(), [member("member_added")]);
    drop(c);
    wait(|| r.app.node.hub().stream_identifier_count(room, &channel_to_identifier(room)) == 0);
    r.app.wait_for_users(room, &["42"]);
    assert_eq!(r.batch(), [member("member_removed")]);
    r.app.wait_for_users(room, &[]);
    r.finish(4, 0);
}

#[test]
fn deviation_d247_client_events() {
    let r = Receiver::new(|c| {
        c.webhook_events = "client_event".into();
        c.webhook_max_client_event_size = 7;
    });
    let (mut ws, sid) = r.app.connect();
    for ch in ["private-room", "presence-room", "orders"] {
        r.subscribe(&mut ws, &sid, ch);
    }
    for (ch, data) in [
        ("orders", json!("public")),
        ("private-other", json!("absent")),
        ("private-room", json!("abcd😀")),
        ("private-room", json!("hello")),
        ("presence-room", json!({"n":1})),
        ("private-room", Value::Null),
        ("private-room", json!("limited")),
    ] {
        send(&mut ws, &json!({"event":"client-hi","channel":ch,"data":data}).to_string());
    }
    let expected = |data: &str| json!({"name":"client_event","channel":"private-room","socket_id":sid,"event":"client-hi","data":data});
    assert_eq!(
        r.events(3),
        [
            expected("hello"),
            json!({"name":"client_event","channel":"presence-room","user_id":"42","socket_id":sid,"event":"client-hi","data":r#"{"n":1}"#}),
            expected("")
        ]
    );
    assert!(recv(&mut ws).contains("pusher:error"));
    assert_eq!(r.app.counter(DROPPED), 1);
    r.finish(3, 0);
}

#[test]
fn deviation_d247_retry_and_terminal_statuses() {
    let r = Receiver::new(|c| c.webhook_timeout = 1);
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "orders");
    let raw = r.respond(500);
    assert_eq!(r.respond(429), raw);
    let (_stalled, body) = r.read();
    assert_eq!(body, raw);
    assert_eq!(r.respond(204), raw);
    wait(|| r.app.counter(SENT) == 1);
    for (i, status) in [400, 404, 302].into_iter().enumerate() {
        r.subscribe(&mut ws, &sid, &format!("room-{i}"));
        r.respond(status);
        wait(|| r.app.counter(FAILED) == i as u64 + 1);
    }
    r.finish(1, 3);
}

#[test]
fn deviation_d247_private_destination() {
    let r = Receiver::new(|c| c.webhook_allow_private_ips = false);
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "blocked");
    wait(|| r.app.counter(FAILED) == 1);
    r.finish(0, 1);
}

#[test]
fn deviation_d247_queue_drops_without_waiting() {
    let r = Receiver::new(|c| {
        c.webhook_max_queue = 1;
        c.webhook_timeout = 30;
    });
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "blocked");
    let (mut held, _) = r.read();
    for name in ["queued", "dropped", "also-dropped"] {
        r.subscribe(&mut ws, &sid, name);
    }
    assert_eq!(r.app.counter(DROPPED), 2);
    held.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").unwrap();
    assert_eq!(r.batch()[0]["channel"], "queued");
    r.finish(2, 0);
}

/// D-252: a cache miss is reported when `cache_miss` is selected, and only
/// then; an event that is there to replay is no miss.
#[test]
fn deviation_d252_cache_miss_webhook() {
    let r = Receiver::of(cache_tests::app(|_| {}), |c| c.webhook_events = "cache_miss".into());
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "orders");
    for channel in ["cache-orders", "private-cache-orders", "presence-cache-room"] {
        r.subscribe(&mut ws, &sid, channel);
        assert_eq!(cache_tests::miss(channel), recv(&mut ws));
        assert_eq!(r.batch(), [json!({"name":"cache_miss","channel":channel})]);
    }
    r.app.trigger("cache-hit", "e");
    r.subscribe(&mut ws, &sid, "cache-hit");
    assert_eq!(r#"{"event":"e","data":"{}","channel":"cache-hit"}"#, recv(&mut ws));
    r.finish(3, 0);

    let r = Receiver::of(cache_tests::app(|_| {}), |_| {});
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "cache-orders");
    assert_eq!(cache_tests::miss("cache-orders"), recv(&mut ws));
    assert_eq!(r.batch(), [json!({"name":"channel_occupied","channel":"cache-orders"})]);
    r.finish(1, 0);
}

/// The warnings written about `channel`.
fn warnings(channel: &str) -> Vec<String> {
    let written = crate::metrics::written_warnings();
    written.into_iter().filter(|line| line.contains(&format!("channel={channel} "))).collect()
}

/// D-252: a broker that panics while the last event is read, here when it is
/// asked for the stream afterwards, is one that could not be read: the client
/// gets the confirmation, `pusher:cache_miss` and the held events.
#[test]
fn deviation_d252_a_read_that_panics_is_a_failed_read() {
    crate::metrics::install_logger();
    let r = Receiver::of(cache_tests::panicking_app("cache-panics"), |c| c.webhook_events = "cache_miss".into());
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "cache-panics");
    assert_eq!(cache_tests::miss("cache-panics"), recv(&mut ws));
    r.app.trigger("cache-panics", "next");
    for name in ["live", "next"] {
        assert_eq!(format!(r#"{{"event":"{name}","data":"{{}}","channel":"cache-panics"}}"#), recv(&mut ws));
    }
    let [warning] = &warnings("cache-panics")[..] else { panic!("one warning") };
    assert!(warning.contains(r#"error="the broker panicked""#), "{warning}");
    r.finish(0, 0);
}

/// D-252: when the broker cannot be read, the subscription stands: the client
/// gets `pusher:cache_miss` and the live events. The failure is logged as a
/// warning, and no webhook tells the application that the cache is empty.
#[test]
fn deviation_d252_a_failed_read_is_logged_and_sends_no_webhook() {
    crate::metrics::install_logger();
    let (app, recover) = cache_tests::unreadable_app();
    let r = Receiver::of(app, |c| c.webhook_events = "cache_miss".into());
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "cache-unreadable");
    assert_eq!(cache_tests::miss("cache-unreadable"), recv(&mut ws));
    r.app.trigger("cache-unreadable", "live");
    assert_eq!(r#"{"event":"live","data":"{}","channel":"cache-unreadable"}"#, recv(&mut ws));
    let [warning] = &warnings("cache-unreadable")[..] else { panic!("one warning") };
    assert!(warning.contains("WRN failed to read the last event of a cache channel"), "{warning}");
    assert!(warning.contains(r#"error="the broker is away""#), "{warning}");

    recover();
    r.subscribe(&mut ws, &sid, "cache-empty");
    assert_eq!(cache_tests::miss("cache-empty"), recv(&mut ws));
    assert_eq!(r.batch(), [json!({"name":"cache_miss","channel":"cache-empty"})]);
    assert!(warnings("cache-empty").is_empty());
    r.finish(1, 0);
}

/// D-252: each subscription that finds no last event sends its webhook.
#[test]
fn deviation_d252_every_miss_sends_a_webhook() {
    let r = Receiver::of(cache_tests::app(|_| {}), |c| c.webhook_events = "cache_miss".into());
    let mut clients = [(); 3].map(|()| r.app.connect());
    for (ws, sid) in &mut clients {
        r.subscribe(ws, sid, "cache-orders");
        assert_eq!(cache_tests::miss("cache-orders"), recv(ws));
    }
    assert_eq!(r.events(3), vec![json!({"name":"cache_miss","channel":"cache-orders"}); 3]);
    r.finish(3, 0);
}

/// D-252: a full webhook queue drops a miss without holding up the client.
#[test]
fn deviation_d252_cache_miss_webhooks_never_wait() {
    let r = Receiver::of(cache_tests::app(|_| {}), |c| {
        c.webhook_events = "cache_miss".into();
        c.webhook_max_queue = 1;
        c.webhook_timeout = 30;
    });
    let (mut ws, sid) = r.app.connect();
    let miss = |ws: &mut Client, channel: &str| {
        r.subscribe(ws, &sid, channel);
        assert_eq!(cache_tests::miss(channel), recv(ws));
    };
    miss(&mut ws, "cache-blocked");
    let (mut held, _) = r.read();
    miss(&mut ws, "cache-queued");
    miss(&mut ws, "cache-dropped");
    wait(|| r.app.counter(DROPPED) == 1);
    held.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").unwrap();
    assert_eq!(r.batch()[0]["channel"], "cache-queued");
    r.finish(2, 0);
}

#[test]
fn deviation_d247_shutdown_flushes_signed_batch() {
    let r = Receiver::new(|c| c.webhook_batch_window = 60_000);
    let (mut ws, sid) = r.app.connect();
    for ch in ["one", "two", "three"] {
        r.subscribe(&mut ws, &sid, ch);
    }
    std::thread::scope(|s| {
        let flush = s.spawn(|| r.finish(1, 0));
        assert_eq!(r.batch(), ["one", "two", "three"].map(|ch| json!({"name":"channel_occupied","channel":ch})));
        flush.join().unwrap();
    });
}

#[test]
fn deviation_d247_batch_limits() {
    let r = Receiver::new(|c| c.webhook_batch_window = 60_000);
    let node = &r.app.node;
    let session = Session::new(node, Arc::new(Discard), "/test", None, "test", Vec::new());
    node.authenticated(&session, "test");
    let subscribe = |name: &str| node.hub().subscribe_session(&session, name, &channel_to_identifier(name));
    for i in 0..100 {
        subscribe(&format!("room-{i}"));
    }
    assert_eq!(r.batch().len(), 100);
    let large = "x".repeat(140_000);
    subscribe(&large);
    subscribe(&"y".repeat(140_000));
    assert_eq!(r.batch()[0]["channel"], large);
    subscribe(&"z".repeat(256 * 1024));
    assert_eq!(r.batch().len(), 1);
    wait(|| r.app.counter(DROPPED) == 1);
    r.finish(3, 0);
}

#[test]
fn deviation_d247_shutdown_aborts_a_stalled_response() {
    let r = Receiver::new(|c| c.webhook_timeout = 60);
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "room");
    let (mut socket, _) = r.read();
    server::runtime_handle().block_on(r.worker.shutdown(Duration::from_millis(25))).unwrap();
    assert_eq!(socket.read(&mut [0]).unwrap(), 0);
}

#[test]
fn deviation_d247_response_read_limit() {
    let r = Receiver::new(|c| c.webhook_timeout = 60);
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "room");
    let (mut socket, _) = r.read();
    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\n").unwrap();
    socket.write_all(&[0; 4096]).unwrap();
    wait(|| r.app.counter(SENT) == 1);
    r.finish(1, 0);
}

#[test]
fn deviation_d247_retry_budget_counts_one_failure() {
    let r = Receiver::new(|c| c.webhook_max_retries = 1);
    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "orders");
    let first = r.respond(503);
    assert_eq!(r.respond(503), first);
    wait(|| r.app.counter(FAILED) == 1);
    r.finish(0, 1);
}

#[test]
fn deviation_d247_worker_requires_enabled_pusher_and_secret() {
    let app = app();
    let metrics = crate::metrics::Metrics::new(Vec::new(), 0);
    let rt = server::runtime_handle();

    let mut no_secret = app.conf.clone();
    no_secret.secret.clear();
    no_secret.webhook_url = "https://example.org/hook".into();
    assert!(webhooks::Worker::start(&no_secret, &app.node, None, &metrics, &rt).is_err());

    let mut disabled = app.conf.clone();
    disabled.app_id.clear();
    disabled.webhook_url = "https://example.org/hook".into();
    assert!(webhooks::Worker::start(&disabled, &app.node, None, &metrics, &rt).is_err());
}
