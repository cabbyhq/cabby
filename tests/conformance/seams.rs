//! Seams between features, each against one real server: per-connection
//! limits with SSE batches and deeply nested messages (D-200, D-216); remote
//! disconnects sent to the HTTP broadcast endpoint with the NATS and Redis
//! brokers (D-084, D-215); the shutdown's delay and drain window with a
//! dedicated API port and the health probe (D-201); the origin policy on
//! SSE, SSE batches and Durable Streams, and CORS preflights (D-207, D-208).
//! Besides its outcome, each case checks that the server logged no panic and
//! that its memory and threads are back near where they were before it.
//! Cabby only: the Go arm is not observable.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use cabby_testkit::cable_client::{CableClient, Options};
use cabby_testkit::fake_rpc::{FakeRpc, Method};
use cabby_testkit::raw_http::{self, EventStream};
use cabby_testkit::sqlite_broker as ext;
use cabby_testkit::sut::Sut;
use cabby_testkit::{Backend, backend};
use serde_json::{Value, json};

use crate::client_messages::nested_message;
use crate::revocations::{self, Store};

const DEADLINE: Duration = Duration::from_secs(10);

/// Reports the case as not observable on the Go backend.
fn rust_only(what: &str) {
    if backend() == Backend::Go {
        unimplemented!("not_observable: {what} are Cabby deviations");
    }
}

// ---------------------------------------------------------------- the server's footprint

/// What a server process holds: resident memory and threads.
#[derive(Debug, Clone, Copy)]
struct Usage {
    rss_kib: u64,
    threads: usize,
}

/// More memory than the baseline a case may leave behind: allocators keep
/// some of what they freed.
const RSS_SLACK_KIB: u64 = 32 * 1024;
/// More threads than the baseline a case may leave behind: blocking pools
/// keep idle workers for a while.
const THREAD_SLACK: usize = 8;

impl Usage {
    /// `/proc/<pid>/status` on Linux, `ps` elsewhere.
    fn of(pid: u32) -> Usage {
        if cfg!(target_os = "linux") {
            let status = std::fs::read_to_string(format!("/proc/{pid}/status")).expect("the server's status");
            let field = |name: &str| {
                status.lines().find_map(|l| l.strip_prefix(name)?.split_whitespace().next()?.parse::<u64>().ok())
            };
            let threads = field("Threads:").expect("Threads:");
            Usage { rss_kib: field("VmRSS:").expect("VmRSS:"), threads: usize::try_from(threads).expect("threads") }
        } else {
            let ps = |args: &[&str]| {
                let out = std::process::Command::new("ps").args(args).arg(pid.to_string()).output().expect("ps");
                String::from_utf8_lossy(&out.stdout).into_owned()
            };
            let rss_kib = ps(&["-o", "rss=", "-p"]).trim().parse().expect("the server's RSS");
            // One line per thread after the header.
            let threads = ps(&["-M", "-p"]).lines().count().saturating_sub(1);
            Usage { rss_kib, threads }
        }
    }

    /// Waits (up to 15 s, past the 10 s a blocking pool keeps an idle
    /// worker) until `sut` holds no more than this plus the slack.
    fn assert_back(self, sut: &Sut) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let now = Usage::of(sut.process.pid());
            if now.rss_kib <= self.rss_kib + RSS_SLACK_KIB && now.threads <= self.threads + THREAD_SLACK {
                return;
            }
            assert!(Instant::now() < deadline, "the server holds {now:?}, {self:?} before the case");
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

/// Asserts that the server logged no panic.
fn assert_no_panic(sut: &Sut) {
    let output = sut.process.output();
    assert!(!output.contains("panicked"), "the server panicked:\n{output}");
}

/// The value of the series `name` (with its labels) on the metrics endpoint.
fn metric(sut: &Sut, name: &str) -> u64 {
    revocations::metric(sut, name).unwrap_or_else(|| panic!("no {name} on /metrics"))
}

/// The `$pubsub` identifier of `stream`.
fn pubsub(stream: &str) -> String {
    ext::identifier(stream)
}

/// An Action Cable client of `sut`, past its welcome.
fn cable_client(sut: &Sut) -> CableClient {
    let opts = Options { ignore: vec!["ping".into()], ..Options::default() };
    let mut client = CableClient::connect(&format!("ws://{}/cable", sut.addr()), opts).expect("connect");
    assert_eq!(Some("welcome"), client.receive_within(DEADLINE).expect("welcome")["type"].as_str());
    client
}

/// The disconnect message a client gets when the server ends its session
/// for `reason`, free to reconnect.
fn disconnect(reason: &str) -> Value {
    json!({"type": "disconnect", "reason": reason, "reconnect": true})
}

// ---------------------------------------------------------------- limits × SSE batches × deep pings

/// Each name and data of the events of an SSE response, up to its end.
fn sse_events(stream: &mut EventStream) -> Vec<(String, Value)> {
    std::iter::from_fn(|| stream.next_event(DEADLINE).expect("an event or the end"))
        .map(|event| {
            let field = |name: &str| event.lines().find_map(|l| l.strip_prefix(name)).unwrap_or_default().to_owned();
            let data = serde_json::from_str(&field("data: ")).unwrap_or(Value::Null);
            (field("event: "), data)
        })
        .collect()
}

/// regression-for: sse/handler_test.go#TestSSEHandler/POST_request_with_multiple_subscriptions
/// regression-for: encoders/json_test.go#TestJSONEncoder/.Decode
/// note: Deviations D-200 and D-216 on one server (`--max_subscriptions_per_session=1 --client_command_rate=1 --client_command_burst=2`): an SSE `POST /events` with 10 subscribes gets the first confirmed, the second rejected by the cap (its token taken), the next 5 rejected for want of a token, and the 6th refusal (`3 × burst`) ends the response with `rate_limited` instead of a rejection; a WebSocket client sending 8 pings whose `data` nests 10,000 levels has 2 decoded (one token each, each answered `pong`) and the 6 others refused before their decode (logged `deeply nested message refused`, no deep-nesting thread), and is disconnected with `rate_limited`. Two `rate_limited` disconnects are counted.
/// note: not_observable on Go: per-connection limits are Cabby deviations.
#[test]
fn limits_bound_sse_batches_and_deep_pings() {
    const BURST: usize = 2;
    rust_only("per-connection limits");
    let sut = Sut::start(&[
        "--public",
        "--sse",
        "--broadcast_adapter=http",
        "--disconnect_mode=never",
        "--metrics_http=/metrics",
        "--debug",
        "--max_subscriptions_per_session=1",
        "--client_command_rate=1",
        &format!("--client_command_burst={BURST}"),
    ]);
    let before = Usage::of(sut.process.pid());

    let streams: Vec<String> = (0..10).map(|i| pubsub(&format!("seam-limits-{i}"))).collect();
    let batch: String =
        streams.iter().map(|id| format!("{}\n", json!({"command": "subscribe", "identifier": id}))).collect();
    let mut response = EventStream::open(sut.addr(), "POST", "/events", &[], Some(batch.as_bytes())).expect("POST");
    assert_eq!(200, response.status);
    let events = sse_events(&mut response);
    let of = |name: &str| -> Vec<&str> {
        events.iter().filter(|(e, _)| e == name).map(|(_, d)| d["identifier"].as_str().unwrap_or_default()).collect()
    };
    assert_eq!(vec![streams[0].as_str()], of("confirm_subscription"), "{events:?}");
    // The cap's refusal, then 3 × burst refusals for want of a token: the
    // last one gets the disconnect instead, and nothing more is handled.
    let refused: Vec<&str> = streams[1..1 + 3 * BURST].iter().map(String::as_str).collect();
    assert_eq!(refused, of("reject_subscription"), "{events:?}");
    assert_eq!(Some(&("disconnect".to_owned(), disconnect("rate_limited"))), events.last(), "{events:?}");

    let deep_ping = nested_message(10_000).replace(r#""command":"message""#, r#""command":"ping""#);
    let mut client = cable_client(&sut);
    #[cfg(target_os = "linux")]
    let peak = DeepThreads::watch(&sut);
    for _ in 0..BURST + 3 * BURST {
        client.send_raw(&deep_ping);
    }
    // The pings decoded are answered; the refused ones are not.
    let mut answers: Vec<Value> = (0..=BURST).map(|_| client.receive_within(DEADLINE).expect("an answer")).collect();
    assert_eq!(Some(disconnect("rate_limited")), answers.pop());
    assert_eq!(vec![json!({"type": "pong"}); BURST], answers);
    assert!(client.wait_for_close(DEADLINE), "the connection is closed");
    #[cfg(target_os = "linux")]
    assert!(peak.stop() <= BURST, "deep-nesting threads for the refused pings");
    let refusals = || {
        let output = sut.process.output();
        output.lines().filter(|l| l.contains("deeply nested message refused") && l.contains("rate limited")).count()
    };
    wait_for("6 refused deep pings logged", || refusals() == 3 * BURST);
    assert_eq!(2, metric(&sut, r#"disconnects_total{reason="rate_limited"}"#));

    assert_no_panic(&sut);
    before.assert_back(&sut);
}

/// Waits (up to [`DEADLINE`]) until `done`.
fn wait_for(what: &str, done: impl Fn() -> bool) {
    cabby_testkit::services::wait_until(what, DEADLINE, || done().then_some(())).unwrap_or_else(|e| panic!("{e:#}"));
}

/// The most deep-nesting threads running at once while it watches (Linux).
#[cfg(target_os = "linux")]
struct DeepThreads {
    done: Arc<AtomicBool>,
    sampler: JoinHandle<usize>,
}

#[cfg(target_os = "linux")]
impl DeepThreads {
    fn watch(sut: &Sut) -> Self {
        let pid = sut.process.pid();
        let done = Arc::new(AtomicBool::new(false));
        let stop = done.clone();
        let sampler = std::thread::spawn(move || {
            let mut peak = 0;
            while !stop.load(Ordering::SeqCst) {
                peak = peak.max(crate::client_messages::running_threads_named(pid, "cabby-deep-json"));
                std::thread::sleep(Duration::from_millis(1));
            }
            peak
        });
        Self { done, sampler }
    }

    fn stop(self) -> usize {
        self.done.store(true, Ordering::SeqCst);
        self.sampler.join().expect("sampler")
    }
}

// ---------------------------------------------------------------- remote disconnects × HTTP broadcasts × brokers

/// Two sessions of identifiers of the case's own on a server on `store`:
/// one gone (its entry released in the store), one connected. The remote
/// disconnect of those identifiers sent to the HTTP broadcast endpoint is
/// answered 201 once the store keeps it; the connected session gets the
/// remote disconnect; the restore of either session afterwards is refused:
/// the client is authenticated again.
fn assert_remote_disconnect_kept_then_refused(store: &Store, tag: &str) {
    let ids = revocations::identifiers(tag);
    let fake: FakeRpc = revocations::app(&ids);
    let sut = revocations::start(store, &fake);
    let before = Usage::of(sut.process.pid());

    let gone = revocations::session_gone(store, &sut);
    let (mut client, welcome) = ext::connect(&sut, None);
    ext::subscribe(&mut client, &cabby_testkit::services::unique("chat"));
    let connected = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
    assert_eq!(None, store.kept(&ids), "nothing kept before the remote disconnect");
    let sent_at = ext::unix_now_ms() * 1000;
    assert_eq!(201, revocations::remote_disconnect(&sut, &ids));
    let kept = store.kept(&ids).expect("kept before the answer");
    assert!(kept >= sent_at - 1_000_000, "kept at {kept}, sent at {sent_at}");
    assert_eq!(disconnect("remote"), client.receive_within(DEADLINE).expect("the remote disconnect"));
    drop(client);

    revocations::assert_refused_as_disconnected(&sut, &fake, &gone);
    let connects = fake.call_count(Method::Connect);
    let welcome = revocations::restore(&sut, &connected);
    assert_eq!(None, welcome["restored"].as_bool(), "{welcome}");
    assert_eq!(connects + 1, fake.call_count(Method::Connect), "authenticated again");
    assert_no_panic(&sut);
    before.assert_back(&sut);
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviations D-084 and D-215 with the NATS broker and NATS pub/sub (a NATS server of the test's own): the HTTP broadcast of a remote disconnect is answered 201 with the time already in the bucket `_cabby_revocations_`, the connected session of the identifiers gets the remote disconnect, and the restores of its session ID and of a session of the identifiers gone before are refused (new sessions through the application).
/// note: not_observable on Go: Cabby only (`Broker::record_revocation`).
#[test]
fn nats_remote_disconnect_over_http_is_kept_before_the_answer() {
    rust_only("remote disconnects kept by the broker");
    assert_remote_disconnect_kept_then_refused(&Store::nats(), "seam-nats");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviations D-084 and D-215 as `nats_remote_disconnect_over_http_is_kept_before_the_answer`, with the Redis broker and Redis pub/sub (the time in `<prefix>:rev:<sha256>`).
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn redis_remote_disconnect_over_http_is_kept_before_the_answer() {
    cabby_testkit::redis_broker::rust_only();
    assert_remote_disconnect_kept_then_refused(&Store::redis("seam-redis"), "seam-redis");
}

// ---------------------------------------------------------------- drains × dedicated API port × health

const SHUTDOWN_DELAY: Duration = Duration::from_secs(2);
const DRAIN_WINDOW: Duration = Duration::from_secs(3);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(12);
const API_SECRET: &str = "seam-s3cret";
const SESSIONS: usize = 20;

/// Something polled every 100 ms from the shutdown signal on: when it was
/// polled (since the signal) and what it answered (`None`: no answer).
type Polls<T> = Vec<(Duration, Option<T>)>;

/// Polls `probe` every 100 ms from `start` until `done`.
fn poll<T: Send + 'static>(
    start: Instant,
    done: &Arc<AtomicBool>,
    probe: impl Fn() -> Option<T> + Send + 'static,
) -> JoinHandle<Polls<T>> {
    let done = done.clone();
    std::thread::spawn(move || {
        let mut polls = Vec::new();
        while !done.load(Ordering::SeqCst) {
            polls.push((start.elapsed(), probe()));
            std::thread::sleep(Duration::from_millis(100));
        }
        polls
    })
}

/// The health status and body of the server on `port`.
fn health(port: u16) -> Option<(u16, String)> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    raw_http::request(addr, "GET", "/health", &[("Connection", "close")], None).ok().map(|r| (r.status, r.text()))
}

/// What `cabby-healthcheck` decides for the server on `port`.
fn healthcheck(port: u16) -> Result<(), String> {
    let port = port.to_string();
    cabby_server::healthcheck::run(|k| match k {
        "CABBY_PORT" => Some(port.clone()),
        "CABBY_HOST" => Some("127.0.0.1".to_owned()),
        _ => None,
    })
}

/// The status of a publish to the API on `port`.
fn api_publish(port: u16) -> Option<u16> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let bearer = format!("Bearer {API_SECRET}");
    let headers = [("Authorization", bearer.as_str()), ("Content-Type", "application/json"), ("Connection", "close")];
    let body = br#"{"stream":"seam-drain","data":"{}"}"#;
    raw_http::request(addr, "POST", "/api/publish", &headers, Some(body)).ok().map(|r| r.status)
}

/// regression-for: features/shutdown.testfile#scenario
/// regression-for: server/health_handler_test.go#TestHealthHandler
/// note: Deviation D-201 with a dedicated API port (`--api_port`) and the health probe: after SIGTERM with `--shutdown_delay=2 --shutdown_drain_window=3 --shutdown_timeout=12`, health answers `503` `Shutting down` from when the server has taken the signal and `cabby-healthcheck` fails during the delay, a client still connects then, and the main port refuses connections once the delay is over; the API port answers every publish `201` until the node shuts down, past the last session's close; the 21 sessions each get `server_restart` with `reconnect: true` within the window, spread over it, and the process exits cleanly before the shutdown timeout.
/// note: not_observable on Go: the drain window is a Cabby deviation.
#[test]
fn drain_with_a_dedicated_api_port_and_health() {
    rust_only("the drain window and its health answers");
    let secret = format!("--api_secret={API_SECRET}");
    let delay = format!("--shutdown_delay={}", SHUTDOWN_DELAY.as_secs());
    let window = format!("--shutdown_drain_window={}", DRAIN_WINDOW.as_secs());
    let timeout = format!("--shutdown_timeout={}", SHUTDOWN_TIMEOUT.as_secs());
    let args = ["--public", "--broadcast_adapter=http", "--disconnect_mode=never", &secret, &delay, &window, &timeout];
    let (mut sut, api_port) =
        Sut::try_start_with_port(&args, &[], "--api_port={port}").unwrap_or_else(|e| panic!("{e:#}"));
    let port = sut.port;
    let mut clients: Vec<CableClient> = (0..SESSIONS).map(|_| cable_client(&sut)).collect();
    assert_eq!(Some(201), api_publish(api_port));
    healthcheck(port).expect("healthy before the signal");

    let signalled = Instant::now();
    let status = std::process::Command::new("kill").args(["-TERM", &sut.process.pid().to_string()]).status();
    assert!(status.expect("kill").success(), "SIGTERM sent");
    // The server takes the signal a moment after it is sent: a health
    // check in between still answers 200. The polls start once it has.
    let taken = || health(port).filter(|(status, _)| *status == 503).map(drop);
    cabby_testkit::services::wait_until("health answering 503", SHUTDOWN_DELAY, taken)
        .unwrap_or_else(|e| panic!("{e:#}"));
    let done = Arc::new(AtomicBool::new(false));
    let healths = poll(signalled, &done, move || health(port));
    let publishes = poll(signalled, &done, move || api_publish(api_port));

    // During the delay: health says so, and a client still connects.
    std::thread::sleep(SHUTDOWN_DELAY / 4);
    let probe = healthcheck(port);
    assert!(probe.is_err(), "cabby-healthcheck during the delay: {probe:?}");
    clients.push(cable_client(&sut));

    // Each session's disconnect, timed when it arrives.
    let readers: Vec<JoinHandle<(Duration, Value)>> = clients
        .into_iter()
        .enumerate()
        .map(|(i, mut client)| {
            std::thread::spawn(move || {
                let deadline =
                    (SHUTDOWN_DELAY + DRAIN_WINDOW + Duration::from_secs(3)).saturating_sub(signalled.elapsed());
                let message = client.receive_within(deadline).unwrap_or_else(|e| panic!("session {i}: {e}"));
                (signalled.elapsed(), message)
            })
        })
        .collect();
    let disconnects: Vec<Duration> = readers
        .into_iter()
        .map(|reader| {
            let (at, message) = reader.join().expect("a session's disconnect");
            assert_eq!(disconnect("server_restart"), message, "{at:?} after the signal");
            at
        })
        .collect();
    let exit = sut.process.wait_exit(SHUTDOWN_TIMEOUT.saturating_sub(signalled.elapsed()));
    let exited_after = signalled.elapsed();
    done.store(true, Ordering::SeqCst);
    let (healths, publishes) = (healths.join().expect("health polls"), publishes.join().expect("API polls"));
    let output = sut.process.output();
    let status = exit.unwrap_or_else(|e| panic!("no exit before the shutdown timeout: {e:#}"));
    assert!(status.success(), "exit {status}:\n{output}");
    assert!(exited_after < SHUTDOWN_TIMEOUT, "exited {exited_after:?} after the signal");

    // Sessions close at their own times within the window, after the delay.
    let (first, last) = (disconnects.iter().min().expect("one"), disconnects.iter().max().expect("one"));
    let slack = Duration::from_millis(500);
    assert!(*first + slack >= SHUTDOWN_DELAY, "a session closed {first:?} after the signal");
    assert!(*last <= SHUTDOWN_DELAY + DRAIN_WINDOW + slack, "a session closed {last:?} after the signal");
    assert!(*last - *first >= DRAIN_WINDOW / 4, "spread over the window: {disconnects:?}");
    let drained = format!("num={}", SESSIONS + 1);
    let logged = output.lines().any(|l| l.contains("INF draining active connections") && l.contains(&drained));
    assert!(logged, "the drain of {drained} not logged:\n{output}");

    // Health: 503 until the listener closes once the delay is over, then no answer.
    let answered: Vec<&(Duration, Option<(u16, String)>)> = healths.iter().filter(|(_, h)| h.is_some()).collect();
    for (at, answer) in &answered {
        assert_eq!(Some((503, "Shutting down\n".to_owned())), *answer, "health {at:?} after the signal");
        assert!(*at <= SHUTDOWN_DELAY + slack, "health answered {at:?} after the signal");
    }
    assert!(!answered.is_empty(), "health answered during the delay: {healths:?}");
    assert!(healths.iter().any(|(at, h)| h.is_none() && *at < SHUTDOWN_DELAY + DRAIN_WINDOW), "{healths:?}");

    // The API port answers every publish until the node is gone, through the drain.
    for (at, answer) in publishes.iter().filter(|(_, p)| p.is_some()) {
        assert_eq!(Some(201), *answer, "API publish {at:?} after the signal:\n{output}");
    }
    let last_answer = publishes.iter().filter(|(_, p)| p.is_some()).map(|(at, _)| *at).max();
    let through_the_drain = last_answer.is_some_and(|at| at + slack >= *last);
    assert!(through_the_drain, "exited {exited_after:?} after the signal, API answers: {publishes:?}\n{output}");

    assert!(!output.contains("panicked"), "the server panicked:\n{output}");
    // The process is gone: its memory and threads with it.
}

// ---------------------------------------------------------------- origins × SSE batches × Durable Streams × CORS

const ALLOWED: &str = "https://app.example.com";
const DISALLOWED: &str = "https://other.example.net";

/// regression-for: sse/handler_test.go#TestSSEHandler/headers_+_CORS
/// regression-for: ds/handler_test.go#TestDSHandler_GET
/// regression-for: ws/handler_test.go#TestCheckOrigin
/// note: Deviations D-207 and D-208 on one server with `--allowed_origins=app.example.com`, SSE and Durable Streams: a disallowed `Origin` is answered `403` with no body on SSE `GET`, SSE `POST /events` (a `text/plain` batch), Durable Streams `GET` and `HEAD`, as a WebSocket upgrade is, each counted in `disconnects_total{reason="origin"}`; so is a request without `Origin` marked `Sec-Fetch-Site: cross-site`, while one with neither header is served. A preflight from the allowed origin gets `Access-Control-Allow-Origin`, `Access-Control-Allow-Credentials: true` and each endpoint's methods and headers; a preflight from a disallowed origin is answered `200` without them.
/// note: not_observable on Go: the origin checks of SSE and Durable Streams are Cabby deviations.
#[test]
fn origins_on_sse_batches_durable_streams_and_preflights() {
    rust_only("the origin checks of SSE and Durable Streams");
    let sut = Sut::start(&[
        "--public",
        "--sse",
        "--ds",
        "--broker=memory",
        "--presets=broker",
        "--metrics_http=/metrics",
        "--allowed_origins=app.example.com",
    ]);
    let before = Usage::of(sut.process.pid());
    let request = |method: &str, target: &str, headers: &[(&str, &str)], body: Option<&[u8]>| {
        let mut headers = headers.to_vec();
        headers.push(("Connection", "close"));
        raw_http::request(sut.addr(), method, target, &headers, body)
            .unwrap_or_else(|e| panic!("{method} {target}: {e:#}"))
    };
    let batch = format!("{}\n", json!({"command": "subscribe", "identifier": pubsub("seam-origin")}));
    let reads: [(&str, &str, Option<&[u8]>); 4] = [
        ("GET", "/events?stream=seam-origin", None),
        ("POST", "/events", Some(batch.as_bytes())),
        ("GET", "/ds/seam-origin?offset=-1", None),
        ("HEAD", "/ds/seam-origin?offset=-1", None),
    ];
    let refusing = [vec![("Origin", DISALLOWED)], vec![("Origin", "null")], vec![("Sec-Fetch-Site", "cross-site")]];
    let mut refused = 0;
    for headers in &refusing {
        for (method, target, body) in reads {
            let mut headers = headers.clone();
            headers.push(("Content-Type", "text/plain"));
            let r = request(method, target, &headers, body);
            assert_eq!((403, 0), (r.status, r.body.len()), "{method} {target} {headers:?}");
            assert_eq!(None, r.header("Access-Control-Allow-Origin"), "{method} {target} {headers:?}");
            refused += 1;
        }
        let ws = headers.iter().filter(|(k, _)| *k == "Origin").copied().collect::<Vec<_>>();
        if !ws.is_empty() {
            assert_eq!(403, sut.handshake_status("/cable", &ws), "WebSocket {ws:?}");
            refused += 1;
        }
    }
    assert_eq!(refused, metric(&sut, r#"disconnects_total{reason="origin"}"#));

    // Neither header (a client other than a browser): served.
    let mut events = EventStream::open(sut.addr(), "GET", "/events?stream=seam-origin", &[], None).expect("GET");
    assert_eq!(200, events.status);
    assert!(events.next_event(DEADLINE).expect("an event").is_some_and(|e| e.starts_with("event: welcome")));
    drop(events);

    let preflight = |target: &str, origin: &str| {
        let r = request("OPTIONS", target, &[("Origin", origin), ("Access-Control-Request-Method", "GET")], None);
        assert_eq!(200, r.status, "OPTIONS {target} from {origin}");
        r
    };
    for (target, methods) in [("/events", "GET, POST, OPTIONS"), ("/ds/seam-origin", "GET, HEAD, OPTIONS")] {
        let r = preflight(target, ALLOWED);
        assert_eq!(Some(ALLOWED), r.header("Access-Control-Allow-Origin"), "{target}");
        assert_eq!(Some("true"), r.header("Access-Control-Allow-Credentials"), "{target}");
        assert_eq!(Some(methods), r.header("Access-Control-Allow-Methods"), "{target}");
        let allowed_headers = r.header("Access-Control-Allow-Headers").unwrap_or_default().to_owned();
        for header in ["Last-Event-ID", "X-JID"] {
            assert!(allowed_headers.contains(header), "{target}: {allowed_headers}");
        }
        let r = preflight(target, DISALLOWED);
        assert_eq!(None, r.header("Access-Control-Allow-Origin"), "{target}");
        assert_eq!(None, r.header("Access-Control-Allow-Credentials"), "{target}");
    }
    let exposed = preflight("/ds/seam-origin", ALLOWED).header("Access-Control-Expose-Headers").map(str::to_owned);
    assert_eq!(Some("Stream-Next-Offset, Stream-Cursor, Stream-Up-To-Date, ETag".to_owned()), exposed);

    assert_no_panic(&sut);
    before.assert_back(&sut);
}
