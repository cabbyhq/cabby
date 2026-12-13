//! Seams between features, each against one real server: per-connection
//! limits with SSE batches and deeply nested messages (D-200, D-216); remote
//! disconnects sent to the HTTP broadcast endpoint with the NATS and Redis
//! brokers, kept or not (D-084, D-215); the shutdown's delay and drain
//! window with a dedicated API port and the health probe (D-201); the origin
//! policy on SSE, SSE batches and Durable Streams, and CORS preflights
//! (D-207, D-208). Every case checks that the server logged no panic. The
//! quick ones (limits, origins) repeat their load and check that the server's
//! memory, once warmed up, does not grow, and that once its pools are idle it
//! runs no more threads than at its start, plus one started on first use.
//! Cabby only: the Go arm is not observable.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use cabby_testkit::cable_client::{CableClient, Options};
use cabby_testkit::fake_rpc::Method;
use cabby_testkit::raw_http::{self, EventStream};
use cabby_testkit::sqlite_broker::{self as ext, DEADLINE};
use cabby_testkit::sut::Sut;
use cabby_testkit::{Backend, backend};
use serde_json::{Value, json};

use crate::client_messages::nested_message;
use crate::revocations::{self, Store};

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

/// How often a case runs its load before the server's memory counts as
/// warmed up: the allocator keeps some of what it frees until its pools settle.
const WARM_UP: usize = 50;
/// How often a case repeats its load after the warm-up.
const REPEATS: usize = 100;
/// How often (in rounds) the server's footprint is sampled, for the report.
const SAMPLE_EVERY: usize = 25;
/// More memory than after the warm-up the repeated load may leave behind:
/// half of what 80 KiB kept per round adds up to.
const RSS_SLACK_KIB: u64 = 4 * 1024;
/// More threads than at its start the server may run once the load is over
/// and its pools' idle workers have exited: one started on first use (the
/// timers'). A thread kept every 50 rounds adds three.
const THREAD_SLACK: usize = 1;
/// How long the server's threads may take to settle after the load: twice
/// the 30 s an idle pool worker waits before it exits (`IDLE_TIMEOUT` of the
/// command and task pools in `node/tasks.rs`, `WORKER_IDLE_TIMEOUT` in
/// `gopool.rs`; 10 s for a blocking pool's), so that a stalled runner does not
/// fail the case. The wait ends as soon as they have.
const SETTLE: Duration = Duration::from_secs(60);

/// The environment of a server whose footprint a case measures. glibc's
/// malloc keeps up to 8 arenas per online CPU (32 with 4); once the server's
/// threads outnumber them, the short-lived threads that decode deeply nested
/// messages take turns among the arenas, and each arena keeps the space a
/// decode freed: memory climbs, in steps, towards a ceiling tens of MiB up
/// over hundreds of rounds, with nothing leaked. With two arenas the ceiling
/// is reached within the warm-up. Other allocators ignore the variable.
const MEASURED_ENV: &[(&str, &str)] = &[("MALLOC_ARENA_MAX", "2")];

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
}

/// A server started with `args` and [`MEASURED_ENV`], and its footprint at
/// its start, for [`assert_no_growth`].
fn start_measured(args: &[&str]) -> (Sut, Usage) {
    let sut = Sut::try_start(args, MEASURED_ENV).unwrap_or_else(|e| panic!("{e:#}"));
    let start = Usage::of(sut.process.pid());
    (sut, start)
}

/// Runs `load` [`WARM_UP`] times to warm `sut` up, then [`REPEATS`] times
/// more, and asserts that the server then holds no more memory than after the
/// warm-up, and that it runs no more threads than at its `start` once its
/// pools' idle workers have exited (waiting up to [`SETTLE`]), each plus its
/// slack. A failure shows the footprint every [`SAMPLE_EVERY`] rounds.
fn assert_no_growth(sut: &Sut, start: Usage, mut load: impl FnMut()) {
    let pid = sut.process.pid();
    let mut samples = vec![(0, Usage::of(pid))];
    for round in 1..=WARM_UP + REPEATS {
        load();
        if round == WARM_UP || round % SAMPLE_EVERY == 0 {
            samples.push((round, Usage::of(pid)));
        }
    }
    let warm = samples.iter().find(|(round, _)| *round == WARM_UP).expect("the warm-up's sample").1;
    let last = samples.last().expect("the last sample").1;
    assert!(
        last.rss_kib <= warm.rss_kib + RSS_SLACK_KIB,
        "the server holds {last:?} after the repeats; by round: {samples:?}"
    );
    let deadline = Instant::now() + SETTLE;
    loop {
        let now = Usage::of(pid);
        if now.threads <= start.threads + THREAD_SLACK {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the server runs {} threads {SETTLE:?} after the repeats, {start:?} at its start; by round: {samples:?}",
            now.threads
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Asserts that the server's `output` holds no panic.
fn assert_no_panic(output: &str) {
    assert!(!output.contains("panicked"), "the server panicked:\n{output}");
}

/// The value of the series `name` (with its labels) on the metrics endpoint.
fn metric(sut: &Sut, name: &str) -> u64 {
    revocations::metric(sut, name).unwrap_or_else(|| panic!("no {name} on /metrics"))
}

/// The lines of the server's output that contain each of `parts`.
fn logged(sut: &Sut, parts: &[&str]) -> usize {
    sut.process.output().lines().filter(|l| parts.iter().all(|p| l.contains(p))).count()
}

/// Waits (up to [`DEADLINE`]) until `done`.
fn wait_for(what: &str, done: impl Fn() -> bool) {
    cabby_testkit::services::wait_until(what, DEADLINE, || done().then_some(())).unwrap_or_else(|e| panic!("{e:#}"));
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
/// note: Deviations D-200 and D-216 on one server (`--max_subscriptions_per_session=1 --client_command_rate=1 --client_command_burst=2`): an SSE `POST /events` with 10 subscribes gets the first confirmed, the second rejected by the cap (its token taken), the next 5 rejected for want of a token, and the 6th refusal (`3 × burst`) ends the response, answered `429` with those events, with `rate_limited` instead of a rejection; a WebSocket client sending 8 pings whose `data` nests 10,000 levels has 2 decoded (one token each, each answered `pong`) and the 6 others refused before their decode (logged `deeply nested message refused` with `rate limited`, counted in `failed_client_msg_total`), and is disconnected with `rate_limited`: two `rate_limited` disconnects counted. After 50 more rounds of the same to warm the server up (glibc's malloc held to two arenas), 100 more leave its memory where it was, and once its pools' idle workers have exited it runs no more threads than at its start, plus one started on first use (the timers').
/// note: not_observable on Go: per-connection limits are Cabby deviations.
#[test]
fn limits_bound_sse_batches_and_deep_pings() {
    const BURST: usize = 2;
    rust_only("per-connection limits");
    let (sut, start) = start_measured(&[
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
    let streams: Vec<String> = (0..10).map(|i| ext::identifier(&format!("seam-limits-{i}"))).collect();
    let batch: String =
        streams.iter().map(|id| format!("{}\n", json!({"command": "subscribe", "identifier": id}))).collect();
    let deep_ping = nested_message(10_000).replace(r#""command":"message""#, r#""command":"ping""#);

    // One round. `exact`: what each response holds, which assumes no token
    // comes back during it (one a second): the repeats check the server's
    // footprint only, as a stall under load may refill a token.
    let round = |exact: bool| {
        let mut response = EventStream::open(sut.addr(), "POST", "/events", &[], Some(batch.as_bytes())).expect("POST");
        // Disconnected mid-batch by its overrun: 429. A token that comes back
        // during a repeat may spare it the overrun: 200.
        let statuses: &[u16] = if exact { &[429] } else { &[429, 200] };
        assert!(statuses.contains(&response.status), "status {}", response.status);
        // A 429 response ends after its events; a 200 one is a live stream
        // that does not end (its pings keep it going), so it is let go unread.
        let events = if response.status == 429 { sse_events(&mut response) } else { Vec::new() };
        drop(response);
        let mut client = cable_client(&sut);
        for _ in 0..BURST + 3 * BURST {
            client.send_raw(&deep_ping);
        }
        if !exact {
            // Until the disconnect, or the end of the answers.
            while client.receive_within(DEADLINE).is_ok_and(|m| m != disconnect("rate_limited")) {}
            return;
        }
        let of = |name: &str| -> Vec<&str> {
            let named = events.iter().filter(|(e, _)| e == name);
            named.map(|(_, d)| d["identifier"].as_str().unwrap_or_default()).collect()
        };
        assert_eq!(vec![streams[0].as_str()], of("confirm_subscription"), "{events:?}");
        // The cap's refusal, then 3 × burst refusals for want of a token: the
        // last one gets the disconnect instead, and nothing more is handled.
        let refused: Vec<&str> = streams[1..1 + 3 * BURST].iter().map(String::as_str).collect();
        assert_eq!(refused, of("reject_subscription"), "{events:?}");
        assert_eq!(Some(&("disconnect".to_owned(), disconnect("rate_limited"))), events.last(), "{events:?}");
        // The pings decoded are answered; the refused ones are not.
        let mut answers: Vec<Value> =
            (0..=BURST).map(|_| client.receive_within(DEADLINE).expect("an answer")).collect();
        assert_eq!(Some(disconnect("rate_limited")), answers.pop());
        assert_eq!(vec![json!({"type": "pong"}); BURST], answers);
        assert!(client.wait_for_close(DEADLINE), "the connection is closed");
    };

    round(true);
    wait_for("the refused deep pings logged", || {
        logged(&sut, &["deeply nested message refused", "rate limited"]) == 3 * BURST
    });
    assert_eq!(3 * BURST as u64, metric(&sut, "failed_client_msg_total"));
    assert_eq!(2, metric(&sut, r#"disconnects_total{reason="rate_limited"}"#));
    assert_no_growth(&sut, start, || round(false));
    assert_no_panic(&sut.process.output());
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
    let fake = revocations::app(&ids);
    let sut = revocations::start(store, &fake);

    let gone = revocations::session_gone(store, &sut);
    let (mut client, welcome) = ext::connect(&sut, None);
    ext::subscribe(&mut client, &cabby_testkit::services::unique("chat"));
    let connected = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
    assert_eq!(None, store.kept(&ids), "nothing kept before the remote disconnect");
    let sent_at = revocations::unix_now_micros();
    assert_eq!(201, revocations::remote_disconnect(&sut, &ids));
    let kept = store.kept(&ids).expect("kept before the answer");
    // The server writes it again when its copy comes back through pub/sub,
    // so the time kept is no later than now; the clock reads milliseconds.
    let read_at = revocations::unix_now_micros() + 1_000;
    assert!((sent_at - 1_000_000..=read_at).contains(&kept), "kept {kept}, sent {sent_at}, read {read_at}");
    assert_eq!(disconnect("remote"), client.receive_within(DEADLINE).expect("the remote disconnect"));
    drop(client);
    assert_eq!(1, metric(&sut, r#"disconnects_total{reason="remote"}"#));
    assert_eq!(0, metric(&sut, "failed_revocation_writes_total"));

    revocations::assert_refused_as_disconnected(&sut, &fake, &gone);
    let connects = fake.call_count(Method::Connect);
    let welcome = revocations::restore(&sut, &connected);
    assert_eq!(None, welcome["restored"].as_bool(), "{welcome}");
    assert_eq!(connects + 1, fake.call_count(Method::Connect), "authenticated again");
    assert_no_panic(&sut.process.output());
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084 with the NATS broker and NATS pub/sub (a NATS server of the test's own): the HTTP broadcast of a remote disconnect is answered 201 with the time already in the bucket `_cabby_revocations_` (no failed write counted), the connected session of the identifiers gets the remote disconnect (one `remote` disconnect counted), and the restores of its session ID and of a session of the identifiers gone before are refused (new sessions through the application).
/// note: not_observable on Go: Cabby only (`Broker::record_revocation`).
#[test]
fn nats_remote_disconnect_over_http_is_kept_before_the_answer() {
    rust_only("remote disconnects kept by the broker");
    assert_remote_disconnect_kept_then_refused(&Store::nats(), "seam-nats");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084 as `nats_remote_disconnect_over_http_is_kept_before_the_answer`, with the Redis broker and Redis pub/sub (the time in `<prefix>:rev:<sha256>`).
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn redis_remote_disconnect_over_http_is_kept_before_the_answer() {
    cabby_testkit::redis_broker::rust_only();
    assert_remote_disconnect_kept_then_refused(&Store::redis("seam-redis"), "seam-redis");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-215 with the Redis broker, whose Redis cannot keep the remote disconnect (its key holds a hash): the HTTP broadcast is answered 503 and the connected session of the identifiers gets the remote disconnect all the same (one `remote` disconnect counted). The endpoint's write, made once more, logs `failed to keep a remote disconnect` at error level and counts one `failed_revocation_writes_total`; the server writes the remote disconnect again when its own copy comes back through pub/sub, which logs the same at warn level and counts one more.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn redis_remote_disconnect_over_http_not_kept_is_counted() {
    cabby_testkit::redis_broker::rust_only();
    let store = Store::redis("seam-unkept");
    let sut = revocations::assert_not_kept_still_disconnects(&store, "seam-unkept");
    let failed = |level: &str| logged(&sut, &[&format!("{level} failed to keep a remote disconnect"), "context=node"]);
    wait_for("the failed write of the pub/sub copy", || failed("WRN") == 1);
    assert_eq!(1, failed("ERR"), "{}", sut.process.output());
    assert_eq!(2, metric(&sut, "failed_revocation_writes_total"), "{}", sut.process.output());
    assert_eq!(1, metric(&sut, r#"disconnects_total{reason="remote"}"#));
    assert_no_panic(&sut.process.output());
}

// ---------------------------------------------------------------- drains × dedicated API port × health

const SHUTDOWN_DELAY: Duration = Duration::from_secs(2);
const DRAIN_WINDOW: Duration = Duration::from_secs(3);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(12);
const API_SECRET: &str = "seam-s3cret";
const SESSIONS: usize = 20;
/// How far the drain's times may stray from the settings.
const TIMING_SLACK: Duration = Duration::from_millis(500);

/// One poll: when it started, when its answer (`None`: none) came.
struct Poll<T> {
    started: Instant,
    finished: Instant,
    answer: Option<T>,
}

/// Polls `probe` every 100 ms until `done`, and at most until the shutdown
/// timeout is over (a test that failed leaves no poller behind).
fn poll<T: Send + 'static>(
    done: &Arc<AtomicBool>,
    probe: impl Fn() -> Option<T> + Send + 'static,
) -> JoinHandle<Vec<Poll<T>>> {
    let done = done.clone();
    let until = Instant::now() + SHUTDOWN_TIMEOUT + TIMING_SLACK;
    std::thread::spawn(move || {
        let mut polls = Vec::new();
        while !done.load(Ordering::SeqCst) && Instant::now() < until {
            let started = Instant::now();
            let answer = probe();
            polls.push(Poll { started, finished: Instant::now(), answer });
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
/// note: Deviation D-201 with a dedicated API port (`--api_port`) and the health probe: after SIGTERM with `--shutdown_delay=2 --shutdown_drain_window=3 --shutdown_timeout=12`, health answers `503` `Shutting down` from when the server has taken the signal and `cabby-healthcheck` fails on that 503 during the delay, a client still connects then, and the main port refuses connections once the delay is over; the API port answers every publish `201` until the last session closes, and still answers then; the 21 sessions each get `server_restart` with `reconnect: true` within the window, spread over it, and the process exits cleanly before the shutdown timeout.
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

    // The server's times start between these two: lower bounds count from
    // the first, upper bounds from the second.
    let signalled = Instant::now();
    sut.process.terminate().expect("SIGTERM");
    let sent = Instant::now();
    // The server takes the signal a moment after it is sent: a health
    // check in between still answers 200. The polls start once it has.
    let taken = || health(port).filter(|(status, _)| *status == 503).map(drop);
    cabby_testkit::services::wait_until("health answering 503", SHUTDOWN_DELAY, taken)
        .unwrap_or_else(|e| panic!("{e:#}"));
    let done = Arc::new(AtomicBool::new(false));
    let healths = poll(&done, move || health(port));
    let publishes = poll(&done, move || api_publish(api_port));

    // During the delay: health says so, and a client still connects.
    std::thread::sleep(SHUTDOWN_DELAY / 4);
    let probe = healthcheck(port).expect_err("cabby-healthcheck fails during the delay");
    assert!(probe.contains(" 503 "), "{probe}");
    clients.push(cable_client(&sut));

    // Each session's disconnect, timed when it arrives.
    let readers: Vec<JoinHandle<(Instant, Value)>> = clients
        .into_iter()
        .enumerate()
        .map(|(i, mut client)| {
            std::thread::spawn(move || {
                let deadline = (SHUTDOWN_DELAY + DRAIN_WINDOW + Duration::from_secs(3)).saturating_sub(sent.elapsed());
                let message = client.receive_within(deadline).unwrap_or_else(|e| panic!("session {i}: {e}"));
                (Instant::now(), message)
            })
        })
        .collect();
    let closes: Vec<Instant> = readers
        .into_iter()
        .map(|reader| {
            let (at, message) = reader.join().expect("a session's disconnect");
            assert_eq!(disconnect("server_restart"), message, "{:?} after the signal", at - sent);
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
    let (first, last) = (*closes.iter().min().expect("one"), *closes.iter().max().expect("one"));
    assert!(
        first - signalled + TIMING_SLACK >= SHUTDOWN_DELAY,
        "a session closed {:?} after the signal",
        first - signalled
    );
    assert!(
        last - sent <= SHUTDOWN_DELAY + DRAIN_WINDOW + TIMING_SLACK,
        "a session closed {:?} after the signal",
        last - sent
    );
    let spread: Vec<Duration> = closes.iter().map(|at| *at - first).collect();
    assert!(last - first >= DRAIN_WINDOW / 4, "spread over the window: {spread:?}");
    let drained = format!("num={}", SESSIONS + 1);
    assert_eq!(1, logged(&sut, &["INF draining active connections", &drained]), "{output}");

    // Health: 503 until the listener closes once the delay is over, then no answer.
    let mut answered = 0;
    for poll in &healths {
        let at = poll.started.saturating_duration_since(sent);
        if let Some(answer) = &poll.answer {
            assert_eq!((503, "Shutting down\n"), (answer.0, answer.1.as_str()), "health {at:?} after the signal");
            assert!(at <= SHUTDOWN_DELAY + TIMING_SLACK, "health answered {at:?} after the signal");
            answered += 1;
        }
    }
    assert!(answered > 0, "health answered during the delay");
    assert!(healths.iter().any(|p| p.answer.is_none() && p.started < last), "health refused during the drain");

    // The API port answers every publish until the last session closes, and
    // still answers then; a publish no answer came to must have started
    // near the end, and no answer is other than 201.
    for poll in &publishes {
        let at = poll.started.saturating_duration_since(sent);
        if poll.started + TIMING_SLACK <= last {
            assert_eq!(Some(201), poll.answer, "API publish {at:?} after the signal:\n{output}");
        } else {
            assert!(poll.answer.is_none_or(|status| status == 201), "API publish {at:?} after the signal:\n{output}");
        }
    }
    let last_answer = publishes.iter().filter(|p| p.answer.is_some()).map(|p| p.finished).max();
    assert!(
        last_answer.is_some_and(|at| at + TIMING_SLACK >= last),
        "last API answer {:?}, last close {:?} after the signal",
        last_answer.map(|at| at - sent),
        last - sent
    );

    assert_no_panic(&output);
}

// ---------------------------------------------------------------- origins × SSE batches × Durable Streams × CORS

const ALLOWED: &str = "https://app.example.com";
const DISALLOWED: &str = "https://other.example.net";

/// regression-for: sse/handler_test.go#TestSSEHandler/headers_+_CORS
/// regression-for: ds/handler_test.go#TestDSHandler_GET
/// regression-for: ws/handler_test.go#TestCheckOrigin
/// note: Deviations D-207 and D-208 on one server with `--allowed_origins=app.example.com`, SSE and Durable Streams: a disallowed `Origin` is answered `403` with no body on SSE `GET`, SSE `POST /events` (a `text/plain` batch), Durable Streams `GET` and `HEAD`, as a WebSocket upgrade is, each counted in `disconnects_total{reason="origin"}` and `rejected_clients_total`; so is a request without `Origin` marked `Sec-Fetch-Site: cross-site`, while one with neither header is served. A preflight from the allowed origin gets `Access-Control-Allow-Origin`, `Access-Control-Allow-Credentials: true` and each endpoint's methods and headers (Durable Streams: `X-Signed`, `If-None-Match` and its exposed headers too); a preflight from a disallowed origin is answered `200` without them. After 50 rounds to warm the server up (glibc's malloc held to two arenas), 100 more leave its memory where it was, and once its pools' idle workers have exited it runs no more threads than at its start, plus one started on first use (the timers').
/// note: not_observable on Go: the origin checks of SSE and Durable Streams are Cabby deviations.
#[test]
fn origins_on_sse_batches_durable_streams_and_preflights() {
    rust_only("the origin checks of SSE and Durable Streams");
    let (sut, start) = start_measured(&[
        "--public",
        "--sse",
        "--ds",
        "--broker=memory",
        "--presets=broker",
        "--metrics_http=/metrics",
        "--allowed_origins=app.example.com",
    ]);
    let request = |method: &str, target: &str, headers: &[(&str, &str)], body: Option<&[u8]>| {
        let mut headers = headers.to_vec();
        headers.push(("Connection", "close"));
        raw_http::request(sut.addr(), method, target, &headers, body)
            .unwrap_or_else(|e| panic!("{method} {target}: {e:#}"))
    };
    let batch = format!("{}\n", json!({"command": "subscribe", "identifier": ext::identifier("seam-origin")}));
    let reads: [(&str, &str, Option<&[u8]>); 4] = [
        ("GET", "/events?stream=seam-origin", None),
        ("POST", "/events", Some(batch.as_bytes())),
        ("GET", "/ds/seam-origin?offset=-1", None),
        ("HEAD", "/ds/seam-origin?offset=-1", None),
    ];
    let refusing = [vec![("Origin", DISALLOWED)], vec![("Origin", "null")], vec![("Sec-Fetch-Site", "cross-site")]];
    let preflight = |target: &str, origin: &str| {
        let r = request("OPTIONS", target, &[("Origin", origin), ("Access-Control-Request-Method", "GET")], None);
        assert_eq!(200, r.status, "OPTIONS {target} from {origin}");
        r
    };

    let mut refused = 0;
    assert_no_growth(&sut, start, || {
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

        // Neither header (a client other than a browser): served.
        let mut events = EventStream::open(sut.addr(), "GET", "/events?stream=seam-origin", &[], None).expect("GET");
        assert_eq!(200, events.status);
        assert!(events.next_event(DEADLINE).expect("an event").is_some_and(|e| e.starts_with("event: welcome")));
        drop(events);

        let endpoints = [
            ("/events", "GET, POST, OPTIONS", &["Last-Event-ID", "X-JID"][..], None),
            (
                "/ds/seam-origin",
                "GET, HEAD, OPTIONS",
                &["X-Signed", "Last-Event-ID", "If-None-Match", "X-JID"][..],
                Some("Stream-Next-Offset, Stream-Cursor, Stream-Up-To-Date, ETag"),
            ),
        ];
        for (target, methods, headers, exposed) in endpoints {
            let r = preflight(target, ALLOWED);
            assert_eq!(Some(ALLOWED), r.header("Access-Control-Allow-Origin"), "{target}");
            assert_eq!(Some("true"), r.header("Access-Control-Allow-Credentials"), "{target}");
            assert_eq!(Some(methods), r.header("Access-Control-Allow-Methods"), "{target}");
            assert_eq!(exposed, r.header("Access-Control-Expose-Headers"), "{target}");
            let allowed_headers = r.header("Access-Control-Allow-Headers").unwrap_or_default();
            for header in headers {
                assert!(allowed_headers.contains(header), "{target}: {allowed_headers}");
            }
            let r = preflight(target, DISALLOWED);
            assert_eq!(None, r.header("Access-Control-Allow-Origin"), "{target}");
            assert_eq!(None, r.header("Access-Control-Allow-Credentials"), "{target}");
        }
    });

    assert_eq!(refused, metric(&sut, r#"disconnects_total{reason="origin"}"#));
    assert_eq!(refused, metric(&sut, "rejected_clients_total"));
    assert_no_panic(&sut.process.output());
}
