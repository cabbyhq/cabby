//! Pub/sub and broker behavior when Redis or NATS misbehave: a stalled server
//! (H2), NATS without JetStream (H3), Redis Cluster (H6, M9). They run against
//! both servers; Go is the reference.
//!
//! Setup shared by the scenarios: a public server (`--public`: no RPC, `$pubsub`
//! streams) taking broadcasts over HTTP.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use cabby_testkit::cable_client::{CableClient, ClientError, Options};
use cabby_testkit::fake_redis_cluster::FakeRedisCluster;
use cabby_testkit::fault_proxy::FaultProxy;
use cabby_testkit::raw_http;
use cabby_testkit::services::{self, NatsServer};
use cabby_testkit::sut::{ConfigFile, Sut};
use cabby_testkit::{Backend, backend};
use serde_json::json;

/// How long the broadcasters flood a stalled server.
const FLOOD: Duration = Duration::from_secs(8);
/// Concurrent broadcasters.
const WORKERS: usize = 8;
/// How long one broadcast request may take before the client gives up.
const REQUEST_DEADLINE: Duration = Duration::from_secs(2);

fn public_server(args: &[&str]) -> Sut {
    let mut all = vec!["--public", "--broadcast_adapter=http"];
    all.extend_from_slice(args);
    Sut::start(&all)
}

fn identifier(stream: &str) -> String {
    json!({"channel": "$pubsub", "stream_name": stream}).to_string()
}

fn connect(sut: &Sut) -> CableClient {
    let mut c = CableClient::connect(&format!("ws://{}/cable", sut.addr()), Options::default()).expect("connect");
    assert_eq!(Some("welcome"), c.receive().expect("welcome")["type"].as_str());
    c
}

fn subscribe(c: &mut CableClient, stream: &str) {
    c.send(&json!({"command": "subscribe", "identifier": identifier(stream)}));
    let ack = c.receive().expect("confirmation");
    assert_eq!(Some("confirm_subscription"), ack["type"].as_str(), "unexpected reply {ack}");
}

fn broadcast_addr(sut: &Sut) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port))
}

/// Posts a broadcast; the status, or `None` if no response came within `within`.
fn broadcast(sut: &Sut, stream: &str, data: &str, within: Duration) -> Option<u16> {
    let body = json!({"stream": stream, "data": data}).to_string();
    let headers = [("Content-Type", "application/json")];
    raw_http::request_until(
        broadcast_addr(sut),
        "POST",
        "/_broadcast",
        &headers,
        Some(body.as_bytes()),
        Instant::now() + within,
    )
    .ok()
    .map(|r| r.status)
}

/// Waits until the client receives a broadcast whose data is `text`, skipping
/// anything else (stale messages, pings).
fn received_within(c: &mut CableClient, text: &str, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        match c.receive_within(Duration::from_millis(250)) {
            Ok(m) if m["message"] == text => return true,
            Ok(_) | Err(ClientError::Timeout) => {}
            Err(e) => panic!("client error while waiting for delivery: {e}"),
        }
    }
    false
}

/// Broadcasts `text` every 500 ms until the client receives it.
fn delivered_within(sut: &Sut, c: &mut CableClient, stream: &str, text: &str, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        let _ = broadcast(sut, stream, text, Duration::from_secs(5));
        if received_within(c, text, Duration::from_millis(500)) {
            return true;
        }
    }
    false
}

/// Resident memory of a process (Linux), in KiB.
fn rss_kib(pid: u32) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()
        .and_then(|s| {
            s.lines().find_map(|l| l.strip_prefix("VmRSS:").and_then(|v| v.split_whitespace().next()?.parse().ok()))
        })
        .unwrap_or(0)
}

struct Flood {
    /// Broadcasts answered (201) within the request deadline.
    accepted: usize,
    /// Broadcasts without an answer within the deadline.
    held: usize,
}

/// [`WORKERS`] clients broadcast ~4 KB messages to `stream` for [`FLOOD`].
fn flood(sut: &Sut, stream: &str) -> Flood {
    let accepted = Arc::new(AtomicUsize::new(0));
    let held = Arc::new(AtomicUsize::new(0));
    let end = Instant::now() + FLOOD;
    let pad = "x".repeat(4000);
    std::thread::scope(|s| {
        for w in 0..WORKERS {
            let (accepted, held, pad) = (Arc::clone(&accepted), Arc::clone(&held), pad.clone());
            s.spawn(move || {
                let mut i = 0;
                while Instant::now() < end {
                    let data = json!({"w": w, "i": i, "pad": pad}).to_string();
                    match broadcast(sut, stream, &data, REQUEST_DEADLINE) {
                        Some(201) => accepted.fetch_add(1, Ordering::SeqCst),
                        Some(status) => panic!("broadcast rejected: {status}"),
                        None => held.fetch_add(1, Ordering::SeqCst),
                    };
                    i += 1;
                }
            });
        }
    });
    Flood { accepted: accepted.load(Ordering::SeqCst), held: held.load(Ordering::SeqCst) }
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// note: Review finding H2: Go publishes to Redis synchronously, so a stalled Redis holds broadcast requests back; Cabby queued every publication without bound (25 s stall: RSS 14 MB to 1 GB, 26 s stale deliveries).
/// note: Redis is frozen behind a fault proxy (nothing forwarded, sockets open) while 8 clients broadcast ~4 KB messages for 8 s with a 2 s request deadline.
/// note: Asserted on both servers: requests are held back after a bounded number (Go: none; Cabby: its 1024-message queue), memory stays bounded, and delivery resumes once Redis answers again.
#[test]
fn redis_publishing_holds_broadcasts_back_while_redis_stalls() {
    let redis = services::redis().scope("stallredis");
    let proxy = FaultProxy::start(services::redis().addr());
    let sut = public_server(&["--pubsub=redis", &format!("--redis_url={}", redis.url_via(proxy.addr()))]);
    let stream = redis.name("flood");
    let mut c = connect(&sut);
    subscribe(&mut c, &stream);
    assert!(delivered_within(&sut, &mut c, &stream, "warm", Duration::from_secs(15)), "no delivery before the stall");

    let rss_before = rss_kib(sut.process.pid());
    proxy.freeze();
    let f = flood(&sut, &stream);
    let rss_growth = rss_kib(sut.process.pid()).saturating_sub(rss_before);
    proxy.thaw();

    assert!(f.accepted <= 3000, "{} broadcasts accepted while Redis stalled (unbounded queue)", f.accepted);
    assert!(f.held >= WORKERS, "broadcast requests were not held back ({} held)", f.held);
    assert!(rss_growth < 100 * 1024, "memory grew by {rss_growth} KiB while Redis stalled");
    assert!(
        delivered_within(&sut, &mut c, &stream, "after", Duration::from_secs(40)),
        "no delivery after Redis recovered\nSUT output:\n{}",
        sut.process.output()
    );
    // Logged once per connection (Cabby used to repeat it every 10 s).
    let connected = sut.process.output().lines().filter(|l| l.contains(" INF connected ")).count();
    assert_eq!(1, connected, "SUT output:\n{}", sut.process.output());
}

/// regression-for: pubsub/nats_test.go#TestNATSCommon/Broadcast
/// note: Review finding H2: Go's NATS Publish blocks once the connection's buffers are full (stalled server); Cabby queued every publication without bound, and subscribe/unsubscribe waited behind that queue.
/// note: NATS is frozen behind a fault proxy while 8 clients broadcast ~4 KB messages for 8 s with a 2 s request deadline.
/// note: Asserted on both servers: requests are held back after a bounded number (Go: about 1000, its buffers; Cabby: its 1024-message queue plus the client's), memory stays bounded, and after recovery a new subscription gets its broadcasts at once.
#[test]
fn nats_publishing_holds_broadcasts_back_while_nats_stalls() {
    let nats = NatsServer::start();
    let proxy = FaultProxy::start(SocketAddr::from(([127, 0, 0, 1], nats.port)));
    let sut = public_server(&["--pubsub=nats", &format!("--nats_servers=nats://{}", proxy.addr())]);
    let stream = services::unique("natsflood");
    let mut c = connect(&sut);
    subscribe(&mut c, &stream);
    assert!(delivered_within(&sut, &mut c, &stream, "warm", Duration::from_secs(15)), "no delivery before the stall");

    let rss_before = rss_kib(sut.process.pid());
    proxy.freeze();
    let f = flood(&sut, &stream);
    let rss_growth = rss_kib(sut.process.pid()).saturating_sub(rss_before);
    proxy.thaw();

    assert!(f.accepted <= 8000, "{} broadcasts accepted while NATS stalled (unbounded queue)", f.accepted);
    assert!(f.held >= WORKERS, "broadcast requests were not held back ({} held)", f.held);
    assert!(rss_growth < 150 * 1024, "memory grew by {rss_growth} KiB while NATS stalled");

    // A subscription made after recovery is not stuck behind the backlog.
    let fresh = services::unique("natsfresh");
    let mut c2 = connect(&sut);
    subscribe(&mut c2, &fresh);
    assert!(
        delivered_within(&sut, &mut c2, &fresh, "fresh", Duration::from_secs(10)),
        "a new subscription got nothing after NATS recovered\nSUT output:\n{}",
        sut.process.output()
    );
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Review finding H3: upstream reports a JetStream initialization that fails for good (after 5 retries) to the runner, which exits 1 with the error; Cabby kept running and kept every later broadcast in a growing backlog.
/// note: The NATS server runs without JetStream; the retries take about 30-60 s (upstream backoff).
#[test]
fn nats_broker_without_jetstream_exits_with_the_error() {
    let nats = NatsServer::start();
    let mut sut = public_server(&["--broker=nats", "--pubsub=nats", &format!("--nats_servers={}", nats.url())]);
    let status = sut.process.wait_exit(Duration::from_secs(120)).unwrap_or_else(|e| {
        panic!("the server did not exit: {e:#}\nSUT output:\n{}", sut.process.output());
    });
    let output = sut.process.output();
    assert_eq!(Some(1), status.code(), "SUT output:\n{output}");
    assert!(output.contains("WRN JetStream initialization failed"), "SUT output:\n{output}");
    assert!(
        output.contains(
            "JetStream is unavailable, cause: failed to connect to JetStream KV, cause: failed to create bucket: _anycable_, cause: nats: API error: code=503 err_code=10076 description=jetstream not enabled"
        ),
        "SUT output:\n{output}"
    );
}

/// How long NATS stays unreachable in the outage scenarios: longer than the 5
/// attempts, 0 to 2 s apart, that NATS clients made by default.
const NATS_OUTAGE: Duration = Duration::from_secs(15);

/// A public server with the NATS broker and NATS pub/sub, reaching the
/// shared NATS through `proxy`, plus `extra`; and a client subscribed to a
/// new stream that has had a broadcast delivered.
fn nats_server_behind(proxy: &FaultProxy, extra: &[&str]) -> (Sut, CableClient, String) {
    let url = format!("--nats_servers=nats://{}", proxy.addr());
    let mut args = vec!["--broker=nats", "--pubsub=nats", url.as_str()];
    args.extend_from_slice(extra);
    let sut = public_server(&args);
    let stream = services::unique("natsback");
    let mut c = connect(&sut);
    subscribe(&mut c, &stream);
    assert!(delivered_within(&sut, &mut c, &stream, "warm", Duration::from_secs(15)), "no delivery before the outage");
    (sut, c, stream)
}

/// Closes every connection of the server behind `proxy` (each begins with
/// `CONNECT`) and refuses new ones.
fn cut_nats(proxy: &FaultProxy) {
    proxy.refuse_new(true);
    assert!(proxy.close_where(b"CONNECT") >= 2, "the broker's and pub/sub's NATS connections are open");
}

fn health_status(sut: &Sut) -> u16 {
    raw_http::request(sut.addr(), "GET", "/health", &[], None).map(|r| r.status).unwrap_or_else(|e| {
        panic!("GET /health failed: {e}\nSUT output:\n{}", sut.process.output());
    })
}

/// How many lines of `output` hold `message` and `context=<context>`.
fn logged(output: &str, message: &str, context: &str) -> usize {
    let context = format!("context={context}");
    output.lines().filter(|l| l.contains(message) && l.contains(&context)).count()
}

/// regression-for: pubsub/nats_test.go#TestNATSReconnect
/// note: Deviation D-151: a server with the NATS broker and NATS pub/sub loses NATS for 15 s (its connections closed, new ones refused); `/health` answers 200 meanwhile, as it does when Redis is gone. Once NATS is reachable, both connections come back (the default `max_reconnect_attempts` is -1, no limit; the attempts back off from 250 ms to at most 30 s) and a broadcast reaches the server's subscriber; each connection logs the loss once (`connection failed`) and the recovery once (`connection restored`).
/// note: On Go, `max_reconnect_attempts` defaults to 5.
#[test]
fn nats_server_reconnects_after_a_long_outage() {
    let proxy = FaultProxy::start(services::nats().addr);
    let (sut, mut c, stream) = nats_server_behind(&proxy, &[]);

    cut_nats(&proxy);
    let end = Instant::now() + NATS_OUTAGE;
    while Instant::now() < end {
        assert_eq!(200, health_status(&sut), "/health while NATS is unreachable");
        std::thread::sleep(Duration::from_secs(1));
    }
    proxy.refuse_new(false);

    let back = delivered_within(&sut, &mut c, &stream, "back", Duration::from_secs(45));
    let output = sut.process.output();
    match backend() {
        Backend::Rust => {
            assert!(back, "no delivery after NATS came back\nSUT output:\n{output}");
            for context in ["broker", "pubsub"] {
                let changes =
                    (logged(&output, "connection failed", context), logged(&output, "connection restored", context));
                assert_eq!((1, 1), changes, "{context}: SUT output:\n{output}");
            }
        }
        Backend::Go => assert!(!back, "SUT output:\n{output}"),
    }
}

/// regression-for: pubsub/nats_test.go#TestNATSReconnect
/// note: Deviation D-151: with `max_reconnect_attempts = 2` in `[nats]`, a server that loses NATS makes 2 attempts, then exits 1 with `failed to reconnect to NATS: attempts exceeded`, as Redis pub/sub exits when its attempts run out, so that a supervisor restarts it.
#[test]
fn nats_server_exits_once_its_reconnect_attempts_run_out() {
    let proxy = FaultProxy::start(services::nats().addr);
    let file = ConfigFile::new("natslimit", "[nats]\nmax_reconnect_attempts = 2\n");
    let (mut sut, _c, _stream) = nats_server_behind(&proxy, &[&file.flag()]);

    cut_nats(&proxy);
    let exited = sut.process.wait_exit(Duration::from_secs(30));
    let output = sut.process.output();
    match backend() {
        Backend::Rust => {
            let status = exited.unwrap_or_else(|e| panic!("the server did not exit: {e:#}\nSUT output:\n{output}"));
            assert_eq!(Some(1), status.code(), "SUT output:\n{output}");
            assert!(output.contains("failed to reconnect to NATS: attempts exceeded"), "SUT output:\n{output}");
        }
        Backend::Go => assert!(exited.is_err(), "SUT output:\n{output}"),
    }
}

/// The data of the broadcasts the client receives until one is `last`, and
/// for 300 ms after it.
fn messages_until(c: &mut CableClient, last: &str, within: Duration) -> Vec<String> {
    let mut deadline = Instant::now() + within;
    let mut got = Vec::new();
    while Instant::now() < deadline {
        match c.receive_within(Duration::from_millis(100)) {
            Ok(m) => {
                let Some(text) = m["message"].as_str() else { continue };
                if text == last {
                    deadline = deadline.min(Instant::now() + Duration::from_millis(300));
                }
                got.push(text.to_owned());
            }
            Err(ClientError::Timeout) => {}
            Err(e) => panic!("client error while waiting for delivery: {e}"),
        }
    }
    got
}

/// Starts a public server with `args` (a pub/sub and the legacy broadcaster of
/// the same kind, reading `channel`), and checks that subscriptions to the
/// `refused` streams are rejected and that a broadcast published to `channel`
/// through `target` reaches a subscriber of its stream once.
fn rejects_streams_and_delivers_broadcaster_messages_once(
    args: &[&str],
    refused: &[&str],
    target: &cabby_testkit::publish::Target,
) {
    let mut all = vec!["--public"];
    all.extend_from_slice(args);
    let sut = Sut::start(&all);
    let mut c = connect(&sut);
    for refused in refused {
        c.send(&json!({"command": "subscribe", "identifier": identifier(refused)}));
        let reply = c.receive().expect("rejection");
        assert_eq!(Some("reject_subscription"), reply["type"].as_str(), "{refused}: unexpected reply {reply}");
    }

    let stream = services::unique("refusedstream");
    subscribe(&mut c, &stream);
    assert!(delivered_within(&sut, &mut c, &stream, "warm", Duration::from_secs(15)), "no delivery");
    target.publish(&json!({"stream": stream, "data": "legacy"}).to_string()).expect("publish to the broadcaster");
    assert!(received_within(&mut c, "legacy", Duration::from_secs(10)), "the broadcaster's message did not arrive");
    assert_eq!(Some(201), broadcast(&sut, &stream, "after", Duration::from_secs(5)));
    // Late copies of the warm-up broadcast aside.
    let got: Vec<String> =
        messages_until(&mut c, "after", Duration::from_secs(10)).into_iter().filter(|m| m != "warm").collect();
    assert_eq!(vec!["after".to_owned()], got, "SUT output:\n{}", sut.process.output());
}

/// regression-for: pubsub/nats_test.go#TestNATSCommon/Subscribe_-_Broadcast
/// note: Deviation D-178: a public server with NATS pub/sub and the NATS broadcaster on a subject of its own. A `$pubsub` subscription to a stream named like that subject, like the internal channel, or that NATS takes as a pattern is rejected (`reject_subscription`). A broadcast published on the broadcaster's subject reaches a subscriber of its stream once.
#[test]
fn deviation_d178_nats_rejects_streams_it_cannot_carry() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: D-178 is Cabby-only");
    }
    let nats = services::nats();
    let channel = services::unique("d178bcast");
    let pattern = format!("{channel}.>");
    rejects_streams_and_delivers_broadcaster_messages_once(
        &[
            "--broadcast_adapter=http,nats",
            "--pubsub=nats",
            &format!("--nats_servers={}", nats.url),
            &format!("--nats_channel={channel}"),
        ],
        &[&channel, "__anycable_internal__", &pattern],
        &cabby_testkit::publish::Target::Nats { addr: nats.addr, subject: channel.clone() },
    );
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Subscribe_-_Broadcast
/// note: Deviation D-194: a public server with Redis pub/sub and the legacy Redis broadcaster on a channel of its own. A `$pubsub` subscription to a stream named like that channel or like the internal channel is rejected (`reject_subscription`). A broadcast published to the broadcaster's channel reaches a subscriber of its stream once.
#[test]
fn deviation_d194_redis_rejects_streams_named_like_its_channels() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: D-194 is Cabby-only");
    }
    let addr = services::redis().addr();
    let channel = services::unique("d194bcast");
    rejects_streams_and_delivers_broadcaster_messages_once(
        &[
            "--broadcast_adapter=http,redis",
            "--pubsub=redis",
            &format!("--redis_url=redis://{addr}"),
            &format!("--redis_channel={channel}"),
        ],
        &[&channel, "__anycable_internal__"],
        &cabby_testkit::publish::Target::RedisPublish { addr, channel: channel.clone() },
    );
}

/// Subscribes to `n` streams, broadcasts to each concurrently and returns the
/// streams whose broadcast never arrived.
fn missing_cluster_deliveries(sut: &Sut, prefix: &str, n: usize) -> Vec<String> {
    let streams: Vec<String> = (0..n).map(|i| format!("{prefix}-{i}")).collect();
    let mut c = connect(sut);
    for s in &streams {
        subscribe(&mut c, s);
    }
    // Let the subscriptions reach the node before publishing.
    std::thread::sleep(Duration::from_secs(1));
    std::thread::scope(|scope| {
        for s in &streams {
            scope.spawn(move || {
                assert_eq!(Some(201), broadcast(sut, s, s, Duration::from_secs(10)), "broadcast to {s}");
            });
        }
    });
    let mut missing: std::collections::BTreeSet<String> = streams.iter().cloned().collect();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !missing.is_empty() && Instant::now() < deadline {
        match c.receive_within(Duration::from_millis(250)) {
            Ok(m) => {
                if let Some(text) = m["message"].as_str() {
                    missing.remove(text);
                }
            }
            Err(ClientError::Timeout) => {}
            Err(e) => panic!("client error: {e}"),
        }
    }
    missing.into_iter().collect()
}

/// regression-for: redis/config_test.go#TestCluster
/// note: Review finding H6: Go publishes each broadcast with its own PUBLISH, routed by the channel's slot; Cabby pipelined a batch of channels in one request, which the cluster client rejects across slots (CROSSSLOT), and dropped the batch.
/// note: A fake single-node cluster (all slots) answers each PUBLISH after 100 ms, so that publications queue up and get batched.
#[test]
fn redis_cluster_publishes_every_broadcast() {
    let cluster = FakeRedisCluster::start(Duration::from_millis(100));
    let port = cluster.addr().port();
    let sut =
        public_server(&["--pubsub=redis", &format!("--redis_url=redis://127.0.0.1:{port},redis://localhost:{port}")]);
    let missing = missing_cluster_deliveries(&sut, "room", 20);
    assert!(missing.is_empty(), "not delivered: {missing:?}\nSUT output:\n{}", sut.process.output());
    let published = cluster.published();
    for i in 0..20 {
        assert!(published.contains(&format!("room-{i}")), "room-{i} never published: {published:?}");
    }
}

/// regression-for: redis/config_test.go#TestCluster
/// note: `?client_name=` in the URL of a Redis Cluster names the connections: every PUBLISH the fake cluster gets comes from a connection named with it (rueidis sends the name in HELLO; Cabby with CLIENT SETNAME once its cluster connection is open). Cabby 0.5.9 named only the subscriber's connection.
#[test]
fn redis_cluster_connections_get_the_client_name() {
    let cluster = FakeRedisCluster::start(Duration::ZERO);
    let port = cluster.addr().port();
    let url = format!("--redis_url=redis://127.0.0.1:{port}?client_name=cabby-node,redis://localhost:{port}");
    let sut = public_server(&["--pubsub=redis", &url]);
    let missing = missing_cluster_deliveries(&sut, "named", 5);
    assert!(missing.is_empty(), "not delivered: {missing:?}\nSUT output:\n{}", sut.process.output());
    let names = cluster.publisher_names();
    assert!(
        !names.is_empty() && names.iter().all(|n| n.as_deref() == Some("cabby-node")),
        "names of the publishing connections: {names:?}"
    );
}

/// regression-for: redis/config_test.go#TestBasic
/// note: Review finding M9: with a single Redis URL, rueidis probes the server with CLUSTER SLOTS (CLUSTER SHARDS from Redis 7) and uses a cluster client when it is a cluster node; Cabby always used a plain connection.
#[test]
fn redis_cluster_node_given_as_a_single_url_is_probed() {
    let cluster = FakeRedisCluster::start(Duration::ZERO);
    let sut = public_server(&["--pubsub=redis", &format!("--redis_url=redis://{}", cluster.addr())]);
    let missing = missing_cluster_deliveries(&sut, "single", 5);
    assert!(missing.is_empty(), "not delivered: {missing:?}\nSUT output:\n{}", sut.process.output());
    let commands = cluster.commands();
    assert!(commands.iter().any(|c| c == "CLUSTER SLOTS"), "no cluster probe: {commands:?}");
}
