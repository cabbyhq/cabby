//! Deviation D-146: after its pub/sub connection comes back, a server
//! delivers to its clients the messages they missed meanwhile, read from a
//! broker whose history all servers share. Two servers, A and B; B reaches
//! the pub/sub service through a fault proxy, a subscriber on B, and every
//! broadcast goes through A:
//!
//! - the proxy closes B's pub/sub connection and refuses B's reconnection
//!   attempts while A broadcasts, then lets B reconnect, and A broadcasts
//!   more right away (before B has subscribed again);
//! - once B has subscribed again, a last broadcast goes through A, and B's
//!   subscriber must have every message once, in offset order.
//!
//! With the memory broker each server keeps only its own history, so there
//! is nothing to read: B's subscriber misses what was published while B's
//! pub/sub connection was down, as before.

use std::time::Duration;

use cabby_testkit::cable_client::CableClient;
use cabby_testkit::delivery_order::{self as order, RECEIVE_DEADLINE, Received};
use cabby_testkit::fault_proxy::FaultProxy;
use cabby_testkit::postgres::PgScope;
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services::{self, RedisScope};
use cabby_testkit::sut::{ConfigFile, Sut};
use cabby_testkit::{Backend, backend};

/// Broadcasts through A while B's pub/sub connection is down, and right
/// after it may connect again.
const WHILE_DOWN: usize = 10;
const AFTER_RETURN: usize = 10;
/// How long the proxy refuses B's reconnection attempts.
const REFUSED_FOR: Duration = Duration::from_secs(1);
/// How long B's subscriber is watched for anything more.
const QUIET: Duration = Duration::from_millis(700);

/// Starts a server with HTTP broadcasts, public streams and no RPC, plus
/// `extra`, and waits for its broadcast port.
fn server(extra: &[String]) -> Sut {
    let mut args = vec!["--broadcast_adapter=http", "--norpc", "--noauth", "--public_streams"];
    args.extend(extra.iter().map(String::as_str));
    let mut sut = Sut::try_start(&args, &[]).unwrap_or_else(|e| panic!("{e:#}"));
    let broadcast = std::net::SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    sut.process.wait_listening(broadcast, Duration::from_secs(10)).unwrap_or_else(|e| panic!("{e:#}"));
    sut
}

/// B's pub/sub connection, behind `proxy`: the bytes that tell it from B's
/// other connections, and how to tell that B has subscribed to the stream
/// again (A, with no subscriber, has not).
struct PubSubLink<'a> {
    proxy: &'a FaultProxy,
    marker: &'a [u8],
    resubscribed: Box<dyn Fn() + 'a>,
}

impl PubSubLink<'_> {
    /// Closes B's pub/sub connection and refuses its reconnection attempts.
    fn cut(&self) {
        self.proxy.refuse_new(true);
        assert!(self.proxy.close_where(self.marker) > 0, "B's pub/sub connection is open");
    }

    /// Lets B reconnect.
    fn mend(&self) {
        self.proxy.refuse_new(false);
    }
}

/// Numbered broadcasts to one stream through A.
struct Broadcasts<'a> {
    a: &'a Sut,
    stream: String,
    n: u64,
}

impl Broadcasts<'_> {
    fn send(&mut self, count: usize) {
        self.send_through(self.a, "a", count);
    }

    /// `count` broadcasts through `server`, marked with `origin`.
    fn send_through(&mut self, server: &Sut, origin: &str, count: usize) {
        for _ in 0..count {
            self.n += 1;
            order::http_broadcast(server, &self.stream, &order::data(origin, 0, self.n as usize));
        }
    }
}

/// The broadcasts `subscriber` receives up to the one numbered `last`,
/// plus anything that arrives after it within [`QUIET`].
fn receive_through(subscriber: &mut CableClient, last: u64) -> Vec<Received> {
    let mut received: Vec<Received> = Vec::new();
    while received.last().is_none_or(|r| r.data["n"].as_u64() != Some(last)) {
        let m = subscriber.receive_within(RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("message {last}: {e}"));
        if m.get("message").is_some() {
            received.push(order::received(&m));
        }
    }
    while let Ok(m) = subscriber.receive_within(QUIET) {
        if m.get("message").is_some() {
            received.push(order::received(&m));
        }
    }
    received
}

/// What B's subscriber received: the warm-up, the messages broadcast while
/// B's pub/sub connection was down and right after it came back, and the
/// last one, plus anything that arrived after them within [`QUIET`].
fn missed_while_down(a: &Sut, b: &Sut, stream: &str, link: &PubSubLink<'_>) -> Vec<Received> {
    missed_while_down_for(a, b, stream, link, REFUSED_FOR)
}

/// [`missed_while_down`], with B's reconnection attempts refused for `refused_for`.
fn missed_while_down_for(
    a: &Sut,
    b: &Sut,
    stream: &str,
    link: &PubSubLink<'_>,
    refused_for: Duration,
) -> Vec<Received> {
    let mut subscriber = order::cable_subscriber(b, &order::pubsub_identifier(stream));
    let mut broadcasts = Broadcasts { a, stream: stream.to_owned(), n: 0 };
    broadcasts.send(1);
    let mut received = order::receive_cable(&mut subscriber, 1);

    link.cut();
    broadcasts.send(WHILE_DOWN);
    std::thread::sleep(refused_for);
    link.mend();
    broadcasts.send(AFTER_RETURN);
    (link.resubscribed)();
    broadcasts.send(1);
    received.extend(receive_through(&mut subscriber, broadcasts.n));
    received
}

/// The `n` of each message B's subscriber received.
fn numbers(received: &[Received]) -> Vec<u64> {
    received.iter().map(|r| r.data["n"].as_u64().unwrap_or_default()).collect()
}

fn all_numbers() -> Vec<u64> {
    (1..=(2 + WHILE_DOWN + AFTER_RETURN) as u64).collect()
}

/// Every message once, in offset order (one origin, so one order).
fn assert_caught_up(received: &[Received]) {
    assert_eq!(all_numbers(), numbers(received), "every message once, in the order broadcast");
    order::assert_all_in_offset_order("B's subscriber", &order::offsets(received), all_numbers().len());
}

/// The warm-up and the last message only.
fn assert_missed(received: &[Received]) {
    assert_eq!(vec![1, all_numbers().len() as u64], numbers(received), "the messages broadcast meanwhile are missed");
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-146: two servers with the Redis broker and Redis pub/sub; B's pub/sub connection is closed and its reconnection refused for a second while A broadcasts 10 messages, A broadcasts 10 more as soon as B may reconnect, and one more once B has subscribed again: B's subscriber gets all 22 once, in offset order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_redis_server_delivers_what_its_clients_missed_while_pubsub_was_down() {
    let t = RedisPair::start("d146redis", &[]);
    assert_caught_up(&missed_while_down(&t.a, &t.b, &t.stream, &t.link()));
}

/// regression-for: pubsub/nats_test.go#TestNATSReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_NATS/Subscribe_+_History
/// note: Deviation D-146: as `deviation_d146_redis_server_delivers_what_its_clients_missed_while_pubsub_was_down`, with the NATS broker and NATS pub/sub (B's pub/sub connection is the one that subscribes to the internal channel): B's subscriber gets all 22 once, in offset order. Go delivers the warm-up and the last message only.
#[test]
fn deviation_d146_nats_server_delivers_what_its_clients_missed_while_pubsub_was_down() {
    let t = NatsPair::start();
    let received = missed_while_down(&t.a, &t.b, &t.stream, &t.link());
    match backend() {
        Backend::Rust => assert_caught_up(&received),
        Backend::Go => assert_missed(&received),
    }
}

/// How long B's NATS pub/sub reconnection attempts are refused in the long
/// outage: longer than the 5 attempts, 0 to 2 s apart, that NATS clients
/// made by default.
const LONG_OUTAGE: Duration = Duration::from_secs(15);

/// regression-for: pubsub/nats_test.go#TestNATSReconnect
/// note: Deviation D-151: as `deviation_d146_nats_server_delivers_what_its_clients_missed_while_pubsub_was_down`, with B's reconnection attempts refused for 15 s instead of 1 s: B's pub/sub keeps trying (the default `max_reconnect_attempts` is -1, no limit), and once it is back its subscriber gets all 22 once, in offset order; B logs the loss once and the recovery once.
#[test]
fn nats_pubsub_reconnects_after_a_long_outage_and_catches_up() {
    let t = NatsPair::start();
    match backend() {
        Backend::Rust => {
            assert_caught_up(&missed_while_down_for(&t.a, &t.b, &t.stream, &t.link(), LONG_OUTAGE));
            let output = t.b.process.output();
            let logged =
                |what: &str| output.lines().filter(|l| l.contains(what) && l.contains("context=pubsub")).count();
            assert_eq!((1, 1), (logged("connection failed"), logged("connection restored")), "B's output:\n{output}");
        }
        Backend::Go => {
            let _subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
            let link = t.link();
            link.cut();
            std::thread::sleep(LONG_OUTAGE);
            link.mend();
            let monitor = &services::nats().monitor;
            assert!(monitor.wait_subscriptions(&t.stream, 1, Duration::from_secs(20)).is_err(), "B's subscription");
        }
    }
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-146: as `deviation_d146_redis_server_delivers_what_its_clients_missed_while_pubsub_was_down`, with the Postgres broker and Postgres pub/sub (B's LISTEN connection): B's subscriber gets all 22 once, in offset order. not_observable on Go: AnyCable has no Postgres adapters (D-070, D-071).
#[test]
fn deviation_d146_postgres_server_delivers_what_its_clients_missed_while_pubsub_was_down() {
    let t = PgPair::start();
    assert_caught_up(&missed_while_down(&t.a, &t.b, &t.stream, &t.link()));
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-146 (its limit): two servers with the memory broker and Redis pub/sub. Each server keeps only its own history, so nothing can be read back: B's subscriber gets the warm-up and the last message only, as on Go.
#[test]
fn deviation_d146_with_the_memory_broker_missed_messages_are_not_delivered() {
    let scope = services::redis().scope("d146memory");
    let proxy = FaultProxy::start(services::redis().addr());
    let stream = scope.name("s");
    let args =
        |url: String| vec!["--broker=memory".to_owned(), "--pubsub=redis".to_owned(), format!("--redis_url={url}")];
    let (a, b) = (server(&args(scope.url())), server(&args(scope.url_via(proxy.addr()))));
    let resubscribed = || scope.wait_numsub(&stream, 1, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    let link = PubSubLink { proxy: &proxy, marker: b"SUBSCRIBE", resubscribed: Box::new(resubscribed) };
    assert_missed(&missed_while_down(&a, &b, &stream, &link));
}

/// Two servers with the Redis broker and Redis pub/sub on one scope; B
/// reaches Redis through a fault proxy (`b_args` replace B's Redis URL when
/// given).
struct RedisPair {
    scope: RedisScope,
    proxy: FaultProxy,
    stream: String,
    a: Sut,
    b: Sut,
}

impl RedisPair {
    fn start(tag: &str, extra: &[&str]) -> Self {
        Self::start_with(tag, extra, |_, proxy| vec![format!("--redis_url={}", proxy)])
    }

    /// `b_redis(scope, proxy URL)`: B's Redis arguments.
    fn start_with(tag: &str, extra: &[&str], b_redis: impl Fn(&RedisScope, &str) -> Vec<String>) -> Self {
        rb::rust_only();
        let scope = services::redis().scope(tag);
        let proxy = FaultProxy::start(services::redis().addr());
        let common = |redis: Vec<String>| {
            let mut args = vec!["--broker=redis".to_owned(), format!("--redis_broker_key_prefix={}", scope.prefix)];
            args.extend(redis);
            args.extend(extra.iter().map(|a| (*a).to_owned()));
            args
        };
        let a = server(&common(vec![format!("--redis_url={}", scope.url())]));
        let b = server(&common(b_redis(&scope, &scope.url_via(proxy.addr()))));
        Self { stream: scope.name("s"), scope, proxy, a, b }
    }

    fn resubscribed(&self) {
        self.scope.wait_numsub(&self.stream, 1, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    }

    fn link(&self) -> PubSubLink<'_> {
        PubSubLink { proxy: &self.proxy, marker: b"SUBSCRIBE", resubscribed: Box::new(|| self.resubscribed()) }
    }

    fn broadcasts(&self) -> Broadcasts<'_> {
        Broadcasts { a: &self.a, stream: self.stream.clone(), n: 0 }
    }

    /// Waits until B has logged `line` (up to 5 s) and returns how often.
    fn logged(&self, line: &str) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let count = self.b.process.output().matches(line).count();
            if count > 0 || std::time::Instant::now() >= deadline {
                return count;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// A subscriber on B, the outage with `while_down` run while B's pub/sub
/// connection is down, and a last broadcast once B has subscribed again:
/// what the subscriber received from the cut on.
fn outage(
    t: &RedisPair,
    subscriber: &mut CableClient,
    broadcasts: &mut Broadcasts<'_>,
    while_down: impl FnOnce(&mut Broadcasts<'_>),
) -> Vec<Received> {
    down_until_resubscribed(t, broadcasts, while_down);
    last_broadcast(subscriber, broadcasts)
}

/// B's pub/sub connection cut while `while_down` runs, then let back until
/// B has subscribed again.
fn down_until_resubscribed(
    t: &RedisPair,
    broadcasts: &mut Broadcasts<'_>,
    while_down: impl FnOnce(&mut Broadcasts<'_>),
) {
    let link = t.link();
    link.cut();
    while_down(broadcasts);
    std::thread::sleep(REFUSED_FOR);
    link.mend();
    t.resubscribed();
}

/// One more broadcast; what the subscriber received up to it.
fn last_broadcast(subscriber: &mut CableClient, broadcasts: &mut Broadcasts<'_>) -> Vec<Received> {
    broadcasts.send(1);
    receive_through(subscriber, broadcasts.n)
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-146: a stream with a subscriber on B that has had no message yet (B reads the stream's position once it has kept a subscriber for a second); 5 messages broadcast through A while B's pub/sub connection is down reach B's subscriber once it is back, before the next one. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_a_stream_quiet_until_the_outage_is_caught_up() {
    let t = RedisPair::start("d146quiet", &[]);
    let mut subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
    // B reads the stream's position once it has kept a subscriber for the seed delay.
    std::thread::sleep(cabby_core::pubsub::SEED_DELAY + Duration::from_millis(700));
    let mut broadcasts = t.broadcasts();
    let received = outage(&t, &mut subscriber, &mut broadcasts, |b| b.send(5));
    assert_eq!((1..=6).collect::<Vec<u64>>(), numbers(&received));
    order::assert_all_in_offset_order("B's subscriber", &order::offsets(&received), 6);
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-146: with --history_limit=5, 10 messages broadcast while B's pub/sub connection is down: B's subscriber gets the 5 the history still holds, then the next one (broadcast once B has read them), and B logs one warning that some missed messages are no longer in the history. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_missed_messages_no_longer_kept_are_reported_once() {
    let t = RedisPair::start("d146trim", &["--history_limit=5"]);
    let mut subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
    let mut broadcasts = t.broadcasts();
    broadcasts.send(1);
    order::receive_cable(&mut subscriber, 1);
    down_until_resubscribed(&t, &mut broadcasts, |b| b.send(10));
    // B reads what it missed once it has subscribed again: a broadcast stored
    // before that read would trim one of the 5 out of the history first.
    let trimmed = "are no longer in the history";
    assert_eq!(1, t.logged(trimmed), "one warning once B has read the history:\n{}", t.b.process.output());
    let received = last_broadcast(&mut subscriber, &mut broadcasts);
    assert_eq!(vec![7, 8, 9, 10, 11, 12], numbers(&received));
    order::assert_in_offset_order("B's subscriber", &order::offsets(&received));
    assert_eq!(1, t.logged(trimmed), "one warning:\n{}", t.b.process.output());
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_unknown_epoch
/// note: Deviation D-146: while B's pub/sub connection is down, A broadcasts 2 messages, the stream's state is deleted from Redis (as an eviction would), and A broadcasts 2 more, which get a new epoch: B's subscriber gets all 4 in order (2 in the old epoch, 2 in the new one), then the next one, and B logs one warning about the new epoch. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_an_epoch_changed_meanwhile_is_followed() {
    let t = RedisPair::start("d146epoch", &[]);
    let mut subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
    let mut broadcasts = t.broadcasts();
    broadcasts.send(1);
    let first = order::receive_cable(&mut subscriber, 1);
    let epoch = |r: &Received| r.epoch.clone();
    let meta = format!("{}:{{s:{}}}:meta", t.scope.prefix, t.stream);
    let received = outage(&t, &mut subscriber, &mut broadcasts, |b| {
        b.send(2);
        assert_eq!(1, t.scope.command(&["DEL", &meta]).expect("DEL").as_int().unwrap_or_default(), "{meta}");
        b.send(2);
    });
    assert_eq!(vec![2, 3, 4, 5, 6], numbers(&received));
    let old = epoch(&first[0]);
    assert_eq!(vec![old.clone(), old.clone()], received[..2].iter().map(epoch).collect::<Vec<_>>());
    assert!(received[2..].iter().all(|r| r.epoch != old && r.epoch == received[2].epoch), "{received:?}");
    assert_eq!(1, t.logged("got a new epoch"), "one warning:\n{}", t.b.process.output());
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// note: Deviation D-146: one client on B subscribed to 40 streams, which gets one message on each before B's pub/sub connection is cut; 3 messages to each stream while it is down; once it is back, one more to each: every stream's messages arrive once, in offset order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_many_streams_are_caught_up() {
    const STREAMS: usize = 40;
    let t = RedisPair::start("d146many", &[]);
    let streams: Vec<String> = (0..STREAMS).map(|i| t.scope.name(&format!("s{i}"))).collect();
    let mut client = order::cable_subscriber(&t.b, &order::pubsub_identifier(&streams[0]));
    for stream in &streams[1..] {
        client.send(&serde_json::json!({"command": "subscribe", "identifier": order::pubsub_identifier(stream)}));
        let ack = client.receive_within(RECEIVE_DEADLINE).expect("subscription reply");
        assert_eq!(Some("confirm_subscription"), ack["type"].as_str(), "{ack}");
    }
    let wait_subscribed = || {
        for stream in &streams {
            t.scope.wait_numsub(stream, 1, RECEIVE_DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
        }
    };
    let send_all = |n: usize| {
        for stream in &streams {
            order::http_broadcast(&t.a, stream, &order::data("a", 0, n));
        }
    };
    let mut by_stream: std::collections::BTreeMap<String, Vec<(u64, u64)>> = std::collections::BTreeMap::new();
    // Receives until the client has `count` messages in all: the number of
    // streams it has messages of.
    let mut receive_until = |count: usize| {
        let deadline = std::time::Instant::now() + RECEIVE_DEADLINE;
        while by_stream.values().map(Vec::len).sum::<usize>() < count && std::time::Instant::now() < deadline {
            let Ok(m) = client.receive_within(RECEIVE_DEADLINE) else { break };
            if m.get("message").is_some() {
                let stream = serde_json::from_str::<serde_json::Value>(m["identifier"].as_str().unwrap_or_default())
                    .ok()
                    .and_then(|i| i["stream_name"].as_str().map(str::to_owned))
                    .unwrap_or_default();
                let r = order::received(&m);
                by_stream.entry(stream).or_default().push((r.data["n"].as_u64().unwrap_or_default(), r.offset));
            }
        }
        by_stream.len()
    };
    // Every stream has a position on B before the cut: a stream whose first
    // message has not reached B when its pub/sub connection breaks has none,
    // and is not caught up (D-146).
    wait_subscribed();
    send_all(1);
    assert_eq!(STREAMS, receive_until(STREAMS), "message 1 on every stream before the cut");
    let link = t.link();
    link.cut();
    (2..=4).for_each(send_all);
    std::thread::sleep(REFUSED_FOR);
    link.mend();
    wait_subscribed();
    send_all(5);
    assert_eq!(STREAMS, receive_until(STREAMS * 5));
    for (stream, got) in by_stream {
        assert_eq!(vec![(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)], got, "{stream}");
    }
    let output = t.b.process.output();
    assert!(!output.contains("streams without a known position were not caught up"), "B's output:\n{output}");
}

/// B's broker reaches Redis through `broker_proxy`, its pub/sub through
/// the pair's proxy (a configuration file sets the pub/sub's Redis).
fn split_pair(tag: &str, broker_proxy: &FaultProxy) -> (RedisPair, ConfigFile) {
    let file = std::cell::OnceCell::new();
    let t = RedisPair::start_with(tag, &[], |scope, pubsub_url| {
        let toml = format!(
            "[redis_pubsub.Redis]\nurl = \"{pubsub_url}\"\nmax_reconnect_attempts = 5\nkeepalive_ping_interval = 30\n"
        );
        let config: &ConfigFile = file.get_or_init(|| ConfigFile::new(tag, &toml));
        vec![format!("--redis_url={}", scope.url_via(broker_proxy.addr())), config.flag()]
    });
    (t, file.into_inner().expect("the configuration file"))
}

/// The broker of B: its connections closed and new ones refused.
fn cut_broker(proxy: &FaultProxy) {
    proxy.refuse_new(true);
    assert!(proxy.close_where(b"*") > 0, "B's broker connection is open");
}

/// A subscriber on B; B's broker and pub/sub are cut while A broadcasts 5
/// messages, B's pub/sub comes back (the broker stays unreachable) and A
/// broadcasts one more. Returns the subscriber and the last number.
fn pubsub_back_without_the_broker(t: &RedisPair, broker: &FaultProxy) -> (CableClient, u64) {
    let mut subscriber = order::cable_subscriber(&t.b, &order::pubsub_identifier(&t.stream));
    let mut broadcasts = t.broadcasts();
    broadcasts.send(1);
    order::receive_cable(&mut subscriber, 1);
    let link = t.link();
    cut_broker(broker);
    link.cut();
    broadcasts.send(5);
    std::thread::sleep(REFUSED_FOR);
    link.mend();
    t.resubscribed();
    broadcasts.send(1);
    (subscriber, broadcasts.n)
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-146: B's broker and B's pub/sub reach Redis through separate proxies. Both are cut while A broadcasts 5 messages; B's pub/sub comes back first and A broadcasts one more, which B holds while its broker is unreachable (nothing reaches the subscriber for 1.5 s); once the broker is reachable again, within the 10 s bound, B's subscriber gets all 6 in order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_a_broker_unreachable_when_pubsub_returns_is_read_again() {
    let broker = FaultProxy::start(services::redis().addr());
    let (t, _config) = split_pair("d146retry", &broker);
    let (mut subscriber, last) = pubsub_back_without_the_broker(&t, &broker);
    let early = subscriber.receive_within(Duration::from_millis(1500));
    assert!(early.is_err(), "held while the broker is unreachable, got {early:?}");
    broker.refuse_new(false);
    assert_eq!((2..=last).collect::<Vec<u64>>(), numbers(&receive_through(&mut subscriber, last)));
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-146: as `deviation_d146_a_broker_unreachable_when_pubsub_returns_is_read_again`, but the broker stays unreachable and B is stopped (SIGTERM) while it tries to read: it exits within 5 s. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_a_server_stops_during_a_catch_up() {
    let broker = FaultProxy::start(services::redis().addr());
    let (mut t, _config) = split_pair("d146stop", &broker);
    let (_subscriber, _) = pubsub_back_without_the_broker(&t, &broker);
    std::thread::sleep(Duration::from_millis(500));
    let stopping = std::time::Instant::now();
    t.b.process.stop(Duration::from_secs(20)).expect("B stops");
    let took = stopping.elapsed();
    assert!(took < Duration::from_secs(5), "stopped after {took:?}");
}

/// Two servers with the NATS broker and NATS pub/sub; B reaches NATS
/// through a fault proxy, and its pub/sub connection is the one that
/// subscribes to the internal channel.
struct NatsPair {
    proxy: FaultProxy,
    stream: String,
    a: Sut,
    b: Sut,
}

impl NatsPair {
    fn start() -> Self {
        let nats = services::nats();
        let proxy = FaultProxy::start(nats.addr);
        let args =
            |url: String| vec!["--broker=nats".to_owned(), "--pubsub=nats".to_owned(), format!("--nats_servers={url}")];
        let (a, b) = (server(&args(nats.url.clone())), server(&args(format!("nats://{}", proxy.addr()))));
        Self { proxy, stream: services::unique("d146nats"), a, b }
    }

    fn link(&self) -> PubSubLink<'_> {
        let resubscribed = || {
            services::nats()
                .monitor
                .wait_subscriptions(&self.stream, 1, RECEIVE_DEADLINE)
                .unwrap_or_else(|e| panic!("{e:#}"))
        };
        PubSubLink { proxy: &self.proxy, marker: b"SUB __anycable_internal__", resubscribed: Box::new(resubscribed) }
    }
}

/// Two servers with the Postgres broker and Postgres pub/sub; B reaches
/// Postgres through a fault proxy, and its pub/sub connection is its
/// `LISTEN` connection.
struct PgPair {
    scope: PgScope,
    proxy: FaultProxy,
    stream: String,
    a: Sut,
    b: Sut,
}

impl PgPair {
    fn start() -> Self {
        cabby_testkit::postgres::rust_only();
        let scope = PgScope::new("d146");
        let proxy = FaultProxy::start(scope.addr());
        let config = scope.plain_config();
        let args = |url: &str| {
            vec![
                "--broker=postgres".to_owned(),
                "--pubsub=postgres".to_owned(),
                format!("--postgres_url={url}"),
                format!("--postgres_schema={}", config.schema),
                format!("--postgres_channel={}", config.channel),
            ]
        };
        let (a, b) = (server(&args(&config.url)), server(&args(&scope.url_via(proxy.addr()))));
        Self { stream: services::unique("d146pg"), scope, proxy, a, b }
    }

    /// B's `LISTEN` connection as it is now (made before the cut).
    fn link(&self) -> PubSubLink<'_> {
        let listener = self.scope.pubsub_listener();
        let before = self.scope.pids(&listener);
        let resubscribed = move || self.scope.wait_listening_again(&listener, &before);
        PubSubLink { proxy: &self.proxy, marker: b"pubsub-listen", resubscribed: Box::new(resubscribed) }
    }
}

/// A subscriber on B; broadcasts alternate between B and A before the cut
/// and while B's pub/sub connection is down, go through B right after it
/// may reconnect, and once more through B after it has subscribed again.
/// What the subscriber received.
fn own_and_others(a: &Sut, b: &Sut, stream: &str, link: &PubSubLink<'_>) -> Vec<Received> {
    let mut subscriber = order::cable_subscriber(b, &order::pubsub_identifier(stream));
    let mut broadcasts = Broadcasts { a, stream: stream.to_owned(), n: 0 };
    let both = |broadcasts: &mut Broadcasts<'_>| {
        broadcasts.send_through(b, "b", 1);
        broadcasts.send_through(a, "a", 1);
    };
    both(&mut broadcasts);
    let mut received = order::receive_cable(&mut subscriber, 2);
    link.cut();
    (0..5).for_each(|_| both(&mut broadcasts));
    std::thread::sleep(REFUSED_FOR);
    link.mend();
    broadcasts.send_through(b, "b", 3);
    (link.resubscribed)();
    broadcasts.send_through(b, "b", 1);
    received.extend(receive_through(&mut subscriber, broadcasts.n));
    received
}

/// Every message once; those through one server in offset order.
fn assert_each_once(received: &[Received]) {
    let mut numbers = numbers(received);
    numbers.sort_unstable();
    assert_eq!((1..=16).collect::<Vec<u64>>(), numbers, "every message exactly once");
    for (origin, offsets) in order::offsets_by_origin(received) {
        order::assert_in_offset_order(&format!("messages through server {origin}"), &offsets);
    }
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-146: broadcasts accepted by B itself reach B's clients through Redis (the broadcast script publishes them, B's pub/sub brings them back). B and A take turns broadcasting before and during the cut of B's pub/sub connection, then B broadcasts 4 more: B's subscriber gets all 16 exactly once, in offset order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_redis_server_delivers_its_own_broadcasts_once() {
    let t = RedisPair::start("d146own", &[]);
    let received = own_and_others(&t.a, &t.b, &t.stream, &t.link());
    assert_each_once(&received);
    order::assert_all_in_offset_order("B's subscriber", &order::offsets(&received), 16);
}

/// regression-for: pubsub/nats_test.go#TestNATSReconnect
/// note: Deviation D-146: as `deviation_d146_redis_server_delivers_its_own_broadcasts_once`, with the NATS broker and pub/sub: B publishes what it stores on its pub/sub connection, which holds the publications made while it reconnects and sends them before B reads the history; B's subscriber gets all 16 exactly once, each server's in offset order. not_observable on Go: Go misses the messages published while the connection is down, which this case does not pin.
#[test]
fn deviation_d146_nats_server_delivers_its_own_broadcasts_once() {
    order::rust_only();
    let t = NatsPair::start();
    assert_each_once(&own_and_others(&t.a, &t.b, &t.stream, &t.link()));
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-146: as `deviation_d146_redis_server_delivers_its_own_broadcasts_once`, with the Postgres broker and pub/sub: B's notifications go out on its publishing connection while its LISTEN connection is down, so B reads its own messages back from the history; B's subscriber gets all 16 exactly once, each server's in offset order. not_observable on Go: AnyCable has no Postgres adapters (D-070, D-071).
#[test]
fn deviation_d146_postgres_server_delivers_its_own_broadcasts_once() {
    let t = PgPair::start();
    assert_each_once(&own_and_others(&t.a, &t.b, &t.stream, &t.link()));
}

/// The broadcasts a client keeps under `@cabby/web`'s rule: a message whose
/// offset is not above the highest one seen for the stream is a repeat.
fn kept_by_offset(received: &[Received]) -> (Vec<u64>, Vec<(u64, u64)>) {
    let (mut highest, mut kept, mut repeats) = (0, Vec::new(), Vec::new());
    for r in received {
        let n = r.data["n"].as_u64().unwrap_or_default();
        if r.offset > highest {
            highest = r.offset;
            kept.push(n);
        } else {
            repeats.push((r.offset, n));
        }
    }
    (kept, repeats)
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_Memory/Subscribe_+_History
/// note: Deviation D-146: while B's pub/sub connection is down and A broadcasts 5 messages, a client (extended protocol) connects to B and subscribes with history since a minute ago; another subscriber stays on B the whole time. The returning client gets the 6 messages from its history, then the 5 missed ones again as live messages once B catches up (same offsets, same data), then the next one; dropping a message whose offset is not above the highest seen, as `@cabby/web` does, leaves all 7 once, in order. The subscriber that stayed gets each once. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d146_a_client_back_during_a_catch_up_gets_repeats_it_can_drop_by_offset() {
    let t = RedisPair::start("d146back", &[]);
    let identifier = order::pubsub_identifier(&t.stream);
    let mut stayed = order::cable_subscriber(&t.b, &identifier);
    let mut broadcasts = t.broadcasts();
    broadcasts.send(1);
    order::receive_cable(&mut stayed, 1);
    let link = t.link();
    link.cut();
    broadcasts.send(5);

    let mut back = order::cable_client(&t.b);
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() - 60;
    back.send(&serde_json::json!({"command": "subscribe", "identifier": identifier, "history": {"since": since}}));
    let mut frames = Vec::new();
    loop {
        let m = back.receive_within(RECEIVE_DEADLINE).expect("history");
        if m["type"] == "confirm_history" {
            break;
        }
        if m.get("message").is_some() {
            frames.push(order::received(&m));
        }
    }
    assert_eq!(vec![1, 2, 3, 4, 5, 6], numbers(&frames), "the client's own history");

    std::thread::sleep(REFUSED_FOR);
    link.mend();
    t.resubscribed();
    broadcasts.send(1);
    frames.extend(receive_through(&mut back, broadcasts.n));
    let (kept, repeats) = kept_by_offset(&frames);
    assert_eq!((1..=7).collect::<Vec<u64>>(), kept, "kept by offset: {frames:?}");
    assert_eq!(vec![(2, 2), (3, 3), (4, 4), (5, 5), (6, 6)], repeats, "the missed messages again, as live ones");
    assert_eq!((2..=7).collect::<Vec<u64>>(), numbers(&receive_through(&mut stayed, broadcasts.n)));
}

/// How long B's link to NATS stalls: longer than NATS keeps a consumer that
/// has no pending pull (a pull waits 30 s, then the consumer is deleted
/// after 5 s without one).
const LONG_STALL: Duration = Duration::from_secs(45);

/// What a new extended-protocol client on `sut` gets when it subscribes to
/// `identifier` asking for the history of the last 2 minutes: the messages
/// and the history's answer (`confirm_history` or `reject_history`).
fn history_of_the_last_minutes(sut: &Sut, identifier: &str) -> (Vec<Received>, String) {
    let mut client = order::cable_client(sut);
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() - 120;
    client.send(&serde_json::json!({"command": "subscribe", "identifier": identifier, "history": {"since": since}}));
    let mut messages = Vec::new();
    loop {
        let m = client.receive_within(RECEIVE_DEADLINE).expect("the history's answer");
        match m["type"].as_str() {
            Some(answer @ ("confirm_history" | "reject_history")) => return (messages, answer.to_owned()),
            _ if m.get("message").is_some() => messages.push(order::received(&m)),
            _ => {}
        }
    }
}

/// regression-for: node/broker_integration_test.go#TestIntegrationHistory_NATS/Subscribe_+_History
/// note: Two servers with the NATS broker and NATS pub/sub; B's link to NATS stalls for 45 s (nothing forwarded, the connections stay open), longer than NATS keeps B's consumer of the stream without a pending pull. 3 messages are broadcast through A before the stall, 3 during it and 3 after it: B's subscriber gets all 9 through pub/sub, and the history B serves afterwards is complete once B has made its consumer again; until then B rejects history requests for the stream. not_observable on Go (D-152).
#[test]
fn nats_broker_history_is_complete_after_its_link_stalls() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: the case observes Cabby's history copy (D-152)");
    }
    let t = NatsPair::start();
    let identifier = order::pubsub_identifier(&t.stream);
    let mut live = order::cable_subscriber(&t.b, &identifier);
    let mut broadcasts = Broadcasts { a: &t.a, stream: t.stream.clone(), n: 0 };
    broadcasts.send(3);
    order::receive_cable(&mut live, 3);

    t.proxy.freeze();
    broadcasts.send(3);
    std::thread::sleep(LONG_STALL);
    t.proxy.thaw();
    broadcasts.send(3);
    assert_eq!((4..=9).collect::<Vec<u64>>(), numbers(&receive_through(&mut live, 9)), "B's subscriber, live");

    let deadline = std::time::Instant::now() + Duration::from_secs(40);
    let mut answers = Vec::new();
    let (messages, answer) = loop {
        let (messages, answer) = history_of_the_last_minutes(&t.b, &identifier);
        answers.push(answer.clone());
        if answer == "confirm_history" || std::time::Instant::now() >= deadline {
            break (messages, answer);
        }
        std::thread::sleep(Duration::from_millis(500));
    };
    assert_eq!("confirm_history", answer, "answers: {answers:?}");
    assert_eq!((1..=9).collect::<Vec<u64>>(), numbers(&messages), "B's history (answers: {answers:?})");
}
