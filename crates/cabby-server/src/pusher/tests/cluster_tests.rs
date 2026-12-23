//! D-250: two nodes, each with its WebSocket endpoint, REST API and webhook
//! receiver. The nodes share a store in memory, or a real Redis
//! (`CABBY_TEST_REDIS_URL`; skipped without).

use super::cluster::Cluster;
use super::cluster::tests::{Backend, Memory, TIMING};
use super::webhook_tests::Receiver;
use super::*;
use crate::broker::{RedisBroker, RedisBrokerConfig};
use crate::redis::RedisConfig;

const COUNTS: (&str, &str) = ("info", "subscription_count");
const ALL_COUNTS: (&str, &str) = ("info", "subscription_count,user_count");
const MEMBER: Option<&str> = Some(r#"{"user_id":42}"#);

impl App {
    /// The node, without webhooks, once it has joined the others.
    fn joined(self) -> Self {
        self.join();
        self
    }
}

/// A node with its own memory broker, whose channels are in `memory` once it
/// has joined.
fn memory_app(memory: &Arc<Memory>, name: &str) -> App {
    let cluster = Cluster::new(memory.store(name), TIMING);
    app_on(&ws::Config::new(), None, "", crate::node::Config::new(), 15, |loopback, node, config| {
        let clock = Arc::new(core_broker::SystemClock);
        let presenter = Some(node.weak_presenter());
        (Arc::new(core_broker::Memory::new(Some(loopback), presenter, config, clock)), Some(cluster))
    })
}

/// A node on the Redis of the tests, with the keys of `prefix`, that has not
/// joined the others yet.
fn redis_app(url: &str, prefix: &str) -> (App, Arc<RedisBroker>) {
    let mut redis = RedisConfig::new();
    redis.url = url.into();
    let options = RedisBrokerConfig { key_prefix: prefix.into(), timeout: 1 };
    let mut kept = None;
    let app = app_on(&ws::Config::new(), None, "", crate::node::Config::new(), 1, |loopback, node, config| {
        let presenter = Some(node.weak_presenter());
        let broker = Arc::new(RedisBroker::new(Some(loopback), presenter, config, &redis, &options, None).unwrap());
        let cluster = broker.pusher_cluster();
        assert!(Arc::ptr_eq(&cluster, &broker.pusher_cluster()));
        kept = Some(broker.clone());
        (broker, Some(cluster))
    });
    (app, kept.expect("a broker"))
}

fn redis_url() -> Option<String> {
    std::env::var("CABBY_TEST_REDIS_URL").ok().filter(|url| !url.is_empty())
}

fn unique_prefix() -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("cabby_test_{}_{nanos}", std::process::id())
}

fn get(app: &App, suffix: &str, params: &[(&str, &str)]) -> Value {
    let path = format!("/apps/my-test-id/channels{suffix}");
    let (status, body) = app.api("GET", &signed_target_with(&app.conf, "GET", &path, None, params), b"");
    assert_eq!(200, status, "{body}");
    serde_json::from_str(&body).unwrap()
}

fn post(app: &App, endpoint: &str, value: &Value) -> Value {
    let path = format!("/apps/my-test-id/{endpoint}");
    let body = serde_json::to_vec(value).unwrap();
    let (status, body) = app.api("POST", &signed_target(&app.conf, "POST", &path, Some(&body)), &body);
    assert_eq!(200, status, "{body}");
    serde_json::from_str(&body).unwrap()
}

fn unsubscribe(ws: &mut Client, channel: &str) {
    send(ws, &json!({"event":"pusher:unsubscribe","data":{"channel":channel}}).to_string());
}

fn wait_for_count(app: &App, channel: &str, count: u64) {
    let deadline = std::time::Instant::now() + IO_DEADLINE;
    loop {
        let got = get(app, &format!("/{channel}"), &[COUNTS]);
        if got["subscription_count"] == count {
            return assert_eq!(count > 0, got["occupied"]);
        }
        assert!(std::time::Instant::now() < deadline, "{channel}: {got}, want {count}");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// Subscribes on both nodes and reads every endpoint on each. `users` runs
/// before the users are read.
fn both_nodes_answer_for_all(a: &App, b: &App, users: impl FnOnce()) {
    let room = "presence-room";
    let (mut wa, aid) = a.connect();
    let (mut wb, bid) = b.connect();
    let (mut wc, cid) = b.connect();
    let subscribe = |app: &App, ws: &mut Client, sid: &str, channel: &str, member: Option<&str>| {
        assert!(app.subscribe(ws, sid, channel, member).contains("subscription_succeeded"));
    };
    subscribe(a, &mut wa, &aid, "orders", None);
    subscribe(b, &mut wb, &bid, "orders", None);
    subscribe(b, &mut wb, &bid, "only-b", None);
    subscribe(a, &mut wa, &aid, room, MEMBER);
    subscribe(b, &mut wb, &bid, room, MEMBER);
    subscribe(b, &mut wc, &cid, room, Some(r#"{"user_id":43}"#));
    users();
    for app in [a, b] {
        wait_for_count(app, room, 3);
        assert_eq!(json!({"channels":{"only-b":{},"orders":{},(room):{}}}), get(app, "", &[]));
        assert_eq!(
            json!({"channels":{"only-b":{"subscription_count":1},"orders":{"subscription_count":2}}}),
            get(app, "", &[("filter_by_prefix", "o"), COUNTS])
        );
        let counts = json!({"subscription_count":3,"user_count":2});
        assert_eq!(json!({"channels":{(room):counts}}), get(app, "", &[("filter_by_prefix", "presence-"), ALL_COUNTS]));
        assert_eq!(
            json!({"occupied":true,"subscription_count":3,"user_count":2}),
            get(app, "/presence-room", &[ALL_COUNTS])
        );
        assert_eq!(json!({"occupied":false,"subscription_count":0}), get(app, "/none", &[COUNTS]));
        let event = json!({"name":"e","data":"{}","channels":["orders",room],"info":ALL_COUNTS.1});
        assert_eq!(json!({"channels":{"orders":{"subscription_count":2},(room):counts}}), post(app, "events", &event));
        let batch = json!({"batch":[
            {"name":"e","data":"{}","channel":"only-b"},
            {"name":"e","data":"{}","channel":room,"info":"user_count"},
            {"name":"e","data":"{}","channel":"orders","info":"subscription_count"}
        ]});
        assert_eq!(json!({"batch":[{},{"user_count":2},{"subscription_count":2}]}), post(app, "batch_events", &batch));
    }
    unsubscribe(&mut wa, "orders");
    wait_for_count(b, "orders", 1);
    drop(wb);
    wait_for_count(a, "orders", 0);
    assert_eq!(json!({"channels":{(room):{"subscription_count":2}}}), get(a, "", &[COUNTS]));
}

#[test]
fn deviation_d250_channel_queries_cover_both_nodes() {
    let memory = Arc::<Memory>::default();
    let (a, b) = (memory_app(&memory, "a").joined(), memory_app(&memory, "b").joined());
    both_nodes_answer_for_all(&a, &b, || {
        memory.users.lock().unwrap().insert("presence-room".into(), 2);
    });
}

#[test]
fn deviation_d250_redis_channel_queries_cover_both_nodes() {
    let Some(url) = redis_url() else { return };
    let prefix = unique_prefix();
    let ((a, a_broker), (b, b_broker)) = (redis_app(&url, &prefix), redis_app(&url, &prefix));
    let (a, b) = (a.joined(), b.joined());
    both_nodes_answer_for_all(&a, &b, || a.wait_for_users("presence-room", &["42", "43"]));
    a_broker.shutdown().unwrap();
    b_broker.shutdown().unwrap();
}

/// While the shared counts can't be read, a query fails, and an event is
/// published without its counts, so that the publisher does not send it again.
#[test]
fn deviation_d250_failed_reads_do_not_undo_a_publication() {
    let memory = Arc::<Memory>::default();
    let app = memory_app(&memory, "a").joined();
    let (mut ws, sid) = app.connect();
    assert!(app.subscribe(&mut ws, &sid, "orders", None).contains("subscription_succeeded"));
    wait_for_count(&app, "orders", 1);
    memory.down.store(true, std::sync::atomic::Ordering::SeqCst);
    for path in ["/apps/my-test-id/channels", "/apps/my-test-id/channels/orders"] {
        assert_eq!(500, app.api("GET", &signed_target(&app.conf, "GET", path, None), b"").0);
    }
    let event = json!({"name":"sent","data":"{}","channel":"orders","info":COUNTS.1});
    assert_eq!(json!({"channels":{"orders":{}}}), post(&app, "events", &event));
    assert!(recv(&mut ws).contains("sent"));
    assert_eq!(json!({"batch":[{}]}), post(&app, "batch_events", &json!({"batch":[event]})));
    assert!(recv(&mut ws).contains("sent"));
}

/// What each event of a batch asks for is read, and no more: the users of a
/// presence channel only when its own event asks for them.
#[test]
fn deviation_d250_a_batch_reads_what_each_event_asks_for() {
    let memory = Arc::<Memory>::default();
    let app = memory_app(&memory, "a").joined();
    let rooms = ["presence-one", "presence-broken", "presence-two"];
    memory.users.lock().unwrap().extend(rooms.map(|room| (room.to_owned(), 7)));
    memory.broken.lock().unwrap().insert(rooms[1].into());
    let event = |channel: &str, info: &str| json!({"name":"e","data":"{}","channel":channel,"info":info});
    let batch = |events: &[Value]| post(&app, "batch_events", &json!({"batch":events}));

    let answer = batch(&[event("chat", "user_count"), event(rooms[0], ""), event(rooms[0], "subscription_count")]);
    assert_eq!(json!({"batch":[{},{},{"subscription_count":0}]}), answer);
    assert!(memory.users_read.lock().unwrap().is_empty());

    // One that can't be read leaves the others.
    let answer = batch(&[
        event("chat", "user_count,subscription_count"),
        event(rooms[1], ALL_COUNTS.1),
        event(rooms[2], "user_count"),
    ]);
    assert_eq!(json!({"batch":[{"subscription_count":0},{"subscription_count":0},{"user_count":7}]}), answer);
    assert_eq!(rooms[1..], *memory.users_read.lock().unwrap());
    let event = json!({"name":"e","data":"{}","channels":rooms,"info":"user_count"});
    let counts = json!({"channels":{(rooms[0]):{"user_count":7},(rooms[1]):{},(rooms[2]):{"user_count":7}}});
    assert_eq!(counts, post(&app, "events", &event));
}

fn occupancy(name: &str, channel: &str) -> Value {
    json!({"name":name,"channel":channel})
}

fn occupancy_and_client_events(conf: &mut Config) {
    conf.webhook_events = "channel_occupied,channel_vacated,client_event".into();
}

/// Of two nodes, one sends `channel_occupied` and one `channel_vacated`; a
/// client event is sent by the node its client is on.
fn one_node_reports_occupancy(a: &Receiver, b: &Receiver) {
    let (mut wa, aid) = a.app.connect();
    let (mut wb, bid) = b.app.connect();
    a.subscribe(&mut wa, &aid, "private-room");
    assert_eq!([occupancy("channel_occupied", "private-room")], *a.events(1));
    b.subscribe(&mut wb, &bid, "private-room");
    wait_for_count(&b.app, "private-room", 2);
    send(&mut wb, r#"{"event":"client-hi","channel":"private-room","data":"x"}"#);
    let client = json!({"name":"client_event","channel":"private-room","socket_id":bid,"event":"client-hi","data":"x"});
    assert_eq!([client], *b.events(1));
    unsubscribe(&mut wa, "private-room");
    wait_for_count(&b.app, "private-room", 1);
    unsubscribe(&mut wb, "private-room");
    assert_eq!([occupancy("channel_vacated", "private-room")], *b.events(1));
    // Nothing else was sent.
    a.finish(1, 0);
    b.finish(2, 0);
}

#[test]
fn deviation_d250_one_node_reports_occupancy() {
    let memory = Arc::<Memory>::default();
    let [a, b] = ["a", "b"].map(|name| Receiver::of(memory_app(&memory, name), occupancy_and_client_events));
    one_node_reports_occupancy(&a, &b);
}

#[test]
fn deviation_d250_redis_one_node_reports_occupancy() {
    let Some(url) = redis_url() else { return };
    let prefix = unique_prefix();
    let nodes = [redis_app(&url, &prefix), redis_app(&url, &prefix)];
    let [(a, a_broker), (b, b_broker)] =
        nodes.map(|(app, broker)| (Receiver::of(app, occupancy_and_client_events), broker));
    one_node_reports_occupancy(&a, &b);
    a_broker.shutdown().unwrap();
    b_broker.shutdown().unwrap();
}

/// A user on both nodes is added once and removed once, whichever node the
/// last connection was on, and also after that node stopped without a word.
#[test]
fn deviation_d250_redis_one_node_reports_members() {
    let Some(url) = redis_url() else { return };
    let prefix = unique_prefix();
    let nodes = [redis_app(&url, &prefix), redis_app(&url, &prefix)];
    let [(a, a_broker), (b, b_broker)] = nodes
        .map(|(app, broker)| (Receiver::of(app, |c| c.webhook_events = "member_added,member_removed".into()), broker));
    let room = "presence-room";
    let member = |name: &str| json!({"name":name,"channel":room,"user_id":"42"});
    let (mut wa, aid) = a.app.connect();
    let (mut wb, bid) = b.app.connect();
    a.subscribe(&mut wa, &aid, room);
    assert_eq!([member("member_added")], *a.events(1));
    b.subscribe(&mut wb, &bid, room);
    // A member that is not a Pusher client, on the same channel.
    a.app.node.broker().presence_add(room, "cable", "other", Value::Null).unwrap();
    b.app.wait_for_users(room, &["42", "other"]);
    a.app.node.broker().presence_remove(room, "cable").unwrap();
    wait_for_count(&a.app, room, 2);
    unsubscribe(&mut wa, room);
    wait_for_count(&a.app, room, 1);
    unsubscribe(&mut wb, room);
    assert_eq!([member("member_removed")], *b.events(1));

    // Added again on a, which stops without a word: b removes the user.
    let (mut wa, aid) = a.app.connect();
    a.subscribe(&mut wa, &aid, room);
    assert_eq!([member("member_added")], *a.events(1));
    a_broker.stop_without_a_word();
    assert_eq!([member("member_removed")], *b.events(1));
    b.app.wait_for_users(room, &[]);
    wait_for_count(&b.app, room, 0);
    a.finish(2, 0);
    b.finish(2, 0);
    b_broker.shutdown().unwrap();
}

/// Users who come and go faster than their announcements are acknowledged:
/// every join and leave is reported once, in order.
#[test]
fn deviation_d250_redis_rapid_members_are_all_reported() {
    const CYCLES: usize = 12;
    let Some(url) = redis_url() else { return };
    let prefix = unique_prefix();
    let (app, broker) = redis_app(&url, &prefix);
    let a = Receiver::of(app, |c| c.webhook_events = "member_added,member_removed".into());
    let rooms: Vec<_> = (0..16).map(|i| format!("presence-{i:02}")).collect();
    let (mut ws, sid) = a.app.connect();
    for _ in 0..CYCLES {
        for room in &rooms {
            assert!(a.app.subscribe(&mut ws, &sid, room, MEMBER).contains("subscription_succeeded"));
        }
        for room in &rooms {
            unsubscribe(&mut ws, room);
        }
    }
    let mut changes: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut left = rooms.len() * CYCLES * 2;
    while left > 0 {
        for event in a.batch() {
            assert_eq!("42", event["user_id"]);
            let text = |name: &str| event[name].as_str().unwrap().to_owned();
            changes.entry(text("channel")).or_default().push(text("name"));
            left -= 1;
        }
    }
    let expected = ["member_added", "member_removed"].repeat(CYCLES);
    assert_eq!(rooms, changes.keys().cloned().collect::<Vec<_>>());
    assert!(changes.values().all(|names| *names == expected), "{changes:?}");
    broker.shutdown().unwrap();
    assert!(a.app.metrics.counter("pusher_webhook_dropped_total").is_none_or(|dropped| dropped.value() == 0));
}

/// A broker's shutdown takes the node's counts back before it closes the
/// connection, and the webhook worker, which ends later, still sends them.
#[test]
fn deviation_d250_redis_shutdown_takes_the_counts_back() {
    let Some(url) = redis_url() else { return };
    let prefix = unique_prefix();
    let nodes = [redis_app(&url, &prefix), redis_app(&url, &prefix)];
    let [(a, a_broker), (b, b_broker)] = nodes.map(|(app, broker)| (Receiver::of(app, |_| {}), broker));
    let (mut wa, aid) = a.app.connect();
    let (mut wb, bid) = b.app.connect();
    a.subscribe(&mut wa, &aid, "both");
    a.subscribe(&mut wa, &aid, "only-a");
    assert_eq!(["both", "only-a"].map(|channel| occupancy("channel_occupied", channel)), *a.events(2));
    b.subscribe(&mut wb, &bid, "both");
    wait_for_count(&b.app, "both", 2);
    a_broker.shutdown().unwrap();
    assert_eq!(json!({"channels":{"both":{"subscription_count":1}}}), get(&b.app, "", &[COUNTS]));
    assert_eq!([occupancy("channel_vacated", "only-a")], *a.events(1));
    b_broker.shutdown().unwrap();
    assert_eq!([occupancy("channel_vacated", "both")], *b.events(1));
}

#[test]
fn deviation_d250_d251_clustered_queries_and_webhooks_exclude_signed_in_user_streams() {
    let memory = Arc::new(Memory::default());
    let a = Receiver::of(memory_app(&memory, "a"), |c| c.webhook_events = "channel_occupied,channel_vacated".into());
    let b = Receiver::of(memory_app(&memory, "b"), |c| c.webhook_events = "channel_occupied,channel_vacated".into());
    a.app.link(&b.app);

    let (mut wa, aid) = a.app.signed_in(r#"{"id":"42"}"#);
    assert!(a.app.subscribe(&mut wa, &aid, "#server-to-user-42", None).contains("subscription_succeeded"));

    let (mut wb, bid) = b.app.connect();
    b.subscribe(&mut wb, &bid, "orders");
    wait_for_count(&a.app, "orders", 1);

    assert_eq!(json!({"channels":{"orders":{"subscription_count":1}}}), get(&a.app, "", &[COUNTS]));
    assert_eq!(json!({"channels":{"orders":{"subscription_count":1}}}), get(&b.app, "", &[COUNTS]));
    let encoded_user_channel = "/apps/my-test-id/channels/%23server-to-user-42";
    let decoded_user_channel = "/apps/my-test-id/channels/#server-to-user-42";
    let target = signed_target_with(&a.app.conf, "GET", decoded_user_channel, None, &[COUNTS]).replacen(
        decoded_user_channel,
        encoded_user_channel,
        1,
    );
    let (status, body) = a.app.api("GET", &target, b"");
    assert_eq!(200, status, "{body}");
    assert_eq!(json!({"occupied":false,"subscription_count":0}), serde_json::from_str::<Value>(&body).unwrap());
    let internal_stream = super::users::stream("42");
    assert_eq!(
        json!({"occupied":false,"subscription_count":0}),
        get(&a.app, &format!("/{internal_stream}"), &[COUNTS])
    );

    // Only `orders` produces an occupancy webhook; the signed-in user's stream never appears.
    assert_eq!([occupancy("channel_occupied", "orders")], *b.events(1));
    unsubscribe(&mut wb, "orders");
    wait_for_count(&a.app, "orders", 0);
    assert_eq!([occupancy("channel_vacated", "orders")], *b.events(1));
    drop(wa);
    drop(wb);
    a.finish(0, 0);
    b.finish(2, 0);
}

#[test]
fn deviation_d250_d252_clustered_webhooks_coexist_with_cache_miss() {
    let memory = Arc::new(Memory::default());
    let cluster = Cluster::new(memory.store("a"), TIMING);
    let app = app_on_configured(
        &ws::Config::new(),
        None,
        crate::node::Config::new(),
        15,
        |conf| conf.cache_channels = true,
        |loopback, node, config| {
            let clock = Arc::new(core_broker::SystemClock);
            let presenter = Some(node.weak_presenter());
            (Arc::new(core_broker::Memory::new(Some(loopback), presenter, config, clock)), Some(cluster))
        },
    );
    let r = Receiver::of(app, |c| c.webhook_events = "channel_occupied,channel_vacated,cache_miss".into());

    let (mut ws, sid) = r.app.connect();
    r.subscribe(&mut ws, &sid, "cache-orders");
    assert_eq!(cache_tests::miss("cache-orders"), recv(&mut ws));

    let mut seen: Vec<Value> = r.events(2);
    seen.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
    assert_eq!(
        vec![json!({"name":"cache_miss","channel":"cache-orders"}), occupancy("channel_occupied", "cache-orders")],
        seen
    );

    unsubscribe(&mut ws, "cache-orders");
    assert_eq!([occupancy("channel_vacated", "cache-orders")], *r.events(1));
    drop(ws);
    r.finish(3, 0);
}
