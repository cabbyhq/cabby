//! Deviation D-143: presence shared by every server of a cluster through the
//! Redis broker (`--broker=redis`, a Cabby addition, D-069), seen with Action
//! Cable's extended protocol (`join`, `leave`, `presence`). Servers on one
//! Redis keep one member list per stream: a member is listed by every server,
//! a user with sockets on two servers is announced once and leaves once, and
//! the members of a server that is killed leave after the presence TTL,
//! announced once. AnyCable rejects `--broker=redis`, so the Go arm is not
//! observable.
//!
//! Ordering: a client's commands are handled in order, so the reply to its
//! `presence` command comes after its `join` or `leave` was handled; a
//! broadcast sent after that (a marker) reaches every subscriber after the
//! presence events the join or leave published. Expiry runs on the Redis
//! clock: the tests poll the broker's keys (bounded) instead of sleeping.

use std::time::{Duration, Instant};

use cabby_core::protos;
use cabby_testkit::cable_client::{CableClient, Options};
use cabby_testkit::fake_rpc::{FakeRpc, Method, Reply};
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services::{self, RedisScope};
use cabby_testkit::sqlite_broker::{self as ext, DEADLINE, EXT_PROTOCOL};
use cabby_testkit::sut::Sut;
use serde_json::{Value, json};

/// Presence TTL of the servers under test: touches every second.
const PRESENCE_TTL: &str = "--presence_ttl=2";
/// The longest a test waits for an expiry (TTL, expiry pass, a lease left by
/// a killed server).
const EXPIRY_DEADLINE: Duration = Duration::from_secs(20);

fn start(scope: &RedisScope) -> Sut {
    rb::start(scope, &["--public", "--norpc", PRESENCE_TTL, "--redis_broker_timeout=1"])
}

/// An extended-protocol client and its session ID.
fn connect(sut: &Sut) -> (CableClient, String) {
    let opts = Options { ignore: vec!["ping".into()], protocol: EXT_PROTOCOL.into(), ..Options::default() };
    let mut client = CableClient::connect(&format!("ws://{}/cable", sut.addr()), opts).expect("connect");
    let welcome = client.receive_within(DEADLINE).expect("welcome");
    assert_eq!(Some("welcome"), welcome["type"].as_str(), "{welcome}");
    let sid = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
    (client, sid)
}

fn join(client: &mut CableClient, id: &str, user: &str, name: &str) {
    client.send(&json!({"command": "join", "identifier": id, "presence": {"id": user, "info": {"name": name}}}));
}

fn joined(id: &str, user: &str, name: &str) -> Value {
    json!({"type": "presence", "identifier": id, "message": {"type": "join", "id": user, "info": {"name": name}}})
}

fn left(id: &str, user: &str) -> Value {
    json!({"type": "presence", "identifier": id, "message": {"type": "leave", "id": user}})
}

/// The next presence event (join or leave) the client receives.
fn next_event(client: &mut CableClient, deadline: Duration) -> Value {
    let until = Instant::now() + deadline;
    loop {
        let m = client.receive_within(until.saturating_duration_since(Instant::now())).expect("a presence event");
        if m["type"] == "presence" && m["message"]["type"] != "info" {
            return m;
        }
    }
}

/// The presence events the client receives before the broadcast `marker`.
fn events_before(client: &mut CableClient, marker: &str) -> Vec<Value> {
    let until = Instant::now() + DEADLINE;
    let mut events = Vec::new();
    loop {
        let m = client.receive_within(until.saturating_duration_since(Instant::now())).expect("the marker");
        if m["message"] == marker {
            return events;
        }
        if m["type"] == "presence" {
            events.push(m);
        }
    }
}

/// The members the client's server lists (the `presence` command), sorted
/// as `(id, name)`; presence events received meanwhile are returned too.
fn members(client: &mut CableClient, id: &str) -> (Vec<(String, String)>, Vec<Value>) {
    client.send(&json!({"command": "presence", "identifier": id}));
    let until = Instant::now() + DEADLINE;
    let mut events = Vec::new();
    loop {
        let m = client.receive_within(until.saturating_duration_since(Instant::now())).expect("presence reply");
        if m["type"] != "presence" {
            continue;
        }
        if m["message"]["type"] == "error" {
            // The broker failed (a fault being injected): ask again.
            assert!(Instant::now() < until, "presence keeps failing: {m}");
            std::thread::sleep(Duration::from_millis(200));
            client.send(&json!({"command": "presence", "identifier": id}));
            continue;
        }
        if m["message"]["type"] != "info" {
            events.push(m);
            continue;
        }
        // No records when nobody is there.
        let mut list: Vec<(String, String)> = m["message"]["records"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .map(|r| (r["id"].as_str().unwrap_or("").to_owned(), r["info"]["name"].as_str().unwrap_or("").to_owned()))
            .collect();
        list.sort();
        assert_eq!(Some(list.len() as u64), m["message"]["total"].as_u64(), "{m}");
        return (list, events);
    }
}

fn member(id: &str, name: &str) -> (String, String) {
    (id.to_owned(), name.to_owned())
}

/// Whether the broker still holds `sid`'s presence in `stream`.
fn holds_session(scope: &RedisScope, stream: &str, sid: &str) -> bool {
    let sid = sid.rsplit_once("--").map_or(sid, |(id, _)| id);
    let key = format!("{}:{{s:{stream}}}:psids", scope.prefix);
    scope.command(&["HEXISTS", &key, sid]).ok().and_then(|r| r.as_int()) == Some(1)
}

fn wait_session_gone(scope: &RedisScope, stream: &str, sid: &str) {
    services::wait_until("the session's presence expires", EXPIRY_DEADLINE, || {
        (!holds_session(scope, stream, sid)).then_some(())
    })
    .unwrap_or_else(|e| panic!("{e:#}"));
}

/// regression-for: broker/memory_test.go#TestMemory_Presence
/// regression-for: etc/anyt/presence_tests/subscribe_test.rb#Presence/Join channel with explicit presence data and track duplicate sessions
/// note: Deviation D-143: two cabby processes with --broker=redis on one Redis keep one member list per stream: alice joins on server one, bob on server two; every subscriber on both servers gets each join once, and the `presence` command lists both members on both servers.
/// note: A second socket of alice on server two joins without a join event for anyone (the list keeps 2 members, with the latest info); when it leaves (`leave`), and when a third socket of hers closes and its presence expires after the TTL (2 s), nobody gets a leave; when her last socket leaves, every subscriber on both servers gets one leave and both servers list bob only.
/// note: ordering: a `presence` reply marks the client's earlier join or leave as handled; a broadcast after it is a marker every subscriber receives after the presence events published before. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_action_cable_presence_is_one_list_across_servers() {
    rb::rust_only();
    let scope = services::redis().scope("d143ac");
    let one = start(&scope);
    let two = start(&scope);
    let stream = scope.name("room");

    let (mut alice, _) = connect(&one);
    let id = ext::subscribe(&mut alice, &stream);
    let (mut bob, _) = connect(&two);
    ext::subscribe(&mut bob, &stream);
    scope.wait_numsub(&stream, 2, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));

    join(&mut alice, &id, "alice", "Alice");
    assert_eq!(joined(&id, "alice", "Alice"), next_event(&mut alice, DEADLINE));
    assert_eq!(joined(&id, "alice", "Alice"), next_event(&mut bob, DEADLINE));
    join(&mut bob, &id, "bob", "Bob");
    assert_eq!(joined(&id, "bob", "Bob"), next_event(&mut bob, DEADLINE));
    assert_eq!(joined(&id, "bob", "Bob"), next_event(&mut alice, DEADLINE));
    let both = vec![member("alice", "Alice"), member("bob", "Bob")];
    assert_eq!((both.clone(), vec![]), members(&mut alice, &id), "server one lists bob (server two)");
    assert_eq!((both, vec![]), members(&mut bob, &id), "server two lists alice (server one)");

    // A second socket of alice, on server two: no join event for anyone.
    let (mut alice2, _) = connect(&two);
    ext::subscribe(&mut alice2, &stream);
    join(&mut alice2, &id, "alice", "Alice 2");
    let (list, events) = members(&mut alice2, &id);
    assert_eq!(vec![member("alice", "Alice 2"), member("bob", "Bob")], list, "one alice, the latest info");
    assert_eq!(Vec::<Value>::new(), events);
    ext::broadcast(&one, &stream, "m1");
    for client in [&mut alice, &mut bob, &mut alice2] {
        assert_eq!(Vec::<Value>::new(), events_before(client, "m1"), "no second join");
    }

    // That socket leaves: alice is still there, nobody gets a leave.
    alice2.send(&json!({"command": "leave", "identifier": id}));
    let (list, events) = members(&mut alice2, &id);
    assert_eq!((2, Vec::<Value>::new()), (list.len(), events));
    // A third socket of hers joins and closes: its presence expires, she stays.
    let (mut alice3, sid3) = connect(&one);
    ext::subscribe(&mut alice3, &stream);
    join(&mut alice3, &id, "alice", "Alice 3");
    let (list, events) = members(&mut alice3, &id);
    assert_eq!((2, Vec::<Value>::new()), (list.len(), events));
    assert!(holds_session(&scope, &stream, &sid3));
    alice3.close(true);
    wait_session_gone(&scope, &stream, &sid3);
    ext::broadcast(&two, &stream, "m2");
    for client in [&mut alice, &mut bob, &mut alice2] {
        assert_eq!(Vec::<Value>::new(), events_before(client, "m2"), "no early leave");
    }
    assert_eq!((2, Vec::<Value>::new()), {
        let (list, events) = members(&mut bob, &id);
        (list.len(), events)
    });

    // Her last socket leaves: one leave, on both servers.
    alice.send(&json!({"command": "leave", "identifier": id}));
    // Her own leave may come before the reply.
    let (list, mut alice_events) = members(&mut alice, &id);
    assert_eq!(vec![member("bob", "Bob")], list, "only bob is left");
    ext::broadcast(&two, &stream, "m3");
    alice_events.extend(events_before(&mut alice, "m3"));
    assert_eq!(vec![left(&id, "alice")], alice_events, "one leave");
    for client in [&mut bob, &mut alice2] {
        assert_eq!(vec![left(&id, "alice")], events_before(client, "m3"), "one leave");
    }
    assert_eq!((vec![member("bob", "Bob")], vec![]), members(&mut bob, &id));
}

/// regression-for: broker/memory_test.go#TestMemory_expirePresence
/// regression-for: etc/anyt/presence_tests/subscribe_test.rb#Presence/Join channel on subscribe with implicit identification and leave on disconnect
/// note: Deviation D-143: three cabby processes with --broker=redis on one Redis and a 2 s presence TTL; dora joins on server one, bob on server two, cleo on server three. Server one is killed (SIGKILL, no shutdown): after the TTL dora's presence expires and the subscribers on both surviving servers get one leave each, although both servers run expiry passes on the same Redis; bob and cleo, whose sessions are still touched, stay listed and get no leave.
/// note: ordering: the broker's keys are polled (bounded) until dora's session is gone, then a broadcast marks that no second leave followed. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_action_cable_members_of_a_killed_server_leave_once() {
    rb::rust_only();
    let scope = services::redis().scope("d143kill");
    let mut one = start(&scope);
    let two = start(&scope);
    let three = start(&scope);
    let stream = scope.name("room");

    let (mut dora, dora_sid) = connect(&one);
    let id = ext::subscribe(&mut dora, &stream);
    let (mut bob, _) = connect(&two);
    ext::subscribe(&mut bob, &stream);
    let (mut cleo, _) = connect(&three);
    ext::subscribe(&mut cleo, &stream);
    scope.wait_numsub(&stream, 3, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));

    for (client, user, name) in [(&mut dora, "dora", "Dora"), (&mut bob, "bob", "Bob"), (&mut cleo, "cleo", "Cleo")] {
        join(client, &id, user, name);
        members(client, &id);
    }
    assert_eq!(vec![member("bob", "Bob"), member("cleo", "Cleo"), member("dora", "Dora")], members(&mut cleo, &id).0);
    ext::broadcast(&two, &stream, "joined");
    for client in [&mut bob, &mut cleo] {
        let events = events_before(client, "joined");
        assert!(events.iter().all(|e| e["message"]["type"] == "join"), "{events:?}");
    }

    ext::kill_hard(&mut one);
    drop(dora);

    // The leave comes once the TTL has passed, on both survivors.
    assert_eq!(left(&id, "dora"), next_event(&mut bob, EXPIRY_DEADLINE));
    assert_eq!(left(&id, "dora"), next_event(&mut cleo, EXPIRY_DEADLINE));
    wait_session_gone(&scope, &stream, &dora_sid);
    ext::broadcast(&three, &stream, "after");
    for client in [&mut bob, &mut cleo] {
        assert_eq!(Vec::<Value>::new(), events_before(client, "after"), "one leave, no leave for bob or cleo");
    }
    assert_eq!(vec![member("bob", "Bob"), member("cleo", "Cleo")], members(&mut bob, &id).0);
}

/// The presence events a client receives within `d` (bounded wait).
fn events_within(client: &mut CableClient, d: Duration) -> Vec<Value> {
    let until = Instant::now() + d;
    let mut events = Vec::new();
    while let Ok(m) = client.receive_within(until.saturating_duration_since(Instant::now())) {
        if m["type"] == "presence" && m["message"]["type"] != "info" {
            events.push(m);
        }
    }
    events
}

/// The members from replaying the `events` of the stream `id`.
fn replay_of(events: &[Value], id: &str) -> Vec<String> {
    replay(events.iter().filter(|e| e["identifier"] == id))
}

/// The members from replaying `events` (joins add, leaves remove).
fn replay<'a>(events: impl IntoIterator<Item = &'a Value>) -> Vec<String> {
    let mut members = std::collections::BTreeSet::new();
    for e in events {
        let id = e["message"]["id"].as_str().unwrap_or_default().to_owned();
        if e["message"]["type"] == "leave" {
            members.remove(&id);
        } else {
            members.insert(id);
        }
    }
    members.into_iter().collect()
}

/// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
/// regression-for: etc/anyt/presence_tests/subscribe_test.rb#Presence/Join channel on subscribe with implicit identification and leave on disconnect
/// note: Deviation D-143: an Action Cable client (extended protocol) that joined presence on server one reconnects to server two and restores its session (X-ANYCABLE-RESTORE-SID): its presence moves to the restored session, so a subscriber sees no leave and no join over two TTLs (3 s each), both servers list it, the previous session's entry is gone at once, and a later `leave` of the restored session is announced.
/// note: inherent window: 7 s of listening after the restore (two TTLs and a pass). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_a_restored_session_keeps_its_presence_across_servers() {
    rb::rust_only();
    let scope = services::redis().scope("d143rs");
    let fake = ext::session_app();
    let rpc = format!("--rpc_host={}", fake.http_url());
    let extra =
        [rpc.as_str(), "--public_streams", "--disconnect_mode=never", "--presence_ttl=3", "--redis_broker_timeout=1"];
    let one = rb::start(&scope, &extra);
    let two = rb::start(&scope, &extra);
    let stream = scope.name("room");

    let (mut watcher, _) = ext::connect(&two, None);
    let id = ext::subscribe(&mut watcher, &stream);
    let (mut alice, welcome) = ext::connect(&one, None);
    let old_sid = welcome["sid"].as_str().expect("sid").to_owned();
    ext::subscribe(&mut alice, &stream);
    scope.wait_numsub(&stream, 2, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    join(&mut alice, &id, "alice", "Alice");
    assert_eq!(joined(&id, "alice", "Alice"), next_event(&mut watcher, DEADLINE));
    alice.close(true);
    rb::await_session_cached(&scope, &old_sid);

    let (mut restored, welcome) = ext::connect(&two, Some(&old_sid));
    assert_eq!(Some(true), welcome["restored"].as_bool(), "{welcome}");
    let new_sid = welcome["sid"].as_str().expect("sid").to_owned();
    assert!(!holds_session(&scope, &stream, &old_sid), "the previous session's entry moved");
    assert!(holds_session(&scope, &stream, &new_sid), "to the restored session");
    assert_eq!(Vec::<Value>::new(), events_within(&mut watcher, Duration::from_secs(7)), "no leave, no join");
    assert_eq!(vec![member("alice", "Alice")], members(&mut watcher, &id).0);
    assert!(holds_session(&scope, &stream, &new_sid));

    restored.send(&json!({"command": "leave", "identifier": id}));
    assert_eq!(left(&id, "alice"), next_event(&mut watcher, DEADLINE));
}

/// The arguments of a server on a Redis topology (not the shared Redis).
fn topology_server(redis: &[String], prefix: &str) -> Sut {
    let mut args = vec![
        "--broadcast_adapter=http".to_owned(),
        "--broker=redis".to_owned(),
        format!("--redis_broker_key_prefix={prefix}"),
        "--public".to_owned(),
        "--norpc".to_owned(),
        "--presence_ttl=3".to_owned(),
        "--redis_broker_timeout=1".to_owned(),
    ];
    args.extend(redis.iter().cloned());
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    Sut::try_start(&args, &[]).unwrap_or_else(|e| panic!("{e:#}"))
}

/// What [`wait_listed`] waits for besides both servers' lists.
#[derive(Clone, Copy, PartialEq)]
enum Until {
    /// The lists alone.
    Listed,
    /// The announcements each client received in the stream replay to the
    /// lists too: a restart or a failover must not overtake one on its way.
    Announced,
}

/// Waits (bounded) until both clients' servers list `expected` in the stream
/// (and, per `until`, the announcements replay to it).
fn wait_listed(
    clients: &mut [&mut CableClient],
    id: &str,
    expected: &[&str],
    events: &mut [Vec<Value>],
    until: Until,
    within: Duration,
) {
    let deadline = Instant::now() + within;
    loop {
        let mut all = true;
        for (c, ev) in clients.iter_mut().zip(events.iter_mut()) {
            let (list, seen) = members(c, id);
            ev.extend(seen);
            all &= list.iter().map(|(i, _)| i.as_str()).collect::<Vec<_>>() == expected;
            all &= until == Until::Listed || replay_of(ev, id) == expected;
        }
        if all {
            return;
        }
        assert!(Instant::now() < deadline, "not {expected:?} within {within:?}; announcements: {events:?}");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// regression-for: broker/memory_test.go#TestMemory_Presence
/// note: Deviation D-143: two servers on a Redis Sentinel group (a master, a replica, one Sentinel, in a container `cabby-presence-*`) keep one list (each client has received both joins); the master is stopped and the Sentinel promotes the replica: within 30 s both servers list both members again, a leave after the failover (once both servers listen to the stream on the new master) reaches the other server, and the announcements each client received, replayed, give the list.
/// note: about 20 s with the container's start. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_presence_survives_a_sentinel_failover() {
    rb::rust_only();
    let t = cabby_testkit::redis_topology::Topology::sentinel("sentinel").unwrap_or_else(|e| panic!("{e:#}"));
    let redis = [
        format!("--redis_sentinels={}", t.sentinels()),
        format!("--redis_url=redis://{}", cabby_testkit::redis_topology::MASTER_NAME),
    ];
    let prefix = services::unique("d143s");
    let (one, two) = (topology_server(&redis, &prefix), topology_server(&redis, &prefix));
    let stream = format!("{prefix}-room");
    let (mut alice, _) = connect(&one);
    let id = ext::subscribe(&mut alice, &stream);
    let (mut bob, _) = connect(&two);
    ext::subscribe(&mut bob, &stream);
    // A server confirms a subscription at once while its pub/sub is still
    // connecting: both listen to the stream before the joins are announced.
    let first_master = t.master_port().expect("the master");
    t.wait_subscribers(&[first_master], &stream, 2).unwrap_or_else(|e| panic!("{e:#}"));
    let mut events = vec![Vec::new(), Vec::new()];
    join(&mut alice, &id, "alice", "Alice");
    join(&mut bob, &id, "bob", "Bob");
    wait_listed(
        &mut [&mut alice, &mut bob],
        &id,
        &["alice", "bob"],
        &mut events,
        Until::Announced,
        Duration::from_secs(10),
    );

    let master = t.fail_over().unwrap_or_else(|e| panic!("{e:#}"));
    wait_listed(
        &mut [&mut alice, &mut bob],
        &id,
        &["alice", "bob"],
        &mut events,
        Until::Listed,
        Duration::from_secs(30),
    );
    for (c, ev) in [&mut alice, &mut bob].into_iter().zip(events.iter_mut()) {
        ev.extend(events_within(c, Duration::from_secs(1)));
    }
    for ev in &events {
        assert_eq!(vec!["alice", "bob"], replay(ev), "{ev:?}");
    }
    // The leave reaches server two over its pub/sub, which reconnects on its
    // own schedule: both servers listen to the stream on the new master first.
    t.wait_subscribers(&[master], &stream, 2).unwrap_or_else(|e| panic!("{e:#}"));
    alice.send(&json!({"command": "leave", "identifier": id}));
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let e = next_event(&mut bob, until.saturating_duration_since(Instant::now()));
        if e == left(&id, "alice") {
            break;
        }
    }
}

/// regression-for: broker/memory_test.go#TestMemory_Presence
/// note: Deviation D-143: two servers on a Redis Cluster of three masters (a container `cabby-presence-*`), with two streams whose keys are on two different masters and the presence index on the third: both servers list both members in both streams, and each client has received both joins; the master of the first stream is restarted without its data: within 30 s both servers list both members there again (the sessions' touches add them back), the other stream is unchanged, and the announcements each client received, replayed, give the lists.
/// note: about 20 s with the container's start. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_presence_on_a_three_master_cluster_with_a_restart() {
    rb::rust_only();
    let t = cabby_testkit::redis_topology::Topology::cluster("cluster").unwrap_or_else(|e| panic!("{e:#}"));
    let prefix = services::unique("d143c");
    let index = t.master_of(&format!("{prefix}:{{presence}}:due")).expect("index master");
    let mut streams: Vec<(String, u16)> = Vec::new();
    for i in 0..200 {
        let s = format!("{prefix}-room{i}");
        let m = t.master_of(&format!("{prefix}:{{s:{s}}}:pinfo")).expect("master");
        if m != index && streams.iter().all(|(_, o)| *o != m) {
            streams.push((s, m));
        }
        if streams.len() == 2 {
            break;
        }
    }
    assert_eq!(2, streams.len(), "streams on two masters other than the index's");
    let redis = [format!("--redis_url={}", t.cluster_url())];
    let (one, two) = (topology_server(&redis, &prefix), topology_server(&redis, &prefix));
    let (mut alice, _) = connect(&one);
    let (mut bob, _) = connect(&two);
    let ids: Vec<String> = streams
        .iter()
        .map(|(s, _)| {
            let id = ext::subscribe(&mut alice, s);
            ext::subscribe(&mut bob, s);
            id
        })
        .collect();
    // As in the Sentinel case: both servers listen to both streams (on any
    // master) before the joins are announced.
    for (s, _) in &streams {
        t.wait_subscribers(&t.ports, s, 2).unwrap_or_else(|e| panic!("{e:#}"));
    }
    let mut events = vec![Vec::new(), Vec::new()];
    for id in &ids {
        join(&mut alice, id, "alice", "Alice");
        join(&mut bob, id, "bob", "Bob");
    }
    for id in &ids {
        wait_listed(
            &mut [&mut alice, &mut bob],
            id,
            &["alice", "bob"],
            &mut events,
            Until::Announced,
            Duration::from_secs(10),
        );
    }

    t.restart(streams[0].1).unwrap_or_else(|e| panic!("{e:#}"));
    for id in &ids {
        wait_listed(
            &mut [&mut alice, &mut bob],
            id,
            &["alice", "bob"],
            &mut events,
            Until::Listed,
            Duration::from_secs(30),
        );
    }
    for (c, ev) in [&mut alice, &mut bob].into_iter().zip(events.iter_mut()) {
        ev.extend(events_within(c, Duration::from_secs(1)));
    }
    for (ev, who) in events.iter().zip(["alice", "bob"]) {
        for id in &ids {
            assert_eq!(vec!["alice", "bob"], replay_of(ev, id), "{who}'s view of {id}: {ev:?}");
        }
    }
}

/// A server on the scope's Redis through `proxy`.
fn proxied(scope: &RedisScope, proxy: &cabby_testkit::fault_proxy::FaultProxy) -> Sut {
    let redis = [format!("--redis_url={}", scope.url_via(proxy.addr()))];
    topology_server(&redis, &scope.prefix)
}

/// regression-for: broker/memory_test.go#TestMemory_Presence
/// regression-for: broker/memory_test.go#TestMemory_expirePresence
/// note: Deviation D-143: the model check of `broker::redis_presence_model` with real servers: two cabby processes (each through a fault proxy to the shared Redis) and random steps with fixed seeds: clients join (some with the reply of their join lost), a second socket of a member on the other server, leaves, closed sockets (their presence expires after the 3 s TTL), server two killed (SIGKILL) and started again. After each step (bounded polls) both servers list the model's members, and the announcements a client on server one received since the start, replayed, give them; no member with an open socket is announced as leaving. CABBY_PRESENCE_MODEL_SEEDS and CABBY_PRESENCE_MODEL_STEPS run it longer.
/// note: not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_random_steps_on_two_servers_agree_with_the_model() {
    rb::rust_only();
    let env = |n: &str, d: u64| std::env::var(n).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
    let (seeds, steps) = (env("CABBY_PRESENCE_MODEL_SEEDS", 1), env("CABBY_PRESENCE_MODEL_STEPS", 8));
    for seed in 1..=seeds {
        model_run(seed, steps);
    }
}

fn model_run(seed: u64, steps: u64) {
    use cabby_testkit::fault_proxy::FaultProxy;
    let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut below = |n: u64| {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        (rng.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n.max(1)
    };
    let scope = services::redis().scope("d143m");
    let proxies = [FaultProxy::start(services::redis().addr()), FaultProxy::start(services::redis().addr())];
    let mut servers = [proxied(&scope, &proxies[0]), proxied(&scope, &proxies[1])];
    let stream = scope.name("room");
    let (mut w0, _) = connect(&servers[0]);
    let id = ext::subscribe(&mut w0, &stream);
    let (mut w1, _) = connect(&servers[1]);
    ext::subscribe(&mut w1, &stream);
    scope.wait_numsub(&stream, 2, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    // (client, server, user)
    let mut sockets: Vec<(CableClient, usize, String)> = Vec::new();
    let mut seen: Vec<Value> = Vec::new();
    let mut trace = Vec::new();
    for n in 0..steps {
        let mut allowed: Vec<String> = Vec::new();
        let what = match below(6) {
            0..=1 => {
                let (s, user) = (below(2) as usize, format!("u{}", below(4)));
                let (mut c, sid) = connect(&servers[s]);
                ext::subscribe(&mut c, &stream);
                let lost = below(3) == 0;
                if lost {
                    proxies[s].cut_after(sid.rsplit_once("--").unwrap().0.as_bytes());
                }
                join(&mut c, &id, &user, &user);
                sockets.push((c, s, user.clone()));
                format!("{user} joins on server {s}{}", if lost { " (reply lost)" } else { "" })
            }
            2 if !sockets.is_empty() => {
                let user = sockets[below(sockets.len() as u64) as usize].2.clone();
                let s = below(2) as usize;
                let (mut c, _) = connect(&servers[s]);
                ext::subscribe(&mut c, &stream);
                join(&mut c, &id, &user, &user);
                sockets.push((c, s, user.clone()));
                format!("another socket of {user} on server {s}")
            }
            3 if !sockets.is_empty() => {
                let (mut c, s, user) = sockets.swap_remove(below(sockets.len() as u64) as usize);
                c.send(&json!({"command": "leave", "identifier": id}));
                members(&mut c, &id);
                format!("a socket of {user} on server {s} leaves")
            }
            4 if !sockets.is_empty() => {
                let (c, s, user) = sockets.swap_remove(below(sockets.len() as u64) as usize);
                c.close(true);
                format!("a socket of {user} on server {s} closes")
            }
            5 => {
                allowed = sockets.iter().filter(|m| m.1 == 1).map(|m| m.2.clone()).collect();
                ext::kill_hard(&mut servers[1]);
                sockets.retain(|m| m.1 != 1);
                servers[1] = proxied(&scope, &proxies[1]);
                let (c, _) = connect(&servers[1]);
                w1 = c;
                ext::subscribe(&mut w1, &stream);
                "server two is killed and started again".to_owned()
            }
            _ => "nothing".to_owned(),
        };
        trace.push(format!("{n}: {what}"));
        let expected: Vec<String> = {
            let set: std::collections::BTreeSet<String> = sockets.iter().map(|m| m.2.clone()).collect();
            set.into_iter().collect()
        };
        let from = seen.len();
        let deadline = Instant::now() + Duration::from_secs(25);
        loop {
            let (l0, e0) = members(&mut w0, &id);
            seen.extend(e0);
            let (l1, _) = members(&mut w1, &id);
            let ids = |l: &[(String, String)]| l.iter().map(|(i, _)| i.clone()).collect::<Vec<_>>();
            if ids(&l0) == expected && ids(&l1) == expected && replay(&seen) == expected {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "seed {seed}: lists {:?} / {:?}, announcements {:?}, model {expected:?}\nsteps:\n{}",
                ids(&l0),
                ids(&l1),
                replay(&seen),
                trace.join("\n")
            );
            std::thread::sleep(Duration::from_millis(200));
        }
        for e in &seen[from..] {
            let user = e["message"]["id"].as_str().unwrap_or_default().to_owned();
            if e["message"]["type"] == "leave" && expected.contains(&user) && !allowed.contains(&user) {
                panic!("seed {seed}: {user} announced as leaving with an open socket\nsteps:\n{}", trace.join("\n"));
            }
        }
    }
}

/// The application of the tests of presence set by the application: it
/// welcomes every connection with its session ID (session recovery), streams
/// every subscription from `stream` with presence enabled on it, and its
/// answer to a subscription to the channel `Joined` also joins it to presence
/// as `1` (`join_presence` in `subscribed`). A perform answers with the
/// presence event its data names: `{"join": {"id": ..., "name": ...}}` or
/// `{"leave": "<id>"}`.
fn presence_app(stream: &str) -> FakeRpc {
    let fake = ext::session_app();
    let stream = stream.to_owned();
    fake.on(Method::Command).reply(Reply::with(move |call| {
        let cmd = call.request.command();
        let channel: Value = serde_json::from_str(&cmd.identifier).unwrap_or(Value::Null);
        let success = protos::Status::Success as i32;
        let response = match cmd.command.as_str() {
            "subscribe" => protos::CommandResponse {
                status: success,
                streams: vec![stream.clone()],
                transmissions: vec![json!({"identifier": cmd.identifier, "type": "confirm_subscription"}).to_string()],
                env: Some(protos::EnvResponse {
                    istate: [("$p".to_owned(), stream.clone())].into_iter().collect(),
                    ..Default::default()
                }),
                presence: (channel["channel"] == "Joined")
                    .then(|| app_presence(&json!({"join": {"id": "1", "name": "one"}}))),
                ..Default::default()
            },
            "message" => protos::CommandResponse {
                status: success,
                presence: Some(app_presence(&serde_json::from_str(&cmd.data).expect("a perform's data"))),
                ..Default::default()
            },
            _ => protos::CommandResponse { status: success, stop_streams: true, ..Default::default() },
        };
        response.into()
    }));
    fake
}

/// The presence event of an application's answer, as `script` names it.
fn app_presence(script: &Value) -> protos::PresenceResponse {
    match script.get("join") {
        Some(join) => protos::PresenceResponse {
            r#type: "join".into(),
            id: join["id"].as_str().expect("an id").into(),
            info: json!({"name": join["name"]}).to_string(),
            ttl: 0,
        },
        None => protos::PresenceResponse {
            r#type: "leave".into(),
            id: script["leave"].as_str().expect("a leave").into(),
            ..Default::default()
        },
    }
}

/// Two servers on the scope's Redis with [`presence_app`].
fn app_servers(scope: &RedisScope, fake: &FakeRpc) -> (Sut, Sut) {
    let rpc = format!("--rpc_host={}", fake.http_url());
    let extra = [rpc.as_str(), "--disconnect_mode=never", "--presence_ttl=3", "--redis_broker_timeout=1"];
    (rb::start(scope, &extra), rb::start(scope, &extra))
}

/// Subscribes to the application's `channel` and returns its identifier.
fn subscribe_to(client: &mut CableClient, channel: &str) -> String {
    let id = json!({"channel": channel}).to_string();
    client.send(&json!({"command": "subscribe", "identifier": id}));
    let ack = client.receive_within(DEADLINE).expect("subscription reply");
    assert_eq!(Some("confirm_subscription"), ack["type"].as_str(), "{ack}");
    id
}

/// A perform whose answer carries the presence event `script` names.
fn perform(client: &mut CableClient, id: &str, script: Value) {
    client.send(&json!({"command": "message", "identifier": id, "data": script.to_string()}));
}

/// The client's own `join` (as `999`) and `leave`, which the node refuses:
/// the `presence` reply that follows still lists `expected`, and no presence
/// event came before it.
fn refused_join_and_leave(client: &mut CableClient, id: &str, expected: &[(String, String)]) {
    join(client, id, "999", "other");
    client.send(&json!({"command": "leave", "identifier": id}));
    assert_eq!((expected.to_vec(), vec![]), members(client, id), "the client's join and leave change nothing");
}

/// The presence events each client receives before the broadcast `marker`.
fn events_before_all(sut: &Sut, stream: &str, clients: &mut [&mut CableClient], marker: &str) -> Vec<Vec<Value>> {
    ext::broadcast(sut, stream, marker);
    clients.iter_mut().map(|c| events_before(c, marker)).collect()
}

/// regression-for: node/node_test.go#TestPresence/join_on_subscribe
/// regression-for: node/node_test.go#TestPresence/join_on_perform
/// note: Deviation D-143 with the rule of Cabby 0.5.9 (presence set by the application): two cabby processes with --broker=redis on one Redis and an application whose answer to a subscription to `Joined` joins it to presence as `1`. A client subscribes on server one: an observer on each server gets one join. The client's own `join` (as `999`) and `leave` are refused: both servers still list `1`, and no event reaches anyone. The application's leave (a perform on server one) reaches both observers once and empties the list on both servers; the client's own commands stay refused; the application's join as `2` reaches both observers and both servers list it.
/// note: ordering: a `presence` reply marks the client's earlier commands as handled; a broadcast after it is a marker every subscriber receives after the presence events published before. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_presence_set_by_the_application_holds_across_servers() {
    rb::rust_only();
    let scope = services::redis().scope("d143pa");
    let stream = scope.name("room");
    let fake = presence_app(&stream);
    let (one, two) = app_servers(&scope, &fake);

    let (mut obs1, _) = ext::connect(&one, None);
    let id1 = subscribe_to(&mut obs1, "Enabled");
    let (mut obs2, _) = ext::connect(&two, None);
    let id2 = subscribe_to(&mut obs2, "Enabled");
    scope.wait_numsub(&stream, 2, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));

    let (mut client, _) = ext::connect(&one, None);
    let id = subscribe_to(&mut client, "Joined");
    assert_eq!(joined(&id1, "1", "one"), next_event(&mut obs1, DEADLINE));
    assert_eq!(joined(&id2, "1", "one"), next_event(&mut obs2, DEADLINE));
    assert_eq!(joined(&id, "1", "one"), next_event(&mut client, DEADLINE));

    let one_listed = vec![member("1", "one")];
    refused_join_and_leave(&mut client, &id, &one_listed);
    assert_eq!((one_listed.clone(), vec![]), members(&mut obs2, &id2), "server two lists the application's member");
    let none = vec![Vec::<Value>::new(); 3];
    assert_eq!(none, events_before_all(&two, &stream, &mut [&mut obs1, &mut obs2, &mut client], "refused"));

    perform(&mut client, &id, json!({"leave": "1"}));
    assert_eq!(left(&id1, "1"), next_event(&mut obs1, DEADLINE));
    assert_eq!(left(&id2, "1"), next_event(&mut obs2, DEADLINE));
    assert_eq!(left(&id, "1"), next_event(&mut client, DEADLINE));
    refused_join_and_leave(&mut client, &id, &[]);
    assert_eq!((vec![], vec![]), members(&mut obs2, &id2));

    perform(&mut client, &id, json!({"join": {"id": "2", "name": "two"}}));
    assert_eq!(joined(&id1, "2", "two"), next_event(&mut obs1, DEADLINE));
    assert_eq!(joined(&id2, "2", "two"), next_event(&mut obs2, DEADLINE));
    assert_eq!(joined(&id, "2", "two"), next_event(&mut client, DEADLINE));
    let two_listed = vec![member("2", "two")];
    refused_join_and_leave(&mut client, &id, &two_listed);
    assert_eq!((two_listed, vec![]), members(&mut obs2, &id2));
    assert_eq!(none, events_before_all(&one, &stream, &mut [&mut obs1, &mut obs2, &mut client], "after"));
}

/// regression-for: node/node_test.go#TestPresence/join_on_perform
/// note: The application's first join replaces presence the client set, across servers: two cabby processes with --broker=redis on one Redis; a client subscribes to `Enabled` (presence enabled, not joined) on server one and joins as `alice` itself, and an observer on each server gets the join. The application then joins the client as `2` (a perform): each observer gets the leave of `alice`, then the join of `2`, once each and in that order, and both servers list `2` alone. The client's own `join` and `leave` are refused from then on.
/// note: ordering: as `deviation_d143_presence_set_by_the_application_holds_across_servers`. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn the_applications_first_join_replaces_presence_the_client_set_across_servers() {
    rb::rust_only();
    let scope = services::redis().scope("pareplace");
    let stream = scope.name("room");
    let fake = presence_app(&stream);
    let (one, two) = app_servers(&scope, &fake);

    let (mut obs1, _) = ext::connect(&one, None);
    let id1 = subscribe_to(&mut obs1, "Enabled");
    let (mut obs2, _) = ext::connect(&two, None);
    let id2 = subscribe_to(&mut obs2, "Enabled");
    scope.wait_numsub(&stream, 2, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));

    let (mut client, _) = ext::connect(&one, None);
    let id = subscribe_to(&mut client, "Enabled");
    join(&mut client, &id, "alice", "Alice (admin)");
    assert_eq!(joined(&id1, "alice", "Alice (admin)"), next_event(&mut obs1, DEADLINE));
    assert_eq!(joined(&id2, "alice", "Alice (admin)"), next_event(&mut obs2, DEADLINE));
    assert_eq!(joined(&id, "alice", "Alice (admin)"), next_event(&mut client, DEADLINE));

    perform(&mut client, &id, json!({"join": {"id": "2", "name": "two"}}));
    for (observer, oid) in [(&mut obs1, &id1), (&mut obs2, &id2), (&mut client, &id)] {
        assert_eq!(left(oid, "alice"), next_event(observer, DEADLINE));
        assert_eq!(joined(oid, "2", "two"), next_event(observer, DEADLINE));
    }
    let listed = vec![member("2", "two")];
    refused_join_and_leave(&mut client, &id, &listed);
    assert_eq!((listed.clone(), vec![]), members(&mut obs1, &id1));
    assert_eq!((listed, vec![]), members(&mut obs2, &id2));
    let none = vec![Vec::<Value>::new(); 3];
    assert_eq!(none, events_before_all(&two, &stream, &mut [&mut obs1, &mut obs2, &mut client], "after"));
}

/// regression-for: node/node_test.go#TestPresence/leave_on_unsubscribe
/// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
/// note: Deviation D-143 with the rule of Cabby 0.5.9: the application joins a client's subscription to presence as `1` on server one; the client reconnects to server two and restores its session (X-ANYCABLE-RESTORE-SID). The restored session keeps both its presence (moved, no leave and no join for the observers on either server) and the application's hold on it: its own `join` and `leave` are refused on server two. The application's leave (a perform on server two) reaches both observers once. Unsubscribing ends the application's hold: subscribed again to a channel that only enables presence, the client's own join as `42` reaches both observers and both servers list it.
/// note: ordering: as `deviation_d143_presence_set_by_the_application_holds_across_servers`. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_a_restored_session_keeps_presence_set_by_the_application() {
    rb::rust_only();
    let scope = services::redis().scope("d143par");
    let stream = scope.name("room");
    let fake = presence_app(&stream);
    let (one, two) = app_servers(&scope, &fake);

    let (mut obs1, _) = ext::connect(&one, None);
    let id1 = subscribe_to(&mut obs1, "Enabled");
    let (mut obs2, _) = ext::connect(&two, None);
    let id2 = subscribe_to(&mut obs2, "Enabled");
    scope.wait_numsub(&stream, 2, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    let (mut client, welcome) = ext::connect(&one, None);
    let old_sid = welcome["sid"].as_str().expect("sid").to_owned();
    let id = subscribe_to(&mut client, "Joined");
    assert_eq!(joined(&id2, "1", "one"), next_event(&mut obs2, DEADLINE));
    assert_eq!(joined(&id1, "1", "one"), next_event(&mut obs1, DEADLINE));
    client.close(true);
    rb::await_session_cached(&scope, &old_sid);

    let (mut restored, welcome) = ext::connect(&two, Some(&old_sid));
    assert_eq!(Some(true), welcome["restored"].as_bool(), "{welcome}");
    let new_sid = welcome["sid"].as_str().expect("sid").to_owned();
    assert!(holds_session(&scope, &stream, &new_sid), "the presence moved to the restored session");
    let listed = vec![member("1", "one")];
    refused_join_and_leave(&mut restored, &id, &listed);
    assert_eq!((listed, vec![]), members(&mut obs1, &id1), "server one lists the restored member");
    let none = vec![Vec::<Value>::new(); 3];
    assert_eq!(none, events_before_all(&one, &stream, &mut [&mut obs1, &mut obs2, &mut restored], "restored"));

    perform(&mut restored, &id, json!({"leave": "1"}));
    assert_eq!(left(&id1, "1"), next_event(&mut obs1, DEADLINE));
    assert_eq!(left(&id2, "1"), next_event(&mut obs2, DEADLINE));
    assert_eq!(left(&id, "1"), next_event(&mut restored, DEADLINE));
    assert_eq!(none, events_before_all(&two, &stream, &mut [&mut obs1, &mut obs2, &mut restored], "left"));

    restored.send(&json!({"command": "unsubscribe", "identifier": id}));
    let id3 = subscribe_to(&mut restored, "Enabled");
    join(&mut restored, &id3, "42", "Sasha");
    assert_eq!(joined(&id1, "42", "Sasha"), next_event(&mut obs1, DEADLINE));
    assert_eq!(joined(&id2, "42", "Sasha"), next_event(&mut obs2, DEADLINE));
    let sasha = vec![member("42", "Sasha")];
    assert_eq!(sasha, members(&mut obs1, &id1).0);
    assert_eq!(sasha, members(&mut restored, &id3).0);
}

/// A presence announcement as a server publishes it through pub/sub, with
/// its number.
fn announcement(stream: &str, kind: &str, user: &str, seq: u64) -> String {
    let mut event = json!({"type": kind, "id": user});
    if kind == "join" {
        event["info"] = json!({"name": user});
    }
    let meta = json!({"broadcast_type": "presence", "transient": true, "presence_seq": seq});
    json!({"stream": stream, "data": event.to_string(), "meta": meta}).to_string()
}

/// regression-for: broker/memory_test.go#TestMemory_Presence
/// note: Deviation D-143: numbered presence announcements published through Redis pub/sub (as the servers publish them) reach the clients of each of two servers once each and in the members' order: a copy of a delivered announcement (one delivered again) is dropped, and so is an announcement older than one already delivered for the same member (two servers' announcements arriving in the other order); other members are not affected.
/// note: ordering: the announcements and the marker are published on one Redis connection, which every server receives in that order. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_each_server_delivers_an_announcement_once_and_in_order() {
    rb::rust_only();
    let scope = services::redis().scope("d143seq");
    let (one, two) = (start(&scope), start(&scope));
    let stream = scope.name("room");
    let (mut c1, _) = connect(&one);
    let id = ext::subscribe(&mut c1, &stream);
    let (mut c2, _) = connect(&two);
    ext::subscribe(&mut c2, &stream);
    scope.wait_numsub(&stream, 2, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));

    for (kind, user, seq) in [
        ("join", "u1", 10),
        ("join", "u1", 10),
        ("leave", "u1", 9),
        ("join", "u2", 5),
        ("leave", "u1", 11),
        ("join", "u1", 10),
    ] {
        scope.publish(&stream, &announcement(&stream, kind, user, seq)).expect("PUBLISH");
    }
    let marker = json!({"stream": stream, "data": json!("published").to_string()}).to_string();
    scope.publish(&stream, &marker).expect("PUBLISH");
    let expected = vec![joined(&id, "u1", "u1"), joined(&id, "u2", "u2"), left(&id, "u1")];
    assert_eq!(expected, events_before(&mut c1, "published"), "server one");
    assert_eq!(expected, events_before(&mut c2, "published"), "server two");
}
