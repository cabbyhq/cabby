//! Two applications on one Redis with the Redis broker (`--broker=redis`, a
//! Cabby addition, D-069) and Redis pub/sub. Redis pub/sub ignores the
//! database number and the broker's key prefix covers keys only, so without
//! `--redis_pubsub_channel_prefix` the channels are the stream names and the
//! internal channel `__anycable_internal__`, and every server
//! on the Redis shares them. With a channel prefix, every channel is
//! `<prefix>:<name>`: servers with the same prefix share broadcasts, presence
//! events and remote commands, and servers with different prefixes don't.
//!
//! Ordering: a server's pub/sub connection gets the messages of its channels
//! in the order Redis ran the `PUBLISH`es. A test first sees one server's
//! message reach Redis (a connection of its own subscribed to that channel),
//! then sends a marker through the other server: the marker is the first
//! thing that server's client gets if the first message did not reach it.
//! AnyCable rejects `--broker=redis`, so the Go arm is not observable.

use std::time::Instant;

use cabby_core::common::{RemoteCommandMessage, StreamMessage};
use cabby_core::gojson;
use cabby_testkit::cable_client::CableClient;
use cabby_testkit::raw_http;
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services::{self, RedisScope, Resp, RespConn};
use cabby_testkit::sqlite_broker::{self as ext, DEADLINE};
use cabby_testkit::sut::Sut;
use serde_json::{Value, json};

/// The stream of the report: both applications have one with this name.
const STREAM: &str = "chat_42";
/// Upstream's internal channel, the default `[redis_pubsub] channel`.
const INTERNAL: &str = "__anycable_internal__";

/// A server of one application: the Redis broker on `url` with `key_prefix`,
/// Redis pub/sub with `channel_prefix` (none: the setting is not given).
fn server(url: &str, key_prefix: &str, channel_prefix: Option<&str>) -> Sut {
    server_with(url, key_prefix, channel_prefix, &[])
}

/// [`server`] with the `extra` arguments.
fn server_with(url: &str, key_prefix: &str, channel_prefix: Option<&str>, extra: &[String]) -> Sut {
    let mut args = vec![
        "--public".to_owned(),
        "--norpc".to_owned(),
        "--broadcast_adapter=http".to_owned(),
        "--broker=redis".to_owned(),
        format!("--redis_url={url}"),
        format!("--redis_broker_key_prefix={key_prefix}"),
    ];
    args.extend(channel_prefix.map(|p| format!("--redis_pubsub_channel_prefix={p}")));
    args.extend_from_slice(extra);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    Sut::try_start(&args, &[]).unwrap_or_else(|e| panic!("{e:#}"))
}

/// An extended-protocol client subscribed to `stream`: the client, the
/// stream's identifier and the session ID.
fn subscriber(sut: &Sut, stream: &str) -> (CableClient, String, String) {
    let (mut client, welcome) = ext::connect(sut, None);
    let sid = welcome["sid"].as_str().expect("sid in the welcome").rsplit_once("--").unwrap().0.to_owned();
    let id = ext::subscribe(&mut client, stream);
    (client, id, sid)
}

/// Posts `body` to the server's broadcast endpoint.
fn post(sut: &Sut, body: &Value) {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    let headers = [("Content-Type", "application/json")];
    let response = raw_http::request(addr, "POST", "/_broadcast", &headers, Some(body.to_string().as_bytes()))
        .expect("broadcast request");
    assert_eq!(201, response.status, "broadcast rejected");
}

/// The remote command that disconnects session `sid`.
fn disconnect(sid: &str, reconnect: bool) -> Value {
    json!({"command": "disconnect", "payload": {"identifier": json!({"sid": sid}).to_string(), "reconnect": reconnect}})
}

fn join(client: &mut CableClient, id: &str, user: &str) {
    client.send(&json!({"command": "join", "identifier": id, "presence": {"id": user, "info": {"name": user}}}));
}

/// The next message published on the observer's channel that contains `text`.
fn published(observer: &mut RespConn, text: &str) -> Vec<u8> {
    let until = Instant::now() + DEADLINE;
    loop {
        assert!(Instant::now() < until, "nothing published with {text:?} within {DEADLINE:?}");
        match observer.read().unwrap_or_else(|e| panic!("waiting for {text:?}: {e:#}")) {
            Resp::Array(Some(push)) => match push.as_slice() {
                [_, _, Resp::Bulk(Some(payload))] if String::from_utf8_lossy(payload).contains(text) => {
                    return payload.clone();
                }
                _ => {}
            },
            other => panic!("unexpected reply {other:?}"),
        }
    }
}

/// The next message published on the observer's channel, as text.
fn next_text(observer: &mut RespConn) -> String {
    String::from_utf8_lossy(&published(observer, "")).into_owned()
}

/// The messages the client gets before the broadcast `marker` (pings ignored).
fn before_marker(client: &mut CableClient, marker: &str) -> Vec<Value> {
    let until = Instant::now() + DEADLINE;
    let mut seen = Vec::new();
    loop {
        let m = client.receive_within(until.saturating_duration_since(Instant::now())).expect("the marker");
        if m["message"] == marker {
            return seen;
        }
        seen.push(m);
    }
}

fn wait_numsub(scope: &RedisScope, channel: &str, count: i64) {
    scope.wait_numsub(channel, count, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast_commands
/// note: Two applications on one Redis, server A on database N with key prefix and channel prefix `staging`, server B on database N+1 with `production`, both with a stream `chat_42`: a broadcast to A, a presence join on A and a remote disconnect of B's session sent to A reach Redis on A's channels (`<staging>:chat_42`, `<staging>:__anycable_internal__`) and nothing of them reaches B's client; B's own broadcast, and B's own disconnect command (reconnect true), do. B lists no member of A.
/// note: Without a channel prefix both servers use the channels `chat_42` and `__anycable_internal__` whatever their database and key prefix, so B's client got A's broadcast, A's presence event, and was disconnected by A's command. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn applications_with_their_own_channel_prefix_on_one_redis_stay_apart() {
    rb::rust_only();
    let scope = services::redis().scope("chanpfx");
    let (staging, production) = (scope.name("staging"), scope.name("production"));
    let a = server(&scope.url(), &staging, Some(&staging));
    let b = server(&scope.url_on_next_db(), &production, Some(&production));
    let (a_stream, a_internal) = (format!("{staging}:{STREAM}"), format!("{staging}:{INTERNAL}"));
    let b_stream = format!("{production}:{STREAM}");

    let (mut alice, a_id, _) = subscriber(&a, STREAM);
    let (mut bob, b_id, bob_sid) = subscriber(&b, STREAM);
    wait_numsub(&scope, &a_stream, 1);
    wait_numsub(&scope, &b_stream, 1);
    wait_numsub(&scope, &a_internal, 1);
    wait_numsub(&scope, &format!("{production}:{INTERNAL}"), 1);
    let mut on_a_stream = scope.subscriber(&a_stream).expect("observer");
    let mut on_a_internal = scope.subscriber(&a_internal).expect("observer");

    // A broadcast and a presence join on A: published on A's stream channel.
    ext::broadcast(&a, STREAM, "from staging");
    ext::receive_message(&mut alice, "from staging");
    published(&mut on_a_stream, "from staging");
    join(&mut alice, &a_id, "alice");
    published(&mut on_a_stream, "alice");
    ext::broadcast(&b, STREAM, "from production");
    assert_eq!(Vec::<Value>::new(), before_marker(&mut bob, "from production"), "B got nothing of A");
    bob.send(&json!({"command": "presence", "identifier": b_id}));
    let info = bob.receive_within(DEADLINE).expect("presence info");
    assert_eq!(
        (Some("info"), Some(0)),
        (info["message"]["type"].as_str(), info["message"]["total"].as_u64()),
        "{info}"
    );

    // A disconnect command for B's session sent to A: published on A's internal channel.
    post(&a, &disconnect(&bob_sid, false));
    published(&mut on_a_internal, &bob_sid);
    post(&b, &disconnect(&bob_sid, true));
    let reply = bob.receive_within(DEADLINE).expect("B's own disconnect");
    assert_eq!(json!({"type": "disconnect", "reason": "remote", "reconnect": true}), reply, "B's own command first");
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast_commands
/// note: Two servers of one application (one key prefix, one channel prefix) on one Redis: a broadcast to A, a presence join on A and a remote disconnect of B's session sent to A reach B's client, over the channels `<prefix>:chat_42` and `<prefix>:__anycable_internal__`. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn servers_with_the_same_channel_prefix_share_broadcasts_presence_and_commands() {
    rb::rust_only();
    let scope = services::redis().scope("chanpfx1");
    let app = scope.name("app");
    let a = server(&scope.url(), &app, Some(&app));
    let b = server(&scope.url(), &app, Some(&app));

    let (mut alice, a_id, _) = subscriber(&a, STREAM);
    let (mut bob, _, bob_sid) = subscriber(&b, STREAM);
    wait_numsub(&scope, &format!("{app}:{STREAM}"), 2);
    wait_numsub(&scope, &format!("{app}:{INTERNAL}"), 2);

    ext::broadcast(&a, STREAM, "m1");
    ext::receive_message(&mut bob, "m1");
    join(&mut alice, &a_id, "alice");
    let event = bob.receive_within(DEADLINE).expect("alice's join");
    assert_eq!(json!({"type": "join", "id": "alice", "info": {"name": "alice"}}), event["message"], "{event}");

    post(&a, &disconnect(&bob_sid, false));
    let reply = bob.receive_within(DEADLINE).expect("the disconnect sent to A");
    assert_eq!(json!({"type": "disconnect", "reason": "remote", "reconnect": false}), reply);
    assert!(bob.wait_for_close(DEADLINE), "B's session is disconnected");
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast
/// regression-for: pubsub/redis_test.go#TestRedisCommon/Broadcast_commands
/// note: Without `--redis_pubsub_channel_prefix`, the channels are those of 0.5 and of AnyCable: a stream's channel is its name, and remote commands travel on `__anycable_internal__`; the published broadcast is the Go encoding of the stored message and the command the Go encoding of the one posted, byte for byte, so servers of either version (and AnyCable servers) share pub/sub during an upgrade. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn without_a_channel_prefix_the_channels_are_the_stream_names() {
    rb::rust_only();
    let scope = services::redis().scope("chanpfx0");
    let sut = server(&scope.url(), &scope.prefix, None);
    let stream = scope.name("s");
    let (mut client, _, sid) = subscriber(&sut, &stream);
    wait_numsub(&scope, &stream, 1);
    let mut on_stream = scope.subscriber(&stream).expect("observer");
    let mut on_internal = scope.subscriber(INTERNAL).expect("observer");

    ext::broadcast(&sut, &stream, "m1");
    let m1 = ext::receive_message(&mut client, "m1");
    let stored = StreamMessage {
        stream: stream.clone(),
        data: json!("m1").to_string(),
        offset: m1["offset"].as_u64().expect("offset"),
        epoch: m1["epoch"].as_str().expect("epoch").to_owned(),
        meta: None,
    };
    assert_eq!(
        String::from_utf8_lossy(&gojson::to_vec(&stored)),
        String::from_utf8_lossy(&published(&mut on_stream, "m1"))
    );

    let command = disconnect(&sid, true);
    post(&sut, &command);
    let posted = RemoteCommandMessage { command: "disconnect".into(), payload: command["payload"].to_string() };
    assert_eq!(
        String::from_utf8_lossy(&gojson::to_vec(&posted)),
        String::from_utf8_lossy(&published(&mut on_internal, &sid))
    );
    let reply = client.receive_within(DEADLINE).expect("the disconnect");
    assert_eq!(json!({"type": "disconnect", "reason": "remote", "reconnect": true}), reply);
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Subscribe_-_Broadcast
/// note: Deviation D-194: with the Redis broker and Redis pub/sub on one Redis, a channel prefix and `--redis_channel=<prefix>:bcast`, broadcasts posted to the HTTP endpoint for the streams `__anycable_internal__` and `bcast` (whose channels are pub/sub's internal channel and the legacy Redis broadcaster's) are stored and nothing is published on those channels (a marker published there afterwards is the first message an own `SUBSCRIBE` gets); an ordinary stream's broadcast is published exactly once on `<prefix>:chat`. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d194_the_broker_publishes_nothing_on_the_reserved_channels() {
    rb::rust_only();
    let scope = services::redis().scope("chanpfxres");
    let app = scope.name("app");
    let (internal, legacy, chat) = (format!("{app}:{INTERNAL}"), format!("{app}:bcast"), format!("{app}:chat"));
    let sut = server_with(&scope.url(), &app, Some(&app), &[format!("--redis_channel={legacy}")]);
    wait_numsub(&scope, &internal, 1);
    let mut watched: Vec<RespConn> =
        [&internal, &legacy, &chat].iter().map(|c| scope.subscriber(c).expect("observer")).collect();

    for stream in [INTERNAL, "bcast", "chat"] {
        ext::broadcast(&sut, stream, "stored");
        let hist = format!("{app}:{{s:{stream}}}:hist");
        services::wait_until(&format!("{stream} stored"), DEADLINE, || {
            (scope.command(&["XLEN", &hist]).ok()?.as_int()? == 1).then_some(())
        })
        .unwrap_or_else(|e| panic!("{e:#}"));
    }
    for (observer, channel) in watched.iter_mut().zip([&internal, &legacy]) {
        scope.publish(channel, "marker").expect("PUBLISH");
        assert_eq!("marker", next_text(observer), "nothing published on {channel} before the marker");
    }
    let on_chat = &mut watched[2];
    assert!(next_text(on_chat).contains("stored"), "the broadcast on {chat}");
    scope.publish(&chat, "marker").expect("PUBLISH");
    assert_eq!("marker", next_text(on_chat), "one publication on {chat}");
}
