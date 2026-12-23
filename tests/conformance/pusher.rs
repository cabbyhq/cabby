//! Pusher compatibility (`--pusher_app_id`, `--pusher_app_key`, `--pusher_secret`),
//! observed externally: the Pusher WebSocket protocol at `/app/<key>` and the REST
//! API at `/apps/<app_id>/...` on the main port. Signatures are computed client-side
//! (`cabby_testkit::pusher_auth`), as Pusher client libraries do, for the socket
//! id each connection gets in `pusher:connection_established` (the server
//! chooses it, D-206).

use std::time::{Duration, Instant};

use cabby_testkit::pusher_auth::{
    channel_auth, get_channel_users, hmac_sha256_hex_bytes, md5_hex, now_timestamp, signed_target,
};
use cabby_testkit::raw_http;
use cabby_testkit::sut::Sut;
use cabby_testkit::text_ws::TextWs;
use serde_json::json;

// The worked example from https://pusher.com/docs/channels/library_auth_reference/auth-signatures/
// (used by the upstream verifier and executor tests): key and secret, and the
// signatures for socket 1234.1234.
const APP_ID: &str = "my-test-id";
const KEY: &str = "278d425bdf160c739803";
const SECRET: &str = "7ad3773142a6692b25b8";
const SIGNATURE: &str = "278d425bdf160c739803:58df8b0c36d6982b82c3ecf6b4662e34fe8c25bba48f5369f135bf843651c3a4";
const PRESENCE_SIGNATURE: &str =
    "278d425bdf160c739803:4c6d8fc42a207ba96a0779844171b0bb819d96ffceef9609f5cce596ab17a800";
const PRESENCE_DATA: &str = "{\"user_id\":\"10\",\"user_info\":{\"name\":\"Mr. Channels\"}}";

const FRAME_DEADLINE: Duration = Duration::from_secs(5);

fn start(extra: &[&str]) -> Sut {
    let app = format!("--pusher_app_id={APP_ID}");
    let key = format!("--pusher_app_key={KEY}");
    let secret = format!("--pusher_secret={SECRET}");
    let mut args = vec![app.as_str(), key.as_str(), secret.as_str(), "--broadcast_adapter=http"];
    args.extend_from_slice(extra);
    Sut::try_start(&args, &[]).unwrap_or_else(|e| panic!("{e:#}"))
}

/// Connects; returns the socket and its `pusher:connection_established` frame.
fn connect_established(sut: &Sut) -> (TextWs, String) {
    let mut ws = TextWs::connect(sut.addr(), &format!("/app/{KEY}"), &[]).unwrap_or_else(|e| {
        sut.process.propagate_pending();
        panic!("connecting failed: {e:#}\nSUT output:\n{}", sut.process.output())
    });
    let established = recv(&mut ws);
    (ws, established)
}

/// The socket id of a `pusher:connection_established` frame.
fn socket_id_of(established: &str) -> String {
    let frame: serde_json::Value = serde_json::from_str(established).expect("JSON");
    assert_eq!("pusher:connection_established", frame["event"], "{established}");
    let data: serde_json::Value = serde_json::from_str(frame["data"].as_str().expect("data")).expect("data JSON");
    data["socket_id"].as_str().expect("socket_id").to_owned()
}

/// Connects; returns the socket and its socket id.
fn connect(sut: &Sut) -> (TextWs, String) {
    let (ws, established) = connect_established(sut);
    (ws, socket_id_of(&established))
}

fn recv(ws: &mut TextWs) -> String {
    ws.recv_text(FRAME_DEADLINE).expect("frame")
}

fn subscribe(ws: &mut TextWs, data: serde_json::Value) {
    ws.send_text(&json!({"event": "pusher:subscribe", "data": data}).to_string()).expect("send");
}

fn api(sut: &Sut, method: &str, target: &str, body: &[u8]) -> raw_http::Response {
    let body = (!body.is_empty() || method == "POST").then_some(body);
    raw_http::request(sut.addr(), method, target, &[("Content-Type", "application/json")], body).unwrap_or_else(|e| {
        sut.process.propagate_pending();
        panic!("REST request failed: {e:#}\nSUT output:\n{}", sut.process.output())
    })
}

/// external-for: pusher/encoder_test.go#TestPusherEncode/Welcome
/// external-for: pusher/encoder_test.go#TestPusherEncode/Confirmed
/// external-for: pusher/encoder_test.go#TestPusherEncode/Rejected
/// external-for: pusher/executor_test.go#TestHandleCommand/Subscribe_(public)
/// external-for: pusher/executor_test.go#TestHandleCommand/Subscribe_(private)
/// external-for: pusher/executor_test.go#TestHandleCommand/Subscribe_(private_+_failure_bad_signature)
/// external-for: pusher/controller_test.go#TestPusherController/Subscribe_public_(success)
/// external-for: pusher/controller_test.go#TestPusherController/Subscribe_private_(success)
#[test]
fn websocket_subscriptions() {
    // The worked example's signatures.
    assert_eq!(SIGNATURE, channel_auth(KEY, SECRET, "1234.1234:private-foobar"));
    assert_eq!(PRESENCE_SIGNATURE, channel_auth(KEY, SECRET, &format!("1234.1234:presence-foobar:{PRESENCE_DATA}")));

    let sut = start(&[]);
    let (mut ws, established) = connect_established(&sut);
    let socket_id = socket_id_of(&established);
    assert_eq!(
        format!(
            r#"{{"event":"pusher:connection_established","data":"{{\"socket_id\":\"{socket_id}\",\"activity_timeout\":30}}"}}"#
        ),
        established
    );
    let signature = channel_auth(KEY, SECRET, &format!("{socket_id}:private-foobar"));

    subscribe(&mut ws, json!({"channel": "all-chat", "auth": ""}));
    assert_eq!(r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"all-chat"}"#, recv(&mut ws));

    subscribe(&mut ws, json!({"channel": "private-foobar", "auth": signature}));
    assert_eq!(
        r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"private-foobar"}"#,
        recv(&mut ws)
    );

    let (mut other, _) = connect(&sut);
    // The signature is for the first socket.
    subscribe(&mut other, json!({"channel": "private-foobar", "auth": signature}));
    assert_eq!(r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#, recv(&mut other));

    subscribe(&mut other, json!({"channel": "private-foobar", "auth": "bla-bla"}));
    assert_eq!(r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#, recv(&mut other));
}

/// external-for: pusher/executor_test.go#TestHandleCommand/Subscribe_(presence)
/// external-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
#[test]
fn presence_subscription() {
    let sut = start(&["--broker=memory"]);
    let (mut ws, socket_id) = connect(&sut);
    let auth = channel_auth(KEY, SECRET, &format!("{socket_id}:presence-foobar:{PRESENCE_DATA}"));

    subscribe(&mut ws, json!({"channel": "presence-foobar", "auth": auth, "channel_data": PRESENCE_DATA}));

    assert_eq!(
        r#"{"event":"pusher_internal:subscription_succeeded","data":"{\"presence\":{\"count\":1,\"ids\":[\"10\"],\"hash\":{\"10\":{\"name\":\"Mr. Channels\"}}}}","channel":"presence-foobar"}"#,
        recv(&mut ws)
    );
}

fn events_payload() -> Vec<u8> {
    br#"{"name":"test-event","channel":"test-channel","data":"{\"message\":\"hello world\"}"}"#.to_vec()
}

fn events_path() -> String {
    format!("/apps/{APP_ID}/events")
}

/// external-for: pusher/http_test.go#TestHttpHandler/Handles_broadcasts
/// external-for: pusher/encoder_test.go#TestPusherEncode/Reply_with_event_and_data
#[test]
fn rest_api_event_reaches_subscribers() {
    let sut = start(&[]);
    let (mut ws, _) = connect(&sut);
    subscribe(&mut ws, json!({"channel": "test-channel", "auth": ""}));
    recv(&mut ws);

    let payload = events_payload();
    let target = signed_target("POST", &events_path(), KEY, SECRET, &now_timestamp(), Some(&payload));
    let res = api(&sut, "POST", &target, &payload);

    assert_eq!(200, res.status);
    assert_eq!("{}", res.text());
    assert_eq!(
        r#"{"event":"test-event","data":"{\"message\":\"hello world\"}","channel":"test-channel"}"#,
        recv(&mut ws)
    );
}

/// external-for: pusher/http_test.go#TestHttpHandler/Rejects_unsupported_methods
/// external-for: pusher/http_test.go#TestHttpHandler/Rejects_when_authorization_data_is_incorrect
/// external-for: pusher/http_test.go#TestHttpHandler/Rejects_when_auth_timestamp_is_too_far_from_current_time
/// external-for: pusher/http_test.go#TestHttpHandler/Rejects_when_body_does_not_match_signature
#[test]
fn rest_api_rejections() {
    let sut = start(&[]);
    let payload = events_payload();
    let path = events_path();

    assert_eq!(422, api(&sut, "DELETE", &path, &payload).status);

    let auth_params =
        format!("auth_key={KEY}&body_md5={}&auth_version=1.0&auth_timestamp={}", md5_hex(&payload), now_timestamp());
    let bad = format!("{path}?{auth_params}&auth_signature=qwewe123wqee1eqweqweqwe");
    assert_eq!(401, api(&sut, "POST", &bad, &payload).status);

    let stale = (now_timestamp().parse::<i64>().unwrap() - 15 * 60).to_string();
    let stale_target = signed_target("POST", &path, KEY, SECRET, &stale, Some(&payload));
    assert_eq!(401, api(&sut, "POST", &stale_target, &payload).status);

    let target = signed_target("POST", &path, KEY, SECRET, &now_timestamp(), Some(&payload));
    let another = br#"{"name":"test-event","channel":"test-channel","data":"{\"message\":\"hola!\"}"}"#;
    assert_eq!(401, api(&sut, "POST", &target, another).status);
}

/// A REST target whose path and query values are sent percent-encoded (`%FF`) and
/// signed over their decoded bytes, which need not be UTF-8: `path` and each
/// `(key, encoded value, decoded value)` in the order signed.
fn signed_bytes_target(method: &str, path: (&str, &[u8]), params: &[(&str, &str, &[u8])]) -> String {
    let mut signed = format!("{method}\n").into_bytes();
    signed.extend_from_slice(path.1);
    signed.push(b'\n');
    for (i, (key, _, value)) in params.iter().enumerate() {
        if i > 0 {
            signed.push(b'&');
        }
        signed.extend_from_slice(format!("{key}=").as_bytes());
        signed.extend_from_slice(value);
    }
    let query: Vec<String> = params.iter().map(|(k, encoded, _)| format!("{k}={encoded}")).collect();
    format!("{}?{}&auth_signature={}", path.0, query.join("&"), hmac_sha256_hex_bytes(SECRET, &signed))
}

/// regression-for: pusher/http_test.go#TestHttpHandler/Handles_broadcasts
/// note: A REST request whose query values are not valid UTF-8 once decoded (`%FF`) is signed over the decoded bytes, as Go reads them: the event is broadcast. Cabby 0.5.9 took such a value as missing, so the signature did not match (401). Deviation D-205: on Cabby the test sends the value as `info` (every query parameter is signed, and `auth_version=%FF` is answered 401).
#[test]
fn rest_api_query_values_that_are_not_utf8_are_signed_as_bytes() {
    let sut = start(&[]);
    let (mut ws, _) = connect(&sut);
    subscribe(&mut ws, json!({"channel": "test-channel", "auth": ""}));
    recv(&mut ws);

    let payload = events_payload();
    let (ts, md5) = (now_timestamp(), md5_hex(&payload));
    let path = events_path();
    let target = |version: (&str, &[u8]), info: Option<(&str, &[u8])>| {
        let mut params: Vec<(&str, &str, &[u8])> = vec![
            ("auth_key", KEY, KEY.as_bytes()),
            ("auth_timestamp", &ts, ts.as_bytes()),
            ("auth_version", version.0, version.1),
            ("body_md5", &md5, md5.as_bytes()),
        ];
        params.extend(info.map(|(encoded, decoded)| ("info", encoded, decoded)));
        signed_bytes_target("POST", (&path, path.as_bytes()), &params)
    };
    let not_utf8: (&str, &[u8]) = ("%FF", b"\xff");
    let signed = if cabby() {
        assert_eq!(401, api(&sut, "POST", &target(not_utf8, None), &payload).status);
        target(("1.0", b"1.0"), Some(not_utf8))
    } else {
        target(not_utf8, None)
    };
    let res = api(&sut, "POST", &signed, &payload);
    assert_eq!(200, res.status, "{}", res.text());
    assert!(recv(&mut ws).contains("hello world"));
}

/// regression-for: pusher/http_test.go#TestHttpHandler/Handles_broadcasts
/// note: Deviation D-149: the users of a presence channel whose name is not valid UTF-8 once decoded (`presence-%FFroom`), on a request signed over the decoded path: both servers accept the signature; Go answers 200 with no users (no channel has that name), Cabby 400 (channel names are UTF-8). Cabby 0.5.9 signed such a path in its encoded form (401).
#[test]
fn deviation_d149_rest_api_paths_that_are_not_utf8_are_signed_as_bytes() {
    let sut = start(&["--broker=memory"]);
    let path = format!("/apps/{APP_ID}/channels/presence-%FFroom/users");
    let decoded = [format!("/apps/{APP_ID}/channels/presence-").as_bytes(), b"\xffroom/users"].concat();
    let ts = now_timestamp();
    let params: [(&str, &str, &[u8]); 3] =
        [("auth_key", KEY, KEY.as_bytes()), ("auth_timestamp", &ts, ts.as_bytes()), ("auth_version", "1.0", b"1.0")];
    let res = api(&sut, "GET", &signed_bytes_target("GET", (&path, &decoded), &params), b"");
    if cabby() {
        assert_eq!(400, res.status, "{}", res.text());
    } else {
        assert_eq!((200, r#"{"users":[]}"#.to_owned()), (res.status, res.text()));
    }
}

fn users(sut: &Sut, channel: &str) -> Result<Vec<String>, String> {
    get_channel_users(APP_ID, KEY, SECRET, channel, |method, target| {
        let r = api(sut, method, target, b"");
        (r.status, r.body)
    })
}

/// external-for: pusher/http_test.go#TestGetUsersIntegration/Get_users_from_presence_channel_with_users
/// external-for: pusher/http_test.go#TestGetUsersIntegration/Get_users_from_empty_channel
/// external-for: pusher/http_test.go#TestGetUsersIntegration/Get_users_from_unknown_channel
/// external-for: pusher/http_test.go#TestGetUsersIntegration/Get_users_from_non-presence_channel_returns_400
#[test]
fn rest_api_channel_users() {
    let sut = start(&["--broker=memory"]);
    let channel = "presence-room-1";

    // Two members join over WebSocket (the upstream test adds them to the broker).
    let mut members = Vec::new();
    for user in ["user-1", "user-2"] {
        let (mut ws, socket) = connect(&sut);
        let channel_data = json!({"user_id": user, "user_info": {"name": user}}).to_string();
        let auth = channel_auth(KEY, SECRET, &format!("{socket}:{channel}:{channel_data}"));
        subscribe(&mut ws, json!({"channel": channel, "auth": auth, "channel_data": channel_data}));
        let confirmed = recv(&mut ws);
        assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
        members.push(ws);
    }

    // Presence is recorded asynchronously after the confirmation: poll (bounded).
    let deadline = Instant::now() + Duration::from_secs(5);
    let ids = loop {
        let ids = users(&sut, channel).expect("no error");
        if ids.len() >= 2 || Instant::now() >= deadline {
            break ids;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(2, ids.len(), "{ids:?}");
    assert!(ids.contains(&"user-1".to_owned()));
    assert!(ids.contains(&"user-2".to_owned()));

    assert_eq!(0, users(&sut, "presence-empty-room").expect("no error").len());
    assert_eq!(0, users(&sut, "presence-unknown").expect("no error").len());

    let err = users(&sut, "private-room").expect_err("an error");
    assert!(err.contains("400"), "{err}");
}

// --- D-136: the joining socket gets no member_added for itself ----------------------

/// Whether the backend is Cabby (the joining socket gets no `member_added` for its own
/// join) or Go (it gets one, as every subscriber of the channel does).
fn cabby() -> bool {
    matches!(cabby_testkit::backend(), cabby_testkit::Backend::Rust)
}

fn channel_data(user: &str) -> String {
    json!({"user_id": user, "user_info": {"name": user}}).to_string()
}

/// Connects a socket and subscribes it to the presence `channel` as `user`; returns
/// the socket and its `subscription_succeeded` frame.
fn join(sut: &Sut, channel: &str, user: &str) -> (TextWs, String) {
    let (mut ws, socket) = connect(sut);
    let data = channel_data(user);
    let auth = channel_auth(KEY, SECRET, &format!("{socket}:{channel}:{data}"));
    subscribe(&mut ws, json!({"channel": channel, "auth": auth, "channel_data": data}));
    let confirmed = recv(&mut ws);
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
    (ws, confirmed)
}

fn member_added(channel: &str, user: &str) -> String {
    let data = serde_json::to_string(&channel_data(user)).unwrap();
    format!(r#"{{"event":"pusher_internal:member_added","data":{data},"channel":"{channel}"}}"#)
}

fn member_removed(channel: &str, user: &str) -> String {
    let data = serde_json::to_string(&json!({"user_id": user}).to_string()).unwrap();
    format!(r#"{{"event":"pusher_internal:member_removed","data":{data},"channel":"{channel}"}}"#)
}

/// The frames `ws` receives before the first one that contains `marker` (which is
/// consumed), server pings left out.
fn frames_before(ws: &mut TextWs, marker: &str) -> Vec<String> {
    let mut frames = Vec::new();
    loop {
        let frame = recv(ws);
        if frame.contains(marker) {
            return frames;
        }
        if !frame.contains(r#""event":"pusher:ping""#) {
            frames.push(frame);
        }
    }
}

/// A client event from `ws` on `channel`. Each socket's frames are handled in order, so
/// the others receive it after everything `ws`'s earlier frames caused (its
/// subscription and presence join or leave included).
fn client_marker(ws: &mut TextWs, channel: &str, marker: &str) {
    ws.send_text(&json!({"event": "client-marker", "channel": channel, "data": {"marker": marker}}).to_string())
        .expect("send");
}

/// A REST API event on `channel`: every subscriber receives it after the broadcasts
/// made before it.
fn rest_marker(sut: &Sut, channel: &str, marker: &str) {
    let payload = json!({"name": "marker", "channel": channel, "data": json!({"marker": marker}).to_string()})
        .to_string()
        .into_bytes();
    let target = signed_target("POST", &events_path(), KEY, SECRET, &now_timestamp(), Some(&payload));
    assert_eq!(200, api(sut, "POST", &target, &payload).status);
}

/// Sends `pusher:unsubscribe` for `channel`, then subscribes to a public channel and
/// waits for its confirmation: the unsubscription (and the presence leave) is then
/// handled.
fn leave(ws: &mut TextWs, channel: &str) {
    ws.send_text(&json!({"event": "pusher:unsubscribe", "data": {"channel": channel}}).to_string()).expect("send");
    subscribe(ws, json!({"channel": format!("after-leaving-{channel}"), "auth": ""}));
    let confirmed = recv(ws);
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
}

/// The channel's users once `done` accepts them (bounded poll: presence is recorded
/// after the confirmation).
fn users_when(sut: &Sut, channel: &str, done: impl Fn(&[String]) -> bool) -> Vec<String> {
    let deadline = Instant::now() + FRAME_DEADLINE;
    loop {
        let mut ids = users(sut, channel).expect("no error");
        ids.sort();
        if done(&ids) || Instant::now() >= deadline {
            return ids;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// What the joining socket receives for its own join before a later marker: nothing on
/// Cabby, its `member_added` on Go.
fn own_join(channel: &str, user: &str) -> Vec<String> {
    if cabby() { Vec::new() } else { vec![member_added(channel, user)] }
}

/// The channel's users, sorted.
fn sorted_users(sut: &Sut, channel: &str) -> Vec<String> {
    users_when(sut, channel, |_| true)
}

/// Joins, a second socket of a user, and leaves on one server (see the notes of
/// `deviation_d136_presence_joiner_gets_no_member_added_for_itself`).
fn presence_on_one_server(sut: &Sut, channel: &str) {
    // bob joins an empty channel.
    let (mut bob, confirmed) = join(sut, channel, "bob");
    assert!(confirmed.contains(r#"\"count\":1"#), "{confirmed}");
    assert_eq!(vec!["bob"], users_when(sut, channel, |ids| !ids.is_empty()));
    rest_marker(sut, channel, "m1-rest");
    assert_eq!(own_join(channel, "bob"), frames_before(&mut bob, "m1-rest"));

    // alice joins: bob gets one member_added, alice none for herself.
    let (mut alice, confirmed) = join(sut, channel, "alice");
    assert!(confirmed.contains(r#"\"count\":2"#), "{confirmed}");
    client_marker(&mut alice, channel, "m2-client");
    assert_eq!(vec![member_added(channel, "alice")], frames_before(&mut bob, "m2-client"));
    rest_marker(sut, channel, "m2-rest");
    assert_eq!(own_join(channel, "alice"), frames_before(&mut alice, "m2-rest"));
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m2-rest"));

    // A second socket of alice: no member_added for anyone.
    let (mut alice2, confirmed) = join(sut, channel, "alice");
    assert!(confirmed.contains(r#"\"count\":2"#), "{confirmed}");
    client_marker(&mut alice2, channel, "m3-client");
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m3-client"));
    assert_eq!(Vec::<String>::new(), frames_before(&mut alice, "m3-client"));
    rest_marker(sut, channel, "m3-rest");
    for ws in [&mut alice2, &mut alice, &mut bob] {
        assert_eq!(Vec::<String>::new(), frames_before(ws, "m3-rest"));
    }
    assert_eq!(vec!["alice", "bob"], sorted_users(sut, channel));

    // alice's second socket leaves: alice is still there, nothing is sent.
    leave(&mut alice2, channel);
    rest_marker(sut, channel, "m4-rest");
    for ws in [&mut alice, &mut bob] {
        assert_eq!(Vec::<String>::new(), frames_before(ws, "m4-rest"));
    }
    assert_eq!(vec!["alice", "bob"], sorted_users(sut, channel));

    // Her last socket leaves: bob gets member_removed.
    leave(&mut alice, channel);
    rest_marker(sut, channel, "m5-rest");
    assert_eq!(vec![member_removed(channel, "alice")], frames_before(&mut bob, "m5-rest"));
    assert_eq!(vec!["bob"], users_when(sut, channel, |ids| ids.len() == 1));
}

/// A join on server `one` with a subscriber on server `two`, the two sharing a
/// pub/sub (see the notes of
/// `deviation_d136_presence_joiner_gets_no_member_added_for_itself_across_servers_over_redis`).
fn presence_across_servers(one: &Sut, two: &Sut) {
    let channel = &format!("presence-{}", cabby_testkit::services::unique("d136"));

    let (mut bob, _) = join(two, channel, "bob");
    assert_eq!(vec!["bob"], users_when(two, channel, |ids| !ids.is_empty()));
    rest_marker(two, channel, "m1-rest");
    assert_eq!(own_join(channel, "bob"), frames_before(&mut bob, "m1-rest"));

    let (mut alice, confirmed) = join(one, channel, "alice");
    assert!(confirmed.contains(r#"\"count\":1"#), "{confirmed}");
    client_marker(&mut alice, channel, "m2-client");
    assert_eq!(vec![member_added(channel, "alice")], frames_before(&mut bob, "m2-client"));
    rest_marker(one, channel, "m2-rest");
    assert_eq!(own_join(channel, "alice"), frames_before(&mut alice, "m2-rest"));
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m2-rest"));
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-136: on Cabby the socket whose subscription adds a user to a presence channel gets `subscription_succeeded` and no `pusher_internal:member_added` for that user; the other subscribers get one `member_added`. On Go the joining socket gets its own `member_added` too. A second socket of the same user causes no `member_added` for anyone, the users endpoint lists each user once, and `member_removed` reaches the others when the user's last socket leaves (`pusher:unsubscribe`), on both. One server, memory broker.
/// note: ordering: a client event from the joining socket marks the end of its join for the others (a socket's frames are handled in order), and a REST event after it marks it for the joining socket; before the first join's REST event the users endpoint is polled (bounded) until the user is listed
#[test]
fn deviation_d136_presence_joiner_gets_no_member_added_for_itself() {
    let sut = start(&["--broker=memory"]);
    presence_on_one_server(&sut, "presence-team");
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-136: as `deviation_d136_presence_joiner_gets_no_member_added_for_itself`, with the SQLite broker (`--broker=sqlite`, presence in memory).
/// note: not_observable on Go: AnyCable rejects --broker=sqlite.
#[test]
fn deviation_d136_presence_joiner_gets_no_member_added_for_itself_with_the_sqlite_broker() {
    cabby_testkit::sqlite_broker::rust_only();
    let dir = cabby_testkit::sqlite_broker::DataDir::new("d136");
    let path = format!("--sqlite_path={}", dir.db().display());
    let sut = start(&["--broker=sqlite", &path]);
    presence_on_one_server(&sut, "presence-team");
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-136: two servers with the memory broker and Redis pub/sub (`--pubsub=redis`); a join on one server reaches the other server's subscribers through Redis. On Cabby the joining socket gets no `member_added` for itself and the subscriber on the other server gets one; on Go the joining socket gets its own too.
/// note: ordering: as in `deviation_d136_presence_joiner_gets_no_member_added_for_itself`; presence is per server with the memory broker, so each server lists its own users
#[test]
fn deviation_d136_presence_joiner_gets_no_member_added_for_itself_across_servers_over_redis() {
    let redis = cabby_testkit::services::redis().scope("pusherd136");
    let url = format!("--redis_url={}", redis.url());
    let args = ["--broker=memory", "--pubsub=redis", url.as_str()];
    presence_across_servers(&start(&args), &start(&args));
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-136: as `deviation_d136_presence_joiner_gets_no_member_added_for_itself_across_servers_over_redis`, with NATS pub/sub (`--pubsub=nats`).
#[test]
fn deviation_d136_presence_joiner_gets_no_member_added_for_itself_across_servers_over_nats() {
    let url = format!("--nats_servers={}", cabby_testkit::services::nats().url);
    let args = ["--broker=memory", "--pubsub=nats", url.as_str()];
    presence_across_servers(&start(&args), &start(&args));
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-136: as `deviation_d136_presence_joiner_gets_no_member_added_for_itself_across_servers_over_redis`, with Postgres pub/sub (`--pubsub=postgres`, LISTEN/NOTIFY).
/// note: not_observable on Go: AnyCable rejects --pubsub=postgres.
#[test]
fn deviation_d136_presence_joiner_gets_no_member_added_for_itself_across_servers_over_postgres() {
    cabby_testkit::postgres::rust_only();
    let scope = cabby_testkit::postgres::PgScope::new("d136");
    let config = scope.config();
    let args = [
        "--broker=memory".to_owned(),
        "--pubsub=postgres".to_owned(),
        format!("--postgres_url={}", config.url),
        format!("--postgres_schema={}", config.schema),
        format!("--postgres_channel={}", config.channel),
    ];
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    presence_across_servers(&start(&args), &start(&args));
}

// --- D-143: presence shared by servers on one Redis broker -------------------------

/// The arguments of a server with the Redis broker on `scope` (Redis pub/sub, as
/// `--broker=redis` selects it) and a 2 s presence TTL.
fn redis_broker_args(scope: &cabby_testkit::services::RedisScope) -> Vec<String> {
    vec![
        "--broker=redis".to_owned(),
        format!("--redis_url={}", scope.url()),
        format!("--redis_broker_key_prefix={}", scope.prefix),
        "--redis_broker_timeout=1".to_owned(),
        "--presence_ttl=2".to_owned(),
    ]
}

fn start_on(scope: &cabby_testkit::services::RedisScope) -> Sut {
    let args = redis_broker_args(scope);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    start(&args)
}

/// The frames `ws` receives up to the first one that contains `needle` (included),
/// server pings left out; waits at most `within` in all.
fn frames_until(ws: &mut TextWs, needle: &str, within: Duration) -> Vec<String> {
    let deadline = Instant::now() + within;
    let mut frames = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let frame = ws
            .recv_text(left.max(Duration::from_millis(1)))
            .unwrap_or_else(|e| panic!("no frame with {needle:?} within {within:?} ({e:#}); got {frames:?}"));
        if frame.contains(r#""event":"pusher:ping""#) {
            continue;
        }
        let found = frame.contains(needle);
        frames.push(frame);
        if found {
            return frames;
        }
    }
}

/// Whether the Redis broker on `scope` still holds a presence session in `channel`
/// for `user` (any of their sockets).
fn redis_lists(scope: &cabby_testkit::services::RedisScope, channel: &str, user: &str) -> bool {
    let key = format!("{}:{{s:{channel}}}:prefs", scope.prefix);
    scope.command(&["HEXISTS", &key, user]).ok().and_then(|r| r.as_int()) == Some(1)
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-136: as `deviation_d136_presence_joiner_gets_no_member_added_for_itself`, with the Redis broker (`--broker=redis`, presence in Redis, D-143) on one server.
/// note: not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d136_presence_joiner_gets_no_member_added_for_itself_with_the_redis_broker() {
    cabby_testkit::redis_broker::rust_only();
    let scope = cabby_testkit::services::redis().scope("d136rb");
    let sut = start_on(&scope);
    presence_on_one_server(&sut, &format!("presence-{}", cabby_testkit::services::unique("d136")));
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: pusher/http_test.go#TestGetUsersIntegration/Get_users_from_presence_channel_with_users
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-143: two servers with the Redis broker keep one member list per presence channel: alice's `subscription_succeeded` on server one lists bob, who joined on server two (count 2); bob gets one `member_added` for alice and alice none for herself (D-136); the users endpoint of both servers lists both.
/// note: A second socket of alice on server two: `subscription_succeeded` with count 2 and no `member_added` for anyone. It unsubscribes: nothing is sent and both are still listed. Her socket on server one unsubscribes: bob gets one `member_removed` and both servers list bob only.
/// note: ordering: as in `deviation_d136_presence_joiner_gets_no_member_added_for_itself`; before alice joins, the users endpoint is polled (bounded) until bob is listed and a REST event marks his join as delivered. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_pusher_presence_is_one_list_across_servers() {
    cabby_testkit::redis_broker::rust_only();
    let scope = cabby_testkit::services::redis().scope("d143p");
    let one = start_on(&scope);
    let two = start_on(&scope);
    let channel = &format!("presence-{}", cabby_testkit::services::unique("d143"));

    let (mut bob, confirmed) = join(&two, channel, "bob");
    assert!(confirmed.contains(r#"\"count\":1"#), "{confirmed}");
    assert_eq!(vec!["bob"], users_when(&two, channel, |ids| !ids.is_empty()));
    rest_marker(&two, channel, "m1-rest");
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m1-rest"));

    let (mut alice, confirmed) = join(&one, channel, "alice");
    assert!(confirmed.contains(r#"\"count\":2"#), "server one lists bob: {confirmed}");
    assert!(confirmed.contains(r#"\"bob\":{\"name\":\"bob\"}"#), "{confirmed}");
    client_marker(&mut alice, channel, "m2-client");
    assert_eq!(vec![member_added(channel, "alice")], frames_before(&mut bob, "m2-client"));
    rest_marker(&one, channel, "m2-rest");
    assert_eq!(Vec::<String>::new(), frames_before(&mut alice, "m2-rest"));
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m2-rest"));
    assert_eq!(vec!["alice", "bob"], users_when(&one, channel, |ids| ids.len() == 2));
    assert_eq!(vec!["alice", "bob"], users_when(&two, channel, |ids| ids.len() == 2));

    // A second socket of alice, on server two: nobody gets member_added.
    let (mut alice2, confirmed) = join(&two, channel, "alice");
    assert!(confirmed.contains(r#"\"count\":2"#), "{confirmed}");
    client_marker(&mut alice2, channel, "m3-client");
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m3-client"));
    assert_eq!(Vec::<String>::new(), frames_before(&mut alice, "m3-client"));
    rest_marker(&one, channel, "m3-rest");
    for ws in [&mut alice2, &mut alice, &mut bob] {
        assert_eq!(Vec::<String>::new(), frames_before(ws, "m3-rest"));
    }
    assert_eq!(vec!["alice", "bob"], sorted_users(&one, channel));

    // That socket leaves: alice is still there, nothing is sent.
    leave(&mut alice2, channel);
    rest_marker(&two, channel, "m4-rest");
    for ws in [&mut alice, &mut bob] {
        assert_eq!(Vec::<String>::new(), frames_before(ws, "m4-rest"));
    }
    assert_eq!(vec!["alice", "bob"], sorted_users(&two, channel));

    // Her last socket leaves, on server one: bob, on server two, gets member_removed.
    leave(&mut alice, channel);
    rest_marker(&one, channel, "m5-rest");
    assert_eq!(vec![member_removed(channel, "alice")], frames_before(&mut bob, "m5-rest"));
    assert_eq!(vec!["bob"], users_when(&two, channel, |ids| ids.len() == 1));
    assert_eq!(vec!["bob"], users_when(&one, channel, |ids| ids.len() == 1));
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-143: two servers with the Redis broker and a 2 s presence TTL; alice joins on server one, which is then killed (SIGKILL, no shutdown). After the TTL bob, on server two, gets one `member_removed` for alice, and the users endpoint lists bob only; bob, still connected, is not removed.
/// note: ordering: before alice joins, the users endpoint is polled (bounded) until bob is listed and a REST event marks his join as delivered; the broker's keys are polled (bounded) until alice's presence is gone, then a REST event marks that nothing else followed. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_pusher_members_of_a_killed_server_are_removed_after_the_ttl() {
    cabby_testkit::redis_broker::rust_only();
    let scope = cabby_testkit::services::redis().scope("d143pk");
    let mut one = start_on(&scope);
    let two = start_on(&scope);
    let channel = &format!("presence-{}", cabby_testkit::services::unique("d143"));

    let (mut bob, _) = join(&two, channel, "bob");
    assert_eq!(vec!["bob"], users_when(&two, channel, |ids| !ids.is_empty()));
    rest_marker(&two, channel, "m0-rest");
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m0-rest"));
    let (mut alice, _) = join(&one, channel, "alice");
    client_marker(&mut alice, channel, "m1-client");
    assert_eq!(vec![member_added(channel, "alice")], frames_before(&mut bob, "m1-client"));

    cabby_testkit::sqlite_broker::kill_hard(&mut one);
    drop(alice);

    let removed = member_removed(channel, "alice");
    assert_eq!(vec![removed.clone()], frames_until(&mut bob, &removed, Duration::from_secs(20)));
    cabby_testkit::services::wait_until("alice's presence is gone", Duration::from_secs(20), || {
        (!redis_lists(&scope, channel, "alice")).then_some(())
    })
    .unwrap_or_else(|e| panic!("{e:#}"));
    rest_marker(&two, channel, "m2-rest");
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m2-rest"), "one member_removed");
    assert_eq!(vec!["bob"], sorted_users(&two, channel));
    assert!(redis_lists(&scope, channel, "bob"));
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-143: presence lost in Redis (the channel's presence keys deleted, as a restart without persistence would) comes back with the next touches of the sockets still connected: alice (server one) and bob (server two) are listed again, each gets one `member_added` for the other, and neither gets one for itself (D-136 for a join added again by the broker).
/// note: ordering: before alice joins, the users endpoint is polled (bounded) until bob is listed and a REST event marks his join as delivered; after the keys are deleted each socket waits (bounded) for the other's `member_added`, and a REST event afterwards marks that nothing else followed. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_pusher_presence_lost_in_redis_comes_back_without_own_member_added() {
    cabby_testkit::redis_broker::rust_only();
    let scope = cabby_testkit::services::redis().scope("d143pl");
    let one = start_on(&scope);
    let two = start_on(&scope);
    let channel = &format!("presence-{}", cabby_testkit::services::unique("d143"));

    let (mut bob, _) = join(&two, channel, "bob");
    assert_eq!(vec!["bob"], users_when(&two, channel, |ids| !ids.is_empty()));
    rest_marker(&two, channel, "m0-rest");
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m0-rest"));
    let (mut alice, _) = join(&one, channel, "alice");
    client_marker(&mut alice, channel, "m1-client");
    assert_eq!(vec![member_added(channel, "alice")], frames_before(&mut bob, "m1-client"));
    rest_marker(&one, channel, "m1-rest");
    assert_eq!(Vec::<String>::new(), frames_before(&mut alice, "m1-rest"));
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m1-rest"));

    let keys: Vec<String> = ["pinfo", "prefs", "psids", "pdl", "pout", "pdue", "pseq"]
        .iter()
        .map(|k| format!("{}:{{s:{channel}}}:{k}", scope.prefix))
        .collect();
    let mut del = vec!["DEL"];
    del.extend(keys.iter().map(String::as_str));
    scope.command(&del).expect("DEL");

    let within = Duration::from_secs(20);
    assert_eq!(vec![member_added(channel, "alice")], frames_until(&mut bob, &member_added(channel, "alice"), within));
    assert_eq!(vec![member_added(channel, "bob")], frames_until(&mut alice, &member_added(channel, "bob"), within));
    rest_marker(&two, channel, "m2-rest");
    assert_eq!(Vec::<String>::new(), frames_before(&mut alice, "m2-rest"), "no member_added for herself");
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m2-rest"), "no member_added for himself");
    assert_eq!(vec!["alice", "bob"], sorted_users(&one, channel));
}

/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_presence_(success)
/// regression-for: features/pusher-presence.testfile#scenario
/// note: Deviation D-143: a Pusher client that loses its socket on server one and subscribes again from a new socket on server two within the presence TTL (2 s) stays a member throughout: bob gets neither `member_removed` nor `member_added` for alice over two TTLs, and both servers list alice.
/// note: inherent window: 5 s of listening after the reconnect. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_pusher_reconnect_on_another_server_keeps_the_member() {
    cabby_testkit::redis_broker::rust_only();
    let scope = cabby_testkit::services::redis().scope("d143pr");
    let one = start_on(&scope);
    let two = start_on(&scope);
    let channel = &format!("presence-{}", cabby_testkit::services::unique("d143"));

    let (mut bob, _) = join(&two, channel, "bob");
    assert_eq!(vec!["bob"], users_when(&two, channel, |ids| !ids.is_empty()));
    rest_marker(&two, channel, "m0-rest");
    assert_eq!(Vec::<String>::new(), frames_before(&mut bob, "m0-rest"));
    let (mut alice, _) = join(&one, channel, "alice");
    client_marker(&mut alice, channel, "m1-client");
    assert_eq!(vec![member_added(channel, "alice")], frames_before(&mut bob, "m1-client"));

    drop(alice);
    let (_alice2, confirmed) = join(&two, channel, "alice");
    assert!(confirmed.contains(r#"\"count\":2"#), "{confirmed}");
    let until = Instant::now() + Duration::from_secs(5);
    while Instant::now() < until {
        if let Ok(frame) = bob.recv_text(until.saturating_duration_since(Instant::now()).max(Duration::from_millis(1)))
        {
            assert!(!frame.contains("member_"), "{frame}");
        }
    }
    assert_eq!(vec!["alice", "bob"], sorted_users(&one, channel));
    assert_eq!(vec!["alice", "bob"], sorted_users(&two, channel));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// note: Deviation D-252: two servers with the NATS broker and `--pusher_cache_channels`. A client that got the channel's last event (offset 3) stays subscribed while the JetStream stream is deleted, twice; the next event makes it again at offset 1 in the same epoch, and the client gets every event of the new stream, in order, whichever server it is published through. A new client gets the last one. not_observable on Go: AnyCable has no cache channels.
#[test]
fn deviation_d252_a_cache_channel_subscriber_gets_every_event_of_a_nats_stream_made_again() {
    if !cabby() {
        unimplemented!("not_observable: AnyCable has no cache channels (D-252)");
    }
    let nats = cabby_testkit::nats::NatsServer::start();
    let url = format!("--nats_servers={}", nats.url());
    let args = ["--broker=nats", "--pubsub=nats", "--pusher_cache_channels", url.as_str()];
    let servers = [start(&args), start(&args)];
    let channel = "cache-orders";
    let publish = |server: usize, name: &str| {
        let payload = json!({"name": name, "channel": channel, "data": "{}"}).to_string().into_bytes();
        let target = signed_target("POST", &events_path(), KEY, SECRET, &now_timestamp(), Some(&payload));
        assert_eq!(200, api(&servers[server], "POST", &target, &payload).status);
    };
    let event = |name: &str| format!(r#"{{"event":"{name}","data":"{{}}","channel":"{channel}"}}"#);
    let join = || {
        let (mut ws, _) = connect(&servers[0]);
        subscribe(&mut ws, json!({"channel": channel}));
        let confirmed = recv(&mut ws);
        assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
        ws
    };

    for name in ["one", "two", "three"] {
        publish(0, name);
    }
    let mut ws = join();
    assert_eq!(event("three"), recv(&mut ws));
    for round in ["a", "b"] {
        nats.delete_history_stream(channel);
        for n in 1..=4 {
            let name = format!("{round}{n}");
            publish(n % 2, &name);
            assert_eq!(event(&name), recv(&mut ws));
        }
    }
    assert_eq!(event("b4"), recv(&mut join()), "the last event");
}
