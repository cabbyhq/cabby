//! User authentication (D-251).

use tungstenite::protocol::frame::coding::CloseCode;

use super::*;
use crate::pusher::users::{self, UserSubscription};

const ADA: &str = r#"{"id":"42","user_info":{"name":"Ada <a&b>"}}"#;
const REJECTED: &str = r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#;

impl App {
    fn sign_user(&self, sid: &str, user_data: &str) -> String {
        let verifier = Verifier::new(&self.conf.app_key, &self.conf.secret);
        format!("{}:{}", self.conf.app_key, verifier.sign(&format!("{sid}::user::{user_data}")))
    }

    /// Sends a signed `pusher:signin`.
    fn send_signin(&self, ws: &mut Client, sid: &str, user_data: &str) {
        let data = json!({"auth": self.sign_user(sid, user_data), "user_data": user_data});
        send(ws, &json!({"event": "pusher:signin", "data": data}).to_string());
    }

    /// A client signed in with `user_data`, and its socket id.
    pub(super) fn signed_in(&self, user_data: &str) -> (Client, String) {
        let (mut ws, sid) = self.connect();
        self.send_signin(&mut ws, &sid, user_data);
        assert_eq!(user_data, signed_in_as(&recv(&mut ws)));
        (ws, sid)
    }

    /// A signed `POST /apps/<id><path>`. The signature covers the decoded `path`.
    fn post(&self, path: &str, body: &str) -> (u16, String) {
        let path = format!("/apps/my-test-id{path}");
        let decoded = String::from_utf8(server::percent_decode(&path)).unwrap();
        let target = signed_target(&self.conf, "POST", &decoded, Some(body.as_bytes()));
        self.api("POST", &target.replacen(&decoded, &path, 1), body.as_bytes())
    }

    fn terminate(&self, user: &str) {
        assert_eq!((200, "{}".into()), self.post(&format!("/users/{user}/terminate_connections"), "{}"));
    }

    /// Subscribes `ws` to the public channel `marks`.
    fn mark(&self, ws: &mut Client) {
        assert!(self.subscribe(ws, "", "marks", None).contains("subscription_succeeded"));
    }

    /// Sends an event to `marks`: the next one each of `clients` gets, so
    /// they were sent nothing else before.
    fn assert_nothing_before_mark(&self, clients: &mut [&mut Client]) {
        self.trigger("marks", "mark");
        for ws in clients {
            assert_eq!(r#"{"event":"mark","data":"{}","channel":"marks"}"#, recv(ws));
        }
    }
}

/// The `user_data` of a `pusher:signin_success`, read as pusher-js reads it.
fn signed_in_as(frame: &str) -> String {
    let frame: Value = serde_json::from_str(frame).unwrap();
    assert_eq!("pusher:signin_success", frame["event"], "{frame}");
    let data: Value = serde_json::from_str(frame["data"].as_str().unwrap()).unwrap();
    data["user_data"].as_str().unwrap().to_owned()
}

/// Reads up to the close frame, whose code is 4009: the `pusher:error` before it.
fn refused(ws: &mut Client) -> String {
    let error: Value = serde_json::from_str(&recv(ws)).unwrap();
    assert_eq!((&json!("pusher:error"), &json!(4009)), (&error["event"], &error["data"]["code"]), "{error}");
    loop {
        match ws.read().expect("a close frame") {
            tungstenite::Message::Close(Some(close)) => {
                assert_eq!(CloseCode::Library(4009), close.code);
                return error["data"]["message"].as_str().unwrap().to_owned();
            }
            tungstenite::Message::Ping(_) => {}
            other => panic!("unexpected frame {other:?}"),
        }
    }
}

/// An event on the channel of the user `id`, as the client gets it.
fn user_event(id: &str, name: &str) -> String {
    format!(r##"{{"event":"{name}","data":"{{}}","channel":"#server-to-user-{id}"}}"##)
}

#[test]
fn deviation_d251_a_signed_in_client_gets_the_users_events() {
    let app = app();
    let (mut ws, sid) = app.connect();
    app.send_signin(&mut ws, &sid, r#"{"id":"42"}"#);
    assert_eq!(
        r#"{"event":"pusher:signin_success","data":"{\"user_data\":\"{\\\"id\\\":\\\"42\\\"}\"}"}"#,
        recv(&mut ws)
    );
    // pusher-js subscribes to the user's channel once signed in.
    let confirmed =
        r##"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"#server-to-user-42"}"##;
    assert_eq!(confirmed, app.subscribe(&mut ws, &sid, "#server-to-user-42", None));

    let (mut second, _) = app.signed_in(ADA);
    let (mut other, _) = app.signed_in(r#"{"id":"4"}"#);
    let (mut anonymous, _) = app.connect();
    app.mark(&mut other);
    app.mark(&mut anonymous);

    assert_eq!((200, "{}".into()), app.post("/users/42/events", r#"{"name":"direct","data":"{}"}"#));
    // What pusher-http-node's `sendToUser` posts.
    let sent = r##"{"name":"sent","data":"{}","channels":["#server-to-user-42"]}"##;
    assert_eq!((200, "{}".into()), app.post("/events", sent));
    let batch = r##"{"batch":[{"name":"batched","data":"{}","channel":"#server-to-user-42"}]}"##;
    assert_eq!((200, "{}".into()), app.post("/batch_events", batch));
    for name in ["direct", "sent", "batched"] {
        assert_eq!(user_event("42", name), recv(&mut ws), "once, though subscribed twice");
        assert_eq!(user_event("42", name), recv(&mut second));
    }

    // Except the socket named, as for any channel.
    let except = json!({"name": "except", "data": "{}", "socket_id": sid}).to_string();
    assert_eq!(200, app.post("/users/42/events", &except).0);
    assert_eq!(user_event("42", "except"), recv(&mut second));
    app.mark(&mut ws);
    app.assert_nothing_before_mark(&mut [&mut ws, &mut other, &mut anonymous]);
}

#[test]
fn deviation_d251_user_ids_are_percent_decoded() {
    let app = app();
    for (id, path) in [("a b", "a%20b"), ("a/b", "a%2Fb"), ("a/events", "a%2Fevents"), ("\u{e9}+", "%C3%A9+")] {
        let (mut ws, _) = app.signed_in(&json!({ "id": id }).to_string());
        assert_eq!(200, app.post(&format!("/users/{path}/events"), r#"{"name":"e","data":"{}"}"#).0);
        assert_eq!(user_event(id, "e"), recv(&mut ws));
        app.terminate(path);
        assert_eq!("remote", refused(&mut ws));
    }
}

#[test]
fn deviation_d251_a_sign_in_that_does_not_verify_closes_the_connection() {
    let app = app();
    let refusal = |data: &dyn Fn(&str) -> Value| {
        let (mut ws, sid) = app.connect();
        send(&mut ws, &json!({"event": "pusher:signin", "data": data(&sid)}).to_string());
        refused(&mut ws)
    };
    let signed =
        |user_data: &str| refusal(&|sid| json!({"auth": app.sign_user(sid, user_data), "user_data": user_data}));

    let missing = "Connection is unauthorized: user_data is missing";
    assert_eq!(missing, refusal(&|_| Value::Null));
    assert_eq!(missing, refusal(&|_| json!("text")));
    assert_eq!(missing, refusal(&|_| json!({"auth": "a", "user_data": {"id": "42"}})));
    assert_eq!(missing, signed(""));

    let invalid = "Connection is unauthorized: invalid signature";
    assert_eq!(invalid, refusal(&|_| json!({"user_data": ADA})));
    assert_eq!(invalid, refusal(&|_| json!({"auth": 1, "user_data": ADA})));
    assert_eq!(invalid, refusal(&|_| json!({"auth": app.sign_user("1.1", ADA), "user_data": ADA})), "another socket");
    assert_eq!(invalid, refusal(&|sid| json!({"auth": app.sign_user(sid, ADA), "user_data": r#"{"id":"1"}"#})));

    let malformed = "Connection is unauthorized: user_data must be a JSON object with a non-empty string id";
    let deep = format!(r#"{{"id":"42","x":{}{}}}"#, "[".repeat(200), "]".repeat(200));
    for user_data in ["{", "null", "[]", r#""42""#, "{}", r#"{"id":""}"#, r#"{"id":42}"#, r#"{"ID":"42"}"#, &deep] {
        assert_eq!(malformed, signed(user_data), "{user_data}");
    }

    // Not even a sign-in that verifies may name a channel that is no string.
    let sign_in_on = |channel: Value| {
        let (mut ws, sid) = app.connect();
        let data = json!({"auth": app.sign_user(&sid, ADA), "user_data": ADA});
        send(&mut ws, &json!({"event": "pusher:signin", "channel": channel, "data": data}).to_string());
        ws
    };
    for channel in [json!(123), json!(false), json!(["a"]), json!({})] {
        assert_eq!("Connection is unauthorized: channel must be a string", refused(&mut sign_in_on(channel)));
    }
    for channel in [Value::Null, json!("a")] {
        assert_eq!(ADA, signed_in_as(&recv(&mut sign_in_on(channel))));
    }

    let reasons = app.metrics.labeled_counter(crate::node::METRICS_DISCONNECTS).unwrap();
    let failed = reasons.series().find(|(reason, _)| *reason == "auth_failed").unwrap().1.value();
    assert_eq!(21, failed);
}

#[test]
fn deviation_d251_an_empty_secret_signs_nobody_in() {
    let mut app = app();
    app.conf.secret.clear();
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    let handler = websocket_handler(app.node.clone(), &app.conf, &ws::Config::new(), None, 15);
    server.setup_handler(&app.conf.websocket_path(), handler);
    app.addr = start(&server);
    app._server = server;
    let (mut ws, sid) = app.connect();
    app.send_signin(&mut ws, &sid, ADA);
    assert_eq!("Connection is unauthorized: invalid signature", refused(&mut ws));
}

#[test]
fn deviation_d251_a_connection_has_one_user() {
    let app = app();
    let (mut ws, sid) = app.signed_in(ADA);
    let again = r#"{"id":"42","user_info":{"name":"Ada L."}}"#;
    app.send_signin(&mut ws, &sid, again);
    assert_eq!(again, signed_in_as(&recv(&mut ws)));
    app.post("/users/42/events", r#"{"name":"once","data":"{}"}"#);
    assert_eq!(user_event("42", "once"), recv(&mut ws));

    app.send_signin(&mut ws, &sid, r#"{"id":"7"}"#);
    assert_eq!("Connection is unauthorized: already signed in as another user", refused(&mut ws));
    crate::node::test_support::wait_until("the session is gone", || app.node.size() == 0);
    assert_eq!(0, app.node.hub().streams_size(), "no stream of either user");
}

/// A client that unsubscribes from the user's channel gets no more events
/// until it subscribes again; it stays signed in.
#[test]
fn deviation_d251_the_users_channel_can_be_left_and_joined_again() {
    let app = app();
    let (mut ws, sid) = app.signed_in(ADA);
    send(&mut ws, r##"{"event":"pusher:unsubscribe","data":{"channel":"#server-to-user-42"}}"##);
    app.mark(&mut ws);
    app.post("/users/42/events", r#"{"name":"missed","data":"{}"}"#);
    app.assert_nothing_before_mark(&mut [&mut ws]);
    assert!(app.subscribe(&mut ws, &sid, "#server-to-user-42", None).contains("subscription_succeeded"));
    app.post("/users/42/events", r#"{"name":"back","data":"{}"}"#);
    assert_eq!(user_event("42", "back"), recv(&mut ws));
}

#[test]
fn deviation_d251_only_a_sign_in_subscribes_to_a_users_events() {
    let streams = cabby_core::streams::Config { public: true, ..cabby_core::streams::Config::new() };
    let app = app_with_pubsub(&streams);
    let stream = users::stream("42");
    let (mut other, other_id) = app.signed_in(r#"{"id":"7"}"#);
    let (mut anonymous, anonymous_id) = app.connect();
    for channel in ["#server-to-user-42", "#server-to-user-", &stream] {
        assert_eq!(REJECTED, app.subscribe(&mut other, &other_id, channel, None), "{channel}");
        assert_eq!(REJECTED, app.subscribe(&mut anonymous, &anonymous_id, channel, None), "{channel}");
    }

    // Action Cable, SSE and Durable Streams subscribe through the node; so
    // does an application whose channel streams from it.
    let node = &app.node;
    let cable = crate::node::Session::new(node, Arc::new(Discard), "/cable", None, "cable-1", Vec::new());
    node.authenticated(&cable, "cable-1");
    let subscribe = |stream: &str| {
        let identifier = json!({"channel": "$pubsub", "stream_name": stream}).to_string();
        let msg = Message { command: "subscribe".into(), identifier, ..Default::default() };
        node.subscribe(&cable, &msg).unwrap().unwrap()
    };
    assert_eq!(Status::Success, subscribe("orders").status);
    for reserved in [&stream, "#server-to-user-42", "#server-to-user-"] {
        let rejected = subscribe(reserved);
        assert_eq!((Status::Failure, true), (rejected.status, rejected.streams.is_empty()), "{reserved}");
        // GraphQL's direct streams.
        assert!(!node.subscribe_stream(&cable, "op", reserved.to_owned()), "{reserved}");
    }
    // A client cannot make the command up.
    for data in [None, Some(MessageData::Json(json!({"stream": stream})))] {
        let msg = Message { command: users::USER_COMMAND.into(), data, ..Default::default() };
        let answer = NodeExecutor::handle_command(node.as_ref(), &cable, &msg);
        assert_eq!(Err(NodeError("unknown command: pusher_user".into())), answer);
    }

    // No REST event names the stream.
    let single = json!({"name": "e", "data": "{}", "channel": stream}).to_string();
    let several = json!({"name": "e", "data": "{}", "channels": ["marks", stream]}).to_string();
    let nobody = r##"{"name":"e","data":"{}","channel":"#server-to-user-"}"##;
    let (mut user, _) = app.signed_in(ADA);
    app.mark(&mut user);
    for body in [&single, &several, nobody] {
        assert_eq!((400, "Invalid channel".into()), app.post("/events", body));
        assert_eq!((400, "Invalid channel".into()), app.post("/batch_events", &format!(r#"{{"batch":[{body}]}}"#)));
    }
    app.assert_nothing_before_mark(&mut [&mut user]);

    // Nor do the channel queries show it.
    let target = signed_target(&app.conf, "GET", "/apps/my-test-id/channels", None);
    assert_eq!((200, r#"{"channels":{"marks":{}}}"#.into()), app.api("GET", &target, b""));
}

#[test]
fn deviation_d251_terminating_a_user_closes_its_connections_on_every_node() {
    let (a, b) = (app(), app());
    a.link(&b);
    let (mut here, _) = a.signed_in(ADA);
    let (mut there, _) = b.signed_in(ADA);
    let (mut other, _) = b.signed_in(r#"{"id":"4"}"#);
    let (mut anonymous, _) = b.connect();
    let cable = crate::node::Session::new(&b.node, Arc::new(Discard), "/cable", None, "c", Vec::new());
    b.node.authenticated(&cable, r#"{"user":"42"}"#);
    b.mark(&mut other);
    b.mark(&mut anonymous);

    a.post("/users/42/events", r#"{"name":"everywhere","data":"{}"}"#);
    for ws in [&mut here, &mut there] {
        assert_eq!(user_event("42", "everywhere"), recv(ws));
    }
    a.terminate("42");
    assert_eq!("remote", refused(&mut here));
    assert_eq!("remote", refused(&mut there));
    b.assert_nothing_before_mark(&mut [&mut other, &mut anonymous]);
    assert!(!cable.is_closed());

    // The user may sign in again, on a new connection.
    a.signed_in(ADA);
    b.signed_in(ADA);
}

/// The user's connections to the node asked end at once while pub/sub
/// carries nothing, and one that signs in later is refused; the command
/// does not reach the other node.
#[test]
fn deviation_d251_a_termination_needs_no_pubsub_here() {
    let (a, b) = (app(), app());
    a.link(&b);
    let (mut here, _) = a.signed_in(ADA);
    let (mut late, late_id) = a.connect();
    let (mut there, _) = b.signed_in(ADA);
    b.mark(&mut there);
    a.pubsub.down.store(true, std::sync::atomic::Ordering::SeqCst);
    a.terminate("42");
    assert_eq!("remote", refused(&mut here));
    a.send_signin(&mut late, &late_id, ADA);
    assert_eq!("remote", refused(&mut late));
    b.assert_nothing_before_mark(&mut [&mut there]);
    // The user may connect again at once.
    a.signed_in(ADA);
}

/// A sign-in for a socket connected before its user was disconnected comes
/// too late, on every node: the application signed it before that, or while
/// it was carried out.
#[test]
fn deviation_d251_a_sign_in_that_a_termination_overtook_is_refused() {
    let (a, b) = (app(), app());
    a.link(&b);
    let (mut here, here_id) = a.connect();
    let (mut there, there_id) = b.connect();
    let (mut other, other_id) = b.connect();
    a.terminate("42");
    a.send_signin(&mut here, &here_id, ADA);
    b.send_signin(&mut there, &there_id, ADA);
    assert_eq!("remote", refused(&mut here));
    assert_eq!("remote", refused(&mut there));
    b.send_signin(&mut other, &other_id, r#"{"id":"4"}"#);
    assert_eq!(r#"{"id":"4"}"#, signed_in_as(&recv(&mut other)));
}

/// Sign-ins and a termination at the same time: each connection is refused
/// or closed, whichever comes first.
#[test]
fn deviation_d251_no_sign_in_outlives_a_concurrent_termination() {
    let app = app();
    for _ in 0..10 {
        let mut clients: Vec<_> = (0..4).map(|_| app.connect()).collect();
        std::thread::scope(|scope| {
            scope.spawn(|| app.terminate("42"));
            for (ws, sid) in &mut clients {
                scope.spawn(|| app.send_signin(ws, sid, ADA));
            }
        });
        for (ws, _) in &mut clients {
            let closed = loop {
                match ws.read().expect("a close frame") {
                    tungstenite::Message::Close(close) => break close.unwrap().code,
                    _ => continue,
                }
            };
            assert_eq!(CloseCode::Library(4009), closed);
        }
    }
}

#[test]
fn deviation_d251_the_limits_of_a_connection_apply() {
    let limited = |config| configured_app(&ws::Config::new(), None, "", config, 15);
    let refusal = |why: &str| {
        let data = json!({"type": "LimitReached", "error": why, "status": 429});
        json!({"event": "pusher:subscription_error", "data": data, "channel": "#server-to-user-42"})
    };
    let read = |ws: &mut Client| {
        let mut frame: Value = serde_json::from_str(&recv(ws)).unwrap();
        frame["data"] = serde_json::from_str(frame["data"].as_str().unwrap()).unwrap();
        frame
    };

    // pusher-js waits for an answer to its sign-in, or for the close.
    let app = limited(crate::node::Config { max_subscriptions_per_session: 1, ..crate::node::Config::new() });
    let (mut ws, sid) = app.connect();
    app.mark(&mut ws);
    app.send_signin(&mut ws, &sid, ADA);
    assert_eq!("Connection is unauthorized: too many subscriptions", refused(&mut ws));

    // The user's channel counts as one subscription, which can be given up.
    let (mut ws, sid) = app.signed_in(ADA);
    assert!(app.subscribe(&mut ws, &sid, "#server-to-user-42", None).contains("subscription_succeeded"));
    assert!(app.subscribe(&mut ws, &sid, "marks", None).contains("too many subscriptions"));
    send(&mut ws, r##"{"event":"pusher:unsubscribe","data":{"channel":"#server-to-user-42"}}"##);
    app.mark(&mut ws);
    app.send_subscribe(&mut ws, &sid, "#server-to-user-42", None);
    assert_eq!(refusal("too many subscriptions"), read(&mut ws));

    // The sign-in and the subscription pusher-js makes after it cost no
    // token, once: a client that repeats them pays for each.
    let config = crate::node::Config { client_command_rate: 1, client_command_burst: 1, ..crate::node::Config::new() };
    let app = limited(config);
    let (mut ws, sid) = app.connect();
    app.mark(&mut ws);
    app.send_signin(&mut ws, &sid, ADA);
    assert_eq!(ADA, signed_in_as(&recv(&mut ws)));
    assert!(app.subscribe(&mut ws, &sid, "#server-to-user-42", None).contains("subscription_succeeded"));
    app.send_subscribe(&mut ws, &sid, "#server-to-user-42", None);
    assert_eq!(refusal("rate limited"), read(&mut ws));
    app.send_signin(&mut ws, &sid, ADA);
    assert_eq!(refusal("rate limited"), read(&mut ws));
}

/// A client signed in may leave `channel_data` out: it joins a presence
/// channel as its user, with a signature of the channel only.
#[test]
fn deviation_d251_a_signed_in_client_joins_presence_channels_as_its_user() {
    let app = app();
    let presence = |frame: String| -> Value {
        let frame: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!("pusher_internal:subscription_succeeded", frame["event"], "{frame}");
        serde_json::from_str::<Value>(frame["data"].as_str().unwrap()).unwrap()["presence"].take()
    };
    let (mut watcher, watcher_id) = app.connect();
    let explicit = Some(r#"{"user_id":"7","user_info":{"name":"Eve"}}"#);
    app.subscribe(&mut watcher, &watcher_id, "presence-room", explicit);

    let (mut ada, ada_id) = app.signed_in(ADA);
    let members = presence(app.subscribe(&mut ada, &ada_id, "presence-room", None));
    assert_eq!(json!({"7": {"name": "Eve"}, "42": {"name": "Ada <a&b>"}}), members["hash"]);
    let added: Value = serde_json::from_str(&recv(&mut watcher)).unwrap();
    assert_eq!("pusher_internal:member_added", added["event"]);
    let added: Value = serde_json::from_str(added["data"].as_str().unwrap()).unwrap();
    assert_eq!(json!({"user_id": "42", "user_info": {"name": "Ada <a&b>"}}), added);

    // `channel_data`, when given, says who joins, and is what is signed.
    let members = presence(app.subscribe(&mut ada, &ada_id, "presence-other", explicit));
    assert_eq!(json!({"7": {"name": "Eve"}}), members["hash"]);
    app.send_subscribe_signed_for(&mut ada, &ada_id, "presence-third", None, explicit);
    assert_eq!(REJECTED, recv(&mut ada));
    app.send_subscribe_signed_for(&mut ada, "1.1", "presence-third", None, None);
    assert_eq!(REJECTED, recv(&mut ada), "signed for another socket");

    // A user without `user_info`, and a client not signed in.
    let (mut plain, plain_id) = app.signed_in(r#"{"id":"9"}"#);
    let members = presence(app.subscribe(&mut plain, &plain_id, "presence-plain", None));
    assert_eq!(json!({"9": null}), members["hash"]);
    let (mut anonymous, anonymous_id) = app.connect();
    assert_eq!(REJECTED, app.subscribe(&mut anonymous, &anonymous_id, "presence-room", None));
}

/// No event for a user is kept, whoever publishes it and under which name.
#[test]
fn deviation_d251_the_users_events_are_not_kept() {
    use cabby_core::broker::{NoopObserver, SqliteBroker, SqliteOptions, SystemClock};
    struct TempDir(std::path::PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let dir = TempDir(std::env::temp_dir().join(format!("cabby-users-{}", cabby_core::utils::nanoid(12))));
    std::fs::create_dir(&dir.0).unwrap();
    let options = SqliteOptions::new(dir.0.join("cabby.db"));
    let (clock, observer) = (Arc::new(SystemClock), Arc::new(NoopObserver));
    let broker =
        Arc::new(SqliteBroker::open(None, None, &core_broker::Config::new(), &options, clock, observer).unwrap());
    broker.start().unwrap();
    let node = Node::new(crate::node::Config::new(), Vec::new());
    node.set_broker(broker.clone());

    let message = |stream: &str| StreamMessage { stream: stream.into(), data: "{}".into(), ..Default::default() };
    for stream in [&users::stream("42"), "#server-to-user-42", "orders"] {
        node.handle_stream_message(message(stream)).unwrap();
        node.handle_broadcast(&gojson::to_vec(&message(stream))).unwrap();
        node.handle_broadcast(&gojson::to_vec(&json!([{"stream": stream, "data": "{}"}]))).unwrap();
    }
    broker.shutdown().unwrap();
    let db = rusqlite::Connection::open(&options.path).unwrap();
    let mut kept = db.prepare("SELECT stream, count(*) FROM history GROUP BY stream").unwrap();
    let kept = kept.query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    assert_eq!(vec![("orders".to_owned(), 3)], kept.collect::<Result<Vec<(String, i64)>, _>>().unwrap());
}

#[test]
fn deviation_d251_user_requests_are_checked() {
    let (conf, api, recorded) = rest_api(|c| c.max_body_size = 64);
    let post = |path: &str, body: &[u8]| {
        let decoded = server::percent_decode(path);
        let query = signed_target(&conf, "POST", "", Some(body));
        let query = query.trim_start_matches('?').split("&auth_signature=").next().unwrap();
        let signed = [b"POST\n", decoded.as_slice(), b"\n", query.as_bytes()].concat();
        let signature = Verifier::new(&conf.app_key, &conf.secret).sign_bytes(&signed);
        call(&api, "POST", &format!("{path}?{query}&auth_signature={signature}"), body)
    };
    let events = "/apps/app/users/42/events";
    let terminate = "/apps/app/users/42/terminate_connections";
    let event: &[u8] = br#"{"name":"e","data":"{}"}"#;

    assert_eq!((200, "{}".into()), post(events, event));
    let unprocessable: [&[u8]; 7] =
        [b"", b"null", b"[]", b"{", br#"{"data":"{}"}"#, br#"{"name":"","data":"{}"}"#, br#"{"name":"e","data":{}}"#];
    for body in unprocessable {
        assert_eq!(422, post(events, body).0, "{}", String::from_utf8_lossy(body));
    }
    assert_eq!(413, post(events, &[b' '; 65]).0);
    assert_eq!((200, "{}".into()), post(terminate, b"{}"));

    for (path, body) in [(events, event), (terminate, b"{}")] {
        let signed = signed_target(&conf, "POST", path, Some(body));
        assert_eq!(401, call(&api, "POST", &signed, b"other").0, "body_md5 of another body");
        assert_eq!(401, call(&api, "POST", &format!("{signed}0"), body).0, "another signature");
        assert_eq!(401, call(&api, "POST", &signed_target(&conf, "POST", path, None), body).0, "no body_md5");
        assert_eq!(401, call(&api, "POST", path, body).0, "unsigned");
        assert_eq!(404, call(&api, "GET", &signed_target(&conf, "GET", path, None), b"").0);
    }
    for path in
        ["users//events", "users/events", "users/42", "users/42/", "users/42/more", "users//terminate_connections"]
    {
        assert_eq!(404, post(&format!("/apps/app/{path}"), event).0, "{path}");
    }
    for action in ["events", "terminate_connections"] {
        let answer = post(&format!("/apps/app/users/%ff/{action}"), event);
        assert_eq!((400, "Invalid user id".into()), answer, "{action}");
    }

    let recorded = recorded.0.lock().unwrap();
    let recorded: Vec<Value> = recorded.iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
    let data = r#"{"event":"e","data":"{}"}"#;
    let published = json!({"stream": users::stream("42"), "data": data, "meta": {"transient": true}});
    let identifier = r#"{"$pusher_user":"42"}"#;
    let disconnect = json!({"command": "disconnect", "payload": {"identifier": identifier, "reconnect": false}});
    assert_eq!(vec![published, disconnect], recorded);
}

/// A termination that is not delivered, or that the broker cannot keep, is
/// answered as other remote disconnects are.
#[test]
fn deviation_d251_a_termination_that_fails_is_not_a_success() {
    struct Failing(Undelivered);
    impl BroadcastHandler for Failing {
        fn handle_broadcast(&self, _: &[u8]) -> Result<(), BroadcastError> {
            unreachable!("a termination is acknowledged")
        }
        fn handle_pubsub(&self, _: &[u8]) {}
        fn handle_acknowledged(&self, _: &[u8]) -> Result<(), Undelivered> {
            Err(self.0.clone())
        }
    }
    let path = "/apps/app/users/42/terminate_connections";
    for (status, why) in [(501, Undelivered::Failed("x".into())), (503, Undelivered::NotKept("x".into()))] {
        let (conf, mut api, _) = rest_api(|_| {});
        api.handler = Arc::new(Failing(why));
        let target = signed_target(&conf, "POST", path, Some(b"{}"));
        assert_eq!((status, String::new()), call(&api, "POST", &target, b"{}"));
    }
}

#[test]
fn deviation_d251_the_signature_is_not_shown() {
    let data = json!({"auth": "key:signature", "user_data": ADA});
    let msg = Encoder::new().decode_message(json!({"event": "pusher:signin", "data": data}).to_string().as_bytes());
    let msg = msg.unwrap();
    let signin = msg.data.as_ref().and_then(|d| d.downcast_ref::<PusherSigninData>()).unwrap();
    assert_eq!("key:signature", signin.auth);
    let command = UserSubscription::message("42", Some(ADA.into()), SentFrame::text("{}"));
    use cabby_core::logger::LogValuer as _;
    for shown in [
        format!("{signin:?}"),
        format!("{msg:?}"),
        format!("{:?}", msg.log_value()),
        format!("{:?}", command.log_value()),
    ] {
        assert!(!shown.contains("signature") && !shown.contains("Ada"), "{shown}");
    }
}
