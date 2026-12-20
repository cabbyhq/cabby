//! D-249 on the main listener, using the runner's router and memory broker.
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Mutex, mpsc as sync_mpsc};

use cabby_core::common::{
    ConnectResult, Controller, ControllerError, Outcome, SessionEnv, StreamMessage, confirmation_message,
};
use cabby_core::utils::MessageVerifier;
use tungstenite::{ClientRequestBuilder, Message as Frame, WebSocket};

use super::*;
use crate::cli::{Runner, RunnerOption, new_config_from_cli};
use crate::node::test_support::wait_until;
use crate::server::tests::support;

#[derive(Default)]
struct App {
    calls: Mutex<Vec<Value>>,
    /// The data of each `perform`, as it came.
    performed: Mutex<Vec<String>>,
    perform_gate: Mutex<Option<sync_mpsc::Receiver<()>>>,
    unsubscribe_gate: Mutex<Option<sync_mpsc::Receiver<()>>>,
}

/// A result whose numbers and strings a JSON value would not write back as
/// they are.
const NUMBERS: &str = r#"{ "more": MORE, "result": {"data": {"price": 1.50, "id": 12345678901234567890123, "e": 1E2, "html": "<&>\u2028"}} }"#;
const NUMBERS_PAYLOAD: &str =
    "{\"data\":{\"e\":1e+2,\"html\":\"<&>\u{2028}\",\"id\":12345678901234567890123,\"price\":1.50}}";

fn pause(gate: &Mutex<Option<sync_mpsc::Receiver<()>>>) -> sync_mpsc::Sender<()> {
    let (tx, rx) = sync_mpsc::channel();
    *gate.lock().unwrap() = Some(rx);
    tx
}

fn wait_for_release(gate: &Mutex<Option<sync_mpsc::Receiver<()>>>) {
    let rx = gate.lock().unwrap().take();
    if let Some(rx) = rx {
        let _ = rx.recv_timeout(Duration::from_secs(10));
    }
}

fn success<T>(value: T) -> Outcome<T> {
    Outcome { result: Some(value), error: None }
}

impl Controller for App {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn authenticate(&self, _: &str, env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        let headers = env.unwrap().headers.clone().unwrap_or_default();
        self.calls.lock().unwrap().push(json!(["connect", headers.as_ref()]));
        let status = match headers.get("authorization").map(String::as_str) {
            Some("deny") => Status::Failure,
            Some("fail") => return Outcome { result: None, error: Some(ControllerError::new("offline")) },
            _ => Status::Success,
        };
        success(ConnectResult {
            status,
            identifier: "{}".into(),
            disconnect_interest: 1,
            transmissions: vec![r#"{"type":"welcome"}"#.into()],
            ..Default::default()
        })
    }
    fn subscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, id: &str) -> Outcome<CommandResult> {
        let channel: Value = serde_json::from_str(id).unwrap();
        self.calls.lock().unwrap().push(json!(["subscribe", channel]));
        let status = if channel["id"] == "reject" { Status::Failure } else { Status::Success };
        success(CommandResult { status, transmissions: vec![confirmation_message(id)], ..Default::default() })
    }
    fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, id: &str, data: &str) -> Outcome<CommandResult> {
        let action: Value = serde_json::from_str(data).unwrap();
        self.calls.lock().unwrap().push(json!(["perform", action]));
        self.performed.lock().unwrap().push(data.to_owned());
        wait_for_release(&self.perform_gate);
        let response = match action["query"].as_str().unwrap() {
            "fail" => return Outcome { result: None, error: Some(ControllerError::new("offline")) },
            "placeholder" => json!({"result":{"data":null},"more":true}),
            "once" => json!({"result":{"data":1},"more":false}),
            "raw" => json!({"data":2,"errors":[{"message":"partial"}]}),
            "numbers" => {
                return success(CommandResult {
                    streams: vec!["events".into()],
                    transmissions: vec![NUMBERS.replace("MORE", "true")],
                    ..Default::default()
                });
            }
            _ => json!({"identifier":id,"message":{"result":{"data":0},"more":true}}),
        };
        success(CommandResult {
            streams: vec!["events".into()],
            transmissions: vec![response.to_string()],
            ..Default::default()
        })
    }
    fn unsubscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, id: &str) -> Outcome<CommandResult> {
        let channel: Value = serde_json::from_str(id).unwrap();
        self.calls.lock().unwrap().push(json!(["unsubscribe", channel]));
        wait_for_release(&self.unsubscribe_gate);
        if channel["id"] == "offline" {
            return Outcome { result: None, error: Some(ControllerError::new("offline")) };
        }
        success(CommandResult { status: Status::Success, ..Default::default() })
    }
    fn disconnect(&self, _: &str, _: Option<&SessionEnv>, _: &str, subs: &[String]) -> Result<(), ControllerError> {
        self.calls.lock().unwrap().push(json!(["disconnect", subs]));
        Ok(())
    }
}

struct Served {
    _port: cabby_bench::ports::Port,
    addr: SocketAddr,
    runner: Runner,
    app: Arc<App>,
    path: String,
}

type Socket = WebSocket<TcpStream>;

impl Served {
    fn start(args: &[&str]) -> Self {
        let port = cabby_bench::ports::reserve();
        let addr = SocketAddr::from(([127, 0, 0, 1], port.get()));
        let main = format!("--port={}", port.get());
        let broadcast = format!("--http_broadcast_port={}", port.get());
        let mut flags = vec![
            "cabby",
            "--ignore-config-path",
            "--host=127.0.0.1",
            &main,
            &broadcast,
            "--broadcast_adapter=http",
            "--broker=memory",
        ];
        flags.extend_from_slice(args);
        let (config, _) = new_config_from_cli(&flags, &Default::default(), vec![]).unwrap();
        let app = Arc::new(App::default());
        let controller = app.clone();
        let path = config.graphql.path.clone();
        let mut runner = Runner::new(
            config,
            vec![
                RunnerOption::Name("Cabby".into()),
                RunnerOption::Controller(Box::new(move |_, _| Ok(controller))),
                RunnerOption::DefaultBroker,
                RunnerOption::DefaultSubscriber,
                RunnerOption::DefaultBroadcaster,
            ],
        )
        .unwrap();
        runner.start_serving().unwrap();
        Self { _port: port, addr, runner, app, path }
    }

    fn socket(&self) -> Socket {
        let uri = format!("ws://{}{}", self.addr, self.path).parse().unwrap();
        let req = ClientRequestBuilder::new(uri).with_header("Sec-WebSocket-Protocol", PROTOCOL);
        let (ws, res) = tungstenite::client(req, support::connect(self.addr)).unwrap();
        assert_eq!(PROTOCOL, res.headers()["Sec-WebSocket-Protocol"]);
        ws
    }

    fn open(&self) -> Socket {
        let mut ws = self.socket();
        write_json(&mut ws, json!({"type":"connection_init"}));
        assert_eq!(read_json(&mut ws), json!({"type":"connection_ack"}));
        ws
    }

    fn publish(&self, value: Value) {
        self.runner
            .node()
            .unwrap()
            .broker()
            .handle_broadcast(&StreamMessage { stream: "events".into(), data: value.to_string(), ..Default::default() })
            .unwrap();
    }

    fn disconnects(&self, reason: DisconnectReason) -> u64 {
        self.runner
            .instrumenter()
            .labeled_counter(node::METRICS_DISCONNECTS)
            .unwrap()
            .series()
            .find(|(label, _)| *label == reason.label())
            .unwrap()
            .1
            .value()
    }

    fn calls(&self) -> Vec<Value> {
        self.app.calls.lock().unwrap().clone()
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        for step in self.runner.shutdownables() {
            step.shutdown().unwrap();
        }
    }
}

fn write_json(ws: &mut Socket, value: Value) {
    ws.send(Frame::text(value.to_string())).unwrap();
}
fn read_json(ws: &mut Socket) -> Value {
    let msg = ws.read().unwrap();
    assert!(msg.is_text(), "{msg:?}");
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}
fn read_text(ws: &mut Socket) -> String {
    ws.read().unwrap().into_text().unwrap().to_string()
}
fn close(ws: &mut Socket, code: u16) {
    let msg = ws.read().unwrap();
    let Frame::Close(Some(frame)) = msg else { panic!("expected {code}, got {msg:?}") };
    assert_eq!(u16::from(frame.code), code, "{frame:?}");
}
fn subscribe(ws: &mut Socket, id: &str, query: &str, ext: Value) {
    write_json(ws, json!({"type":"subscribe","id":id,"payload":{"query":query,"extensions":ext}}));
}
fn sync(ws: &mut Socket) {
    write_json(ws, json!({"type":"ping"}));
    assert_eq!(read_json(ws), json!({"type":"pong"}));
}

#[test]
fn deviation_d249_handshake() {
    let off = Served::start(&[]);
    assert_eq!(support::get(off.addr, "/graphql").status, 404);
    let s = Served::start(&["--graphql", "--graphql_path=/g", "--allowed_origins=app.example.com"]);
    assert_eq!(support::get(s.addr, "/graphql").status, 404);
    for (origin, offer, expected) in [
        ("other.example.com", PROTOCOL, 403),
        ("app.example.com", "graphql-ws", 101),
        ("app.example.com", "", 101),
        ("app.example.com", "graphql-ws, graphql-transport-ws", 101),
    ] {
        let mut tcp = support::connect(s.addr);
        let protocol = if offer.is_empty() { String::new() } else { format!("Sec-WebSocket-Protocol: {offer}\r\n") };
        write!(tcp,"GET /g HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nOrigin: https://{origin}\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n{protocol}\r\n",s.addr).unwrap();
        // Keep any close frame coalesced with the upgrade response.
        let mut head = vec![];
        while !head.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            tcp.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        let headers = String::from_utf8(head).unwrap().to_lowercase();
        assert!(headers.starts_with(&format!("http/1.1 {expected}")), "{headers}");
        if expected == 101 {
            if offer.contains(PROTOCOL) {
                assert!(headers.contains("sec-websocket-protocol: graphql-transport-ws"));
            } else {
                assert!(!headers.contains("sec-websocket-protocol:"));
                close(&mut WebSocket::from_raw_socket(tcp, tungstenite::protocol::Role::Client, None), 4406);
            }
        }
    }
    assert_eq!(s.disconnects(DisconnectReason::InvalidFrame), 2);
}

#[test]
fn deviation_d249_init_and_keepalive() {
    let s = Served::start(&["--graphql", "--graphql_init_timeout=1", "--graphql_ping_interval=1"]);
    let mut waiting = s.socket();
    sync(&mut waiting);
    let mut ws = s.open();
    write_json(&mut ws, json!({"type":"ping","payload":{"a":1}}));
    assert_eq!(read_json(&mut ws), json!({"type":"pong","payload":{"a":1}}));
    write_json(&mut ws, json!({"type":"pong"}));
    close(&mut waiting, 4408);
    assert_eq!(read_json(&mut ws), json!({"type":"ping"}));
    write_json(&mut ws, json!({"type":"connection_init"}));
    close(&mut ws, 4429);
    assert_eq!(s.disconnects(DisconnectReason::InvalidFrame), 2);
}

/// Numbers keep the text they were written with, in both directions: the
/// operation's variables as the application gets them, its results (from the
/// RPC call and from broadcasts, with and without RPC) and a ping's payload.
#[test]
fn deviation_d249_numbers_keep_their_text() {
    let next = format!(r#"{{"id":"n","payload":{NUMBERS_PAYLOAD},"type":"next"}}"#);
    let publish = |s: &Served, more: &str| {
        let data = NUMBERS.replace("MORE", more);
        let msg = StreamMessage { stream: "events".into(), data, ..Default::default() };
        s.runner.node().unwrap().broker().handle_broadcast(&msg).unwrap();
    };
    let s = Served::start(&["--graphql"]);
    let mut ws = s.open();
    ws.send(Frame::text(r#"{"type":"ping","payload":{"at":1.0,"n":[1E2,-0]}}"#)).unwrap();
    assert_eq!(r#"{"payload":{"at":1.0,"n":[1e+2,-0]},"type":"pong"}"#, read_text(&mut ws));
    let frame = r#"{"type":"subscribe","id":"n","payload":{"variables":{"amount":1.50,"id":12345678901234567890123,"e":1E2},"query":"numbers","operationName":null}}"#;
    ws.send(Frame::text(frame)).unwrap();
    assert_eq!(next, read_text(&mut ws));
    assert_eq!(
        vec![
            r#"{"action":"execute","operationName":null,"query":"numbers","variables":{"amount":1.50,"e":1e+2,"id":12345678901234567890123}}"#
        ],
        *s.app.performed.lock().unwrap()
    );
    publish(&s, "true");
    assert_eq!(next, read_text(&mut ws));
    publish(&s, "false");
    assert_eq!(next, read_text(&mut ws));
    assert_eq!(r#"{"id":"n","type":"complete"}"#, read_text(&mut ws));

    let direct = Served::start(&["--graphql", "--norpc", "--noauth", "--public_streams"]);
    let mut ws = direct.open();
    subscribe(&mut ws, "n", "x", json!({"stream":"events"}));
    sync(&mut ws);
    publish(&direct, "true");
    let whole = format!(r#"{{"more":true,"result":{NUMBERS_PAYLOAD}}}"#);
    assert_eq!(format!(r#"{{"id":"n","payload":{whole},"type":"next"}}"#), read_text(&mut ws));
}

#[test]
fn deviation_d249_invalid_messages() {
    let s = Served::start(&["--graphql", "--max_message_size=512"]);
    for (frame, code) in [
        (json!({"type":"subscribe"}), 4401),
        (json!({"type":"complete","id":"1"}), 4401),
        (json!({"type":"bogus"}), 4400),
        (json!({"type":"connection_init","payload":[]}), 4400),
        (json!({"type":"connection_init","payload":{"authorization":"deny"}}), 4403),
        (json!({"type":"connection_init","payload":{"Authorization":"fail"}}), 4403),
    ] {
        let mut ws = s.socket();
        write_json(&mut ws, frame);
        close(&mut ws, code);
    }
    assert_eq!(s.disconnects(DisconnectReason::AuthFailed), 4);
    for (text, code) in
        [("{".into(), 4400), (format!("{}0{}", "[".repeat(130), "]".repeat(130)), 4400), ("x".repeat(513), 1009)]
    {
        let mut ws = s.open();
        ws.send(Frame::text(text)).unwrap();
        close(&mut ws, code);
    }
    for frame in [
        json!({"type":"subscribe","id":"","payload":{"query":"x"}}),
        json!({"type":"subscribe","id":1,"payload":{"query":"x"}}),
        json!({"type":"subscribe","id":"a".repeat(257),"payload":{"query":"x"}}),
        json!({"type":"subscribe","id":"1","payload":{"query":false}}),
        json!({"type":"subscribe","id":"1","payload":{"query":"x","variables":[]}}),
        json!({"type":"complete"}),
    ] {
        let mut ws = s.open();
        write_json(&mut ws, frame);
        close(&mut ws, 4400);
    }
}

#[test]
fn deviation_d249_rpc_lifecycle() {
    let s = Served::start(&["--graphql", "--graphql_channel=Updates"]);
    let mut ws = s.socket();
    write_json(
        &mut ws,
        json!({"type":"connection_init","payload":{"Authorization":"Bearer ok","cookie":"other","host":"other"}}),
    );
    assert_eq!(read_json(&mut ws), json!({"type":"connection_ack"}));
    let payload =
        json!({"query":"subscription T { value }","operationName":"T","variables":{"x":1},"extensions":{"trace":true}});
    write_json(&mut ws, json!({"type":"subscribe","id":"1","payload":payload}));
    assert_eq!(read_json(&mut ws), json!({"type":"next","id":"1","payload":{"data":0}}));
    let channel = json!({"channel":"Updates","g":1,"id":"1"});
    let calls = s.calls();
    assert_eq!(calls[0][1]["authorization"], "Bearer ok");
    assert_ne!(calls[0][1]["cookie"], "other");
    assert_ne!(calls[0][1]["host"], "other");
    assert_eq!(calls[1], json!(["subscribe", channel]));
    let mut action = payload;
    action["action"] = json!("execute");
    assert_eq!(calls[2], json!(["perform", action]));
    s.publish(json!({"result":{"data":1},"more":true}));
    assert_eq!(read_json(&mut ws), json!({"type":"next","id":"1","payload":{"data":1}}));
    s.publish(json!({"result":{"data":2},"more":false}));
    assert_eq!(read_json(&mut ws), json!({"type":"next","id":"1","payload":{"data":2}}));
    assert_eq!(read_json(&mut ws), json!({"type":"complete","id":"1"}));
    sync(&mut ws);
    assert_eq!(s.calls()[3], json!(["unsubscribe", channel]));
    assert_eq!(s.runner.node().unwrap().hub().streams_size(), 0);
    subscribe(&mut ws, "1", "raw", Value::Null);
    assert_eq!(read_json(&mut ws)["payload"], json!({"data":2,"errors":[{"message":"partial"}]}));
    write_json(&mut ws, json!({"id":"1","type":"complete"}));
    sync(&mut ws);
    assert_eq!(s.calls()[6], json!(["unsubscribe", {"channel":"Updates","g":2,"id":"1"}]));
    subscribe(&mut ws, "1", "once", Value::Null);
    assert_eq!(read_json(&mut ws)["payload"], json!({"data":1}));
    assert_eq!(read_json(&mut ws)["type"], "complete");
    subscribe(&mut ws, "1", "again", Value::Null);
    assert_eq!(read_json(&mut ws)["type"], "next");
    ws.close(None).unwrap();
    wait_until("disconnect", || s.calls().last().unwrap()[0] == "disconnect");
    assert_eq!(s.runner.node().unwrap().size(), 0);
    assert_eq!(s.runner.node().unwrap().hub().streams_size(), 0);
}

#[test]
fn deviation_d249_rpc_errors_and_operation_limits() {
    let s = Served::start(&["--graphql", "--graphql_max_subscriptions=1"]);
    let mut ws = s.open();
    for (id, q) in [("reject", "x"), ("1", "fail")] {
        subscribe(&mut ws, id, q, json!({}));
        let error = read_json(&mut ws);
        assert_eq!(error["type"], "error");
        assert_eq!(error["id"], id);
    }
    subscribe(&mut ws, "1", "raw", json!({}));
    assert_eq!(read_json(&mut ws)["type"], "next");
    subscribe(&mut ws, "2", "raw", json!({}));
    assert_eq!(
        read_json(&mut ws),
        json!({"id":"2","type":"error","payload":[{"message":"Too many active subscriptions"}]})
    );
    subscribe(&mut ws, "1", "raw", json!({}));
    close(&mut ws, 4409);
    assert_eq!(s.disconnects(DisconnectReason::InvalidFrame), 1);
}

#[test]
fn deviation_d249_direct_streams() {
    let s = Served::start(&["--graphql", "--norpc", "--noauth", "--secret=local"]);
    let mut a = s.open();
    let mut b = s.open();
    let sign = |name: &str| MessageVerifier::new("local").generate(&json!(name)).unwrap();
    for ext in [
        json!({}),
        json!({"stream":"events"}),
        json!({"signedStream":"bad"}),
        json!({"signedStream":sign("$pusher:events")}),
    ] {
        subscribe(&mut a, "1", "x", ext);
        assert_eq!(read_json(&mut a)["type"], "error");
    }
    for ws in [&mut a, &mut b] {
        subscribe(ws, "1", "x", json!({"signedStream":sign("events")}));
        sync(ws);
    }
    let data = json!({"result":{"data":true},"more":false});
    s.publish(data.clone());
    for ws in [&mut a, &mut b] {
        assert_eq!(read_json(ws), json!({"type":"next","id":"1","payload":data}));
        write_json(ws, json!({"type":"complete","id":"1"}));
        sync(ws);
    }
    assert_eq!(s.runner.node().unwrap().hub().streams_size(), 0);
    assert!(s.calls().is_empty());
}

#[test]
fn deviation_d249_public_stream_and_shutdown() {
    let s = Served::start(&["--graphql", "--public_streams"]);
    let mut pending = s.socket();
    let mut ws = s.open();
    subscribe(&mut ws, "1", "x", json!({"stream":"$pusher"}));
    assert_eq!(read_json(&mut ws)["type"], "error");
    subscribe(&mut ws, "1", "x", json!({"stream":"events"}));
    sync(&mut ws);
    s.publish(json!({"data":1}));
    assert_eq!(read_json(&mut ws)["payload"], json!({"data":1}));
    assert_eq!(s.calls().len(), 1);
    drop(s);
    close(&mut ws, 1001);
    close(&mut pending, 1001);
}

#[test]
fn deviation_d249_jwt_from_init_and_local_stream_policy() {
    let s = Served::start(&[
        "--graphql",
        "--norpc",
        "--jwt_secret=s",
        "--enforce_jwt",
        "--public_streams",
        "--no_pubsub_channel",
    ]);
    let mut invalid = s.socket();
    write_json(&mut invalid, json!({"type":"connection_init","payload":{"token":"invalid"}}));
    close(&mut invalid, 4403);

    let mut ws = s.socket();
    let token = node::session_cache_tests::jwt(r#"{"ext":"alice"}"#);
    write_json(&mut ws, json!({"type":"connection_init","payload":{"token":token}}));
    assert_eq!(read_json(&mut ws)["type"], "connection_ack");
    assert!(s.runner.node().unwrap().lookup_session("alice").is_some());
    subscribe(&mut ws, "1", "x", json!({"stream":"events"}));
    assert_eq!(read_json(&mut ws)["type"], "error");
    assert!(s.calls().is_empty());
}

#[test]
fn deviation_d249_multiplexed_operations() {
    let s = Served::start(&["--graphql", "--streams_secret=local", "--graphql_ping_interval=0"]);
    let mut ws = s.open();
    let signed = MessageVerifier::new("local").generate(&json!("events")).unwrap();
    subscribe(&mut ws, "direct", "x", json!({"signedStream":signed}));
    subscribe(&mut ws, "rpc", "subscription {score}", json!({}));
    assert_eq!(read_json(&mut ws)["id"], "rpc");
    let data = json!({"result":{"data":{"score":20}},"more":true});
    s.publish(data.clone());
    let mut replies = [read_json(&mut ws), read_json(&mut ws)];
    replies.sort_by_key(|r| r["id"].as_str().unwrap().to_owned());
    assert_eq!(replies[0], json!({"type":"next","id":"direct","payload":data}));
    assert_eq!(replies[1], json!({"type":"next","id":"rpc","payload":data["result"]}));
    assert_eq!(s.runner.instrumenter().counter(node::METRICS_BROADCAST_MSG).unwrap().value(), 1);
    write_json(&mut ws, json!({"type":"complete","id":"direct"}));
    sync(&mut ws);
    s.publish(json!({"more":false}));
    assert_eq!(read_json(&mut ws), json!({"type":"complete","id":"rpc"}));
    sync(&mut ws);
    assert_eq!(s.runner.node().unwrap().hub().streams_size(), 0);
}

#[test]
fn deviation_d249_input_shapes_and_bounds() {
    assert!(valid_operation(&json!({"query":"x","operationName":null,"variables":null,"extensions":null})));
    assert!(!valid_operation(&json!({"query":"x","operationName":4})));
    assert!(!valid_operation(&json!({"query":"x","extensions":[]})));
    assert!(operation_id(&json!({"id":"é".repeat(128)})).is_ok());
    assert!(operation_id(&json!({"id":"é".repeat(129)})).is_err());
    for (init_timeout, max_subscriptions) in [(1, 1), (300, 10_000)] {
        assert!(Config { init_timeout, max_subscriptions, ..Default::default() }.validate().is_ok());
    }
}

#[test]
fn deviation_d249_rpc_placeholder() {
    let s = Served::start(&["--graphql"]);
    let mut ws = s.open();
    subscribe(&mut ws, "1", "placeholder", Value::Null);
    sync(&mut ws);
    let result = json!({"data":null,"errors":[{"message":"unavailable"}]});
    s.publish(json!({"result":result,"more":true}));
    assert_eq!(read_json(&mut ws), json!({"type":"next","id":"1","payload":result}));
}

#[test]
fn deviation_d249_burst_during_rpc() {
    let s = Served::start(&["--graphql"]);
    let mut ws = s.open();
    subscribe(&mut ws, "1", "placeholder", Value::Null);
    sync(&mut ws);
    let release = pause(&s.app.perform_gate);
    subscribe(&mut ws, "2", "slow", Value::Null);
    wait_until("perform started", || s.calls().last().unwrap()[1]["query"] == "slow");
    // The backend cannot finish the second operation until all 1,000
    // results have reached the reader on the first one.
    for n in 0..1000 {
        s.publish(json!({"data":n}));
    }
    for n in 0..1000 {
        assert_eq!(read_json(&mut ws), json!({"type":"next","id":"1","payload":{"data":n}}));
    }
    release.send(()).unwrap();
    assert_eq!(read_json(&mut ws)["id"], "2");
    sync(&mut ws);
}

#[test]
fn deviation_d249_byte_limit_flushes_close() {
    let s = Served::start(&["--graphql", "--ws_max_pending_size=4096"]);
    let mut ws = s.open();
    subscribe(&mut ws, "1", "placeholder", Value::Null);
    sync(&mut ws);
    s.publish(json!({"data":1}));
    s.publish(json!({"data":"a".repeat(4096)}));
    assert_eq!(read_json(&mut ws)["payload"], json!({"data":1}));
    close(&mut ws, 1013);
    assert_eq!(s.disconnects(DisconnectReason::TooSlow), 1);
}

#[test]
fn deviation_d249_reuse_during_unsubscribe() {
    let s = Served::start(&["--graphql", "--public_streams"]);
    let mut ws = s.open();
    subscribe(&mut ws, "keep", "x", json!({"stream":"events"}));
    subscribe(&mut ws, "1", "placeholder", Value::Null);
    sync(&mut ws);
    let release = pause(&s.app.unsubscribe_gate);
    s.publish(json!({"more":false}));
    assert_eq!(read_json(&mut ws)["id"], "keep");
    wait_until("unsubscribe started", || s.calls().last().unwrap()[0] == "unsubscribe");
    // A direct stream remains live, and the terminal frame waits for cleanup.
    s.publish(json!({"data":"old"}));
    assert_eq!(read_json(&mut ws), json!({"type":"next","id":"keep","payload":{"data":"old"}}));
    release.send(()).unwrap();
    assert_eq!(read_json(&mut ws), json!({"type":"complete","id":"1"}));
    subscribe(&mut ws, "1", "placeholder", Value::Null);
    sync(&mut ws);
    let release = pause(&s.app.unsubscribe_gate);
    write_json(&mut ws, json!({"type":"complete","id":"1"}));
    wait_until("client unsubscribe started", || s.calls().last().unwrap()[0] == "unsubscribe");
    subscribe(&mut ws, "1", "raw", Value::Null);
    s.publish(json!({"data":"stale"}));
    assert_eq!(read_json(&mut ws)["id"], "keep");
    release.send(()).unwrap();
    assert_eq!(read_json(&mut ws)["payload"]["data"], 2);
    sync(&mut ws);
}

#[test]
fn deviation_d249_rejections_charge_commands() {
    let s = Served::start(&[
        "--graphql",
        "--client_command_rate=1",
        "--client_command_burst=2",
        "--graphql_max_subscriptions=1",
    ]);
    let mut ws = s.open();
    subscribe(&mut ws, "1", "placeholder", Value::Null);
    sync(&mut ws);
    subscribe(&mut ws, "2", "x", Value::Null);
    assert_eq!(read_json(&mut ws)["payload"][0]["message"], "Too many active subscriptions");
    subscribe(&mut ws, "3", "x", Value::Null);
    assert_eq!(read_json(&mut ws)["payload"][0]["message"], "Rate limited");
    write_json(&mut ws, json!({"type":"complete","id":"1"}));
    sync(&mut ws);
    assert_eq!(s.calls().last().unwrap()[0], "unsubscribe");
    let mut ws = s.open();
    for _ in 0..2 {
        subscribe(&mut ws, "1", "x", json!({"signedStream":"invalid"}));
        assert_eq!(read_json(&mut ws)["payload"][0]["message"], "Stream subscription rejected");
    }
    subscribe(&mut ws, "1", "x", Value::Null);
    assert_eq!(read_json(&mut ws)["payload"][0]["message"], "Rate limited");
}

#[test]
fn deviation_d249_failed_unsubscribe_retained_for_disconnect() {
    let s = Served::start(&["--graphql", "--client_command_rate=1"]);
    let mut ws = s.open();
    subscribe(&mut ws, "offline", "placeholder", Value::Null);
    sync(&mut ws);
    write_json(&mut ws, json!({"type":"complete","id":"offline"}));
    sync(&mut ws);
    assert_eq!(s.calls().last().unwrap()[0], "unsubscribe");
    assert_eq!(s.runner.node().unwrap().hub().streams_size(), 0);
    ws.close(None).unwrap();
    wait_until("disconnect", || s.calls().last().unwrap()[0] == "disconnect");
    let id = json!({"channel":"GraphqlChannel","g":1,"id":"offline"}).to_string();
    assert_eq!(s.calls().last().unwrap(), &json!(["disconnect", [id]]));
}

#[test]
fn deviation_d249_reuse_ignores_in_flight_fanout() {
    use std::sync::{Arc, Condvar, Mutex};

    use cabby_core::common::Message;
    use cabby_core::encoders::{
        CachedEncodedMessage, EncodeError, EncodedMessageJson, Encoder, SentFrame, SharedFrame, no_frame,
    };

    struct NullConn;
    impl node::Connection for NullConn {
        fn write(&self, _msg: &[u8], _deadline: std::time::Instant) -> Result<(), node::ConnectionError> {
            Ok(())
        }
        fn write_binary(&self, _msg: &[u8], _deadline: std::time::Instant) -> Result<(), node::ConnectionError> {
            Ok(())
        }
        fn write_ping(&self, _deadline: std::time::Instant) -> Result<(), node::ConnectionError> {
            Ok(())
        }
        fn read(&self) -> Result<Vec<u8>, node::ConnectionError> {
            Err(node::ConnectionError("closed".into()))
        }
        fn close(&self, _code: i32, _reason: &str) {}
    }

    struct BlockingEncoder {
        gate: Arc<(Mutex<(bool, bool)>, Condvar)>,
    }

    impl Encoder for BlockingEncoder {
        fn id(&self) -> String {
            "blocking-test".into()
        }
        fn encode_cached(&self, _message: &CachedEncodedMessage) -> SharedFrame {
            let (lock, cv) = &*self.gate;
            let mut state = lock.lock().unwrap();
            state.0 = true;
            cv.notify_all();
            while !state.1 {
                state = cv.wait(state).unwrap();
            }
            Err(no_frame())
        }
        fn encode(&self, _: &dyn EncodedMessageJson) -> Result<SentFrame, EncodeError> {
            Err(no_frame())
        }
        fn encode_transmission(&self, _: &str) -> Result<SentFrame, EncodeError> {
            Err(no_frame())
        }
        fn decode(&self, _: &[u8]) -> Result<Message, EncodeError> {
            Err(no_frame())
        }
    }

    let s = Served::start(&["--graphql", "--norpc", "--noauth", "--public_streams"]);
    let node = s.runner.node().unwrap();
    let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
    // Register several blocking sessions under distinct identifiers so fan-out pauses
    // before reaching the GraphQL session regardless of HashMap iteration order.
    let mut blockers = Vec::new();
    for i in 0..8 {
        let sid = format!("blocker-{i}");
        let blocker = Session::new(
            &node,
            Arc::new(NullConn),
            "/cable",
            None,
            &sid,
            vec![SessionOption::Encoder(Arc::new(BlockingEncoder { gate: Arc::clone(&gate) }))],
        );
        node.authenticated(&blocker, &format!("{{\"blocker\":\"{sid}\"}}"));
        node.hub().subscribe_session(&blocker, "old", &format!("{{\"channel\":\"$blocker-{i}\"}}"));
        blockers.push(blocker);
    }

    let mut ws = s.open();
    subscribe(&mut ws, "1", "subscription { old }", json!({"stream":"old"}));
    sync(&mut ws);

    // Start a broadcast on "old" that pauses inside fan-out after copying the subscriber list.
    node.hub().broadcast("old", "{\"data\":\"OLD STREAM\"}");
    {
        let (lock, cv) = &*gate;
        let mut state = lock.lock().unwrap();
        while !state.0 {
            state = cv.wait(state).unwrap();
        }
    }

    // Complete operation "1" and immediately reuse ID "1" on stream "other".
    write_json(&mut ws, json!({"type":"complete","id":"1"}));
    subscribe(&mut ws, "1", "subscription { other }", json!({"stream":"other"}));
    // Wait until the reused subscription is active; if fan-out reached this socket
    // before the blocker paused it, that pre-complete frame arrives ahead of pong.
    write_json(&mut ws, json!({"type":"ping"}));
    loop {
        let msg = read_json(&mut ws);
        if msg == json!({"type":"pong"}) {
            break;
        }
        assert_eq!(msg, json!({"id":"1","type":"next","payload":{"data":"OLD STREAM"}}));
    }

    // Release the stalled fan-out on "old", then publish to "other".
    {
        let (lock, cv) = &*gate;
        lock.lock().unwrap().1 = true;
        cv.notify_all();
    }
    node.hub().broadcast("other", "{\"data\":\"NEW STREAM\"}");

    // Once the reused operation is active, the released in-flight fan-out on "old"
    // must be dropped and only "NEW STREAM" may arrive.
    assert_eq!(read_json(&mut ws), json!({"id":"1","type":"next","payload":{"data":"NEW STREAM"}}));
    sync(&mut ws);
    for blocker in blockers {
        node.hub().remove_session(&blocker);
    }
}

#[test]
fn deviation_d249_pong_timeout_and_remote_close() {
    let s = Served::start(&["--graphql", "--graphql_ping_interval=2", "--pong_timeout=1"]);
    let mut idle = s.open();
    let mut live = s.open();
    for ws in [&mut idle, &mut live] {
        assert_eq!(read_json(ws)["type"], "ping");
    }
    write_json(&mut live, json!({"type":"pong"}));
    close(&mut idle, 1001);
    assert_eq!(s.disconnects(DisconnectReason::NoPong), 1);
    sync(&mut live);
    s.runner
        .node()
        .unwrap()
        .remote_disconnect(&cabby_core::common::RemoteDisconnectMessage { identifier: "{}".into(), reconnect: false });
    close(&mut live, 4401);
    assert_eq!(s.disconnects(DisconnectReason::Remote), 1);
}
