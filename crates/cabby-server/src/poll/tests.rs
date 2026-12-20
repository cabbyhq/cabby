//! D-245 over the real HTTP listener, with a memory broker and a recording application.

use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::mpsc;
use std::thread::JoinHandle;

use cabby_core::broker::{Memory, SystemClock};
use cabby_core::common::{
    CommandResult, ConnectResult, Controller, ControllerError, Outcome, PRESENCE_STREAM_STATE, SessionEnv, Status,
    StreamMessage, StringMap, WHISPER_STREAM_STATE, confirmation_message,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};

use super::*;
use crate::metrics::Metrics;
use crate::node::test_support::{Auth, assert_node_dropped, counts, wait_until, want};
use crate::node::{InlineDisconnector, LegacySubscriber, NodeOption};
use crate::rpc::Context;
use crate::server::tests::support::{self, IO_DEADLINE};

const SUBSCRIBE: &str = r#"{"command":"subscribe","identifier":"chat"}"#;
const MESSAGE: &str = r#"{"command":"message","identifier":"chat","data":"hello"}"#;

#[derive(Default)]
struct App {
    auth: Mutex<Vec<SessionEnv>>,
    disconnects: Option<mpsc::Sender<()>>,
}

impl Controller for App {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn authenticate(&self, sid: &str, env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        self.auth.lock().unwrap().push(env.unwrap().clone());
        let welcome = json!({"type":"welcome","sid":sid});
        Outcome {
            result: Some(ConnectResult {
                identifier: "{}".into(),
                transmissions: vec![serde_json::to_string_pretty(&welcome).unwrap()],
                disconnect_interest: 1,
                ..Default::default()
            }),
            error: None,
        }
    }
    fn subscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, channel: &str) -> Outcome<CommandResult> {
        Outcome {
            result: Some(CommandResult {
                streams: vec!["room".into()],
                istate: Some(StringMap::from([
                    (WHISPER_STREAM_STATE.into(), "room".into()),
                    (PRESENCE_STREAM_STATE.into(), "room".into()),
                ])),
                transmissions: vec![confirmation_message(channel)],
                ..Default::default()
            }),
            error: None,
        }
    }
    fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, channel: &str, data: &str) -> Outcome<CommandResult> {
        let reply = json!({"identifier": channel, "message": data});
        Outcome {
            result: Some(CommandResult { transmissions: vec![reply.to_string()], ..Default::default() }),
            error: None,
        }
    }
    fn unsubscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: Some(CommandResult::default()), error: None }
    }
    fn disconnect(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &[String]) -> Result<(), ControllerError> {
        if let Some(tx) = &self.disconnects {
            let _ = tx.send(());
        }
        Ok(())
    }
}

type Reply = http::Response<Bytes>;

fn post(addr: SocketAddr, path: &str, id: Option<(&str, &str)>, body: &str) -> Reply {
    server::runtime_handle().block_on(async {
        tokio::time::timeout(IO_DEADLINE, async {
            let socket = tokio::net::TcpStream::connect(addr).await.unwrap();
            let (mut tx, conn) = hyper::client::conn::http1::handshake(TokioIo::new(socket)).await.unwrap();
            tokio::spawn(conn);
            let mut req = http::Request::post(path).header("host", "localhost").header("cookie", "user=123");
            if let Some((name, value)) = id {
                req = req.header(name, value);
            }
            let resp = tx.send_request(req.body(server::full(body.to_owned())).unwrap()).await.unwrap();
            let (parts, body) = resp.into_parts();
            http::Response::from_parts(parts, body.collect().await.unwrap().to_bytes())
        })
        .await
        .expect("poll answered before the test deadline")
    })
}

fn lines(reply: &Reply) -> Vec<Value> {
    let text = std::str::from_utf8(reply.body()).unwrap();
    assert!(text.is_empty() || text.ends_with('\n'));
    text.lines().map(|line| serde_json::from_str(line).unwrap()).collect()
}

fn token(reply: &Reply) -> &str {
    assert_eq!(reply.status(), 200);
    let id = &reply.headers()["x-anycable-poll-id"];
    assert_eq!(id, &reply.headers()["x-cabby-poll-id"]);
    assert_eq!(data_encoding::HEXLOWER.decode(id.as_bytes()).unwrap().len(), 32);
    id.to_str().unwrap()
}

struct Served {
    addr: SocketAddr,
    server: Arc<server::HttpServer>,
    node: Arc<Node>,
    metrics: Arc<Metrics>,
    registry: Arc<Registry>,
}

impl Served {
    fn new(mut c: crate::config::Config, controller: Arc<dyn Controller>) -> Self {
        c.poll.enabled = true;
        c.poll.validate().unwrap();
        let metrics = Arc::new(Metrics::new(Vec::new(), 0));
        let node = Node::new(
            c.app.clone(),
            vec![NodeOption::Controller(controller), NodeOption::Instrumenter(metrics.clone())],
        );
        node.set_disconnector(Arc::new(InlineDisconnector::new(node.clone())));
        let subscriber = Arc::new(LegacySubscriber::new(node.weak_subscriber_handler()));
        node.set_broker(Arc::new(Memory::new(
            Some(subscriber),
            Some(node.weak_presenter()),
            &c.broker,
            Arc::new(SystemClock),
        )));
        node.start().unwrap();
        let server = server::HttpServer::new("127.0.0.1", "0", None, c.server.max_conn as usize).unwrap();
        let endpoint = Endpoint::new(node.clone(), server.shutdown_token(), &c);
        let registry = endpoint.registry.clone();
        server.setup_handler(&c.poll.path, move |req| endpoint.clone().serve(req));
        let addr = support::start(&server);
        Self { addr, server, node, metrics, registry }
    }

    fn standard() -> Self {
        Self::new(crate::config::Config::new(), Arc::new(App::default()))
    }

    fn open(&self, body: &str) -> Reply {
        post(self.addr, "/lp", None, body)
    }

    fn poll(&self, id: &str, body: &str) -> Reply {
        post(self.addr, "/lp", Some(("x-anycable-poll-id", id)), body)
    }

    fn client(&self, id: &str) -> Arc<Client> {
        self.registry.clients()[id].clone()
    }

    fn waiting(&self, id: &str) -> JoinHandle<Reply> {
        let addr = self.addr;
        let client = self.client(id);
        let id = id.to_owned();
        let task = std::thread::spawn(move || post(addr, "/lp", Some(("x-cabby-poll-id", &id)), ""));
        wait_until("a waiting poll", || client.conn.state().waiter.is_some());
        task
    }

    fn broadcast(&self, data: &str) {
        self.node
            .broker()
            .handle_broadcast(&StreamMessage { stream: "room".into(), data: data.into(), ..Default::default() })
            .unwrap();
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.shutdown();
        let _ = self.node.shutdown(&Context::default().with_timeout(IO_DEADLINE));
    }
}

#[test]
fn deviation_d245_lifecycle_and_signed_restore() {
    let app = Arc::new(App::default());
    let mut c = crate::config::Config::new();
    c.rpc.proxy_headers = vec!["cookie".into()];
    c.app.pong_timeout = 1;
    let s = Served::new(c, app.clone());
    let open = post(s.addr, "/lp?pi=1&sid=missing--secret&keep=yes", None, "");
    let id = token(&open);
    let welcome = &lines(&open)[0];
    assert_eq!(welcome["type"], "welcome");
    let sid = welcome["sid"].as_str().unwrap();
    assert_ne!(sid.split_once("--").unwrap().0, id);
    let env = app.auth.lock().unwrap()[0].clone();
    assert_eq!("http://localhost/lp?pi=1&keep=yes", env.url.as_ref());
    assert!(env.headers.unwrap().values().any(|v| v == "user=123"));
    assert!(s.client(id).session.ping_interval().is_zero());
    assert_eq!(lines(&s.poll(id, SUBSCRIBE)), [json!({"type":"confirm_subscription","identifier":"chat"})]);
    let waiting = s.waiting(id);
    s.broadcast(r#"{"n":1}"#);
    assert_eq!(lines(&waiting.join().unwrap())[0]["message"], json!({"n":1}));
    assert_eq!(lines(&s.poll(id, MESSAGE))[0]["message"], "hello");

    let other = s.open(&format!(" \n{SUBSCRIBE}\r\n\n{MESSAGE}"));
    let other_id = token(&other);
    assert_ne!(id, other_id);
    let frames = lines(&other);
    assert_eq!(frames[0]["type"], "welcome");
    assert_eq!(frames[1]["type"], "confirm_subscription");
    assert_eq!(frames[2]["message"], "hello");
    let whisper = r#"{"command":"whisper","identifier":"chat","data":{"text":"quiet"}}"#;
    let history = r#"{"command":"history","identifier":"chat","history":{"since":1}}"#;
    let batch = lines(&s.poll(id, &format!("{whisper}\n{history}")));
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0]["message"], json!({"n":1}));
    assert_eq!(batch[1]["type"], "confirm_history");
    assert_eq!(lines(&s.poll(other_id, ""))[0]["message"], json!({"text":"quiet"}));

    let restored = post(s.addr, &format!("/lp?sid={sid}"), None, "");
    assert_ne!(token(&restored), id);
    assert_eq!(lines(&restored)[0]["restored"], true);
    assert_eq!(lines(&restored)[0]["restored_ids"], json!(["chat"]));
    assert_eq!(app.auth.lock().unwrap().len(), 2);
    assert_eq!(lines(&s.poll(token(&restored), MESSAGE))[0]["message"], "hello");
}

#[test]
fn deviation_d245_auth_failure_and_unknown_id() {
    for auth in
        [Auth::transmitting(Some(Status::Failure), vec![disconnection_message("denied", false)]), Auth::new(None)]
    {
        let s = Served::new(crate::config::Config::new(), auth);
        let refused = s.open(SUBSCRIBE);
        assert_eq!(401, refused.status());
        assert!(!refused.headers().contains_key("x-anycable-poll-id"));
        assert_eq!(lines(&refused)[0]["type"], "disconnect");
        assert_eq!(401, s.poll("unknown", "").status());
        assert_eq!(401, s.poll("", "").status());
        assert_eq!(0, s.node.size());
        assert!(s.registry.clients().is_empty());
        assert_eq!(want(Some(DisconnectReason::AuthFailed)), counts(&s.metrics));
    }
}

#[test]
fn deviation_d245_preemption_and_aborted_request_keep_the_queue() {
    let s = Served::standard();
    let open = s.open("");
    let id = token(&open);
    let first = s.waiting(id);
    let newer = s.poll(id, &format!("{SUBSCRIBE}\n{MESSAGE}"));
    let old = first.join().unwrap();
    assert_eq!(old.status(), 200);
    assert!(old.body().is_empty());
    assert_eq!(
        lines(&newer),
        [json!({"type":"confirm_subscription","identifier":"chat"}), json!({"identifier":"chat","message":"hello"})]
    );

    let mut socket = support::connect(s.addr);
    write!(socket, "POST /lp HTTP/1.1\r\nHost: x\r\nX-Cabby-Poll-ID: {id}\r\nContent-Length: 0\r\n\r\n").unwrap();
    let client = s.client(id);
    wait_until("the request before abort", || client.conn.state().waiter.is_some());
    drop(socket);
    wait_until("release on client abort", || client.conn.state().waiter.is_none());
    s.broadcast("1");
    s.broadcast("2");
    let frames = lines(&s.poll(id, MESSAGE));
    assert_eq!(frames.iter().map(|f| &f["message"]).collect::<Vec<_>>(), [&json!(1), &json!(2), &json!("hello")]);
    assert_eq!(1, s.node.size());
}

#[test]
fn deviation_d245_dropped_or_superseded_body_never_consumes_frames() {
    let s = Served::standard();
    let open = s.open(SUBSCRIBE);
    let id = token(&open);
    let claim = |gone| s.registry.claim(id, gone).unwrap();
    let first = claim(CancellationToken::new());
    s.broadcast("1");
    let runtime = server::runtime_handle();
    let response = runtime.block_on(first.response(Duration::ZERO));
    drop(response);
    let second = claim(CancellationToken::new());
    let stale = runtime.block_on(second.response(Duration::ZERO));
    let gone = CancellationToken::new();
    let third = claim(gone.clone());
    assert!(runtime.block_on(stale.into_body().collect()).unwrap().to_bytes().is_empty());
    gone.cancel();
    assert!(third.take().is_empty());
    drop(third);
    assert_eq!(lines(&s.poll(id, ""))[0]["message"], 1);
}

#[test]
fn deviation_d245_idle_expiry_calls_disconnect_and_skips_active_polls() {
    let (tx, rx) = mpsc::channel();
    let app = Arc::new(App { disconnects: Some(tx), ..Default::default() });
    let mut c = crate::config::Config::new();
    c.poll.session_ttl = 1;
    let s = Served::new(c, app);
    let open = s.open(SUBSCRIBE);
    let active = s.open(SUBSCRIBE);
    let waiting = s.waiting(token(&active));
    rx.recv_timeout(IO_DEADLINE).expect("expired session Disconnect RPC");
    assert_eq!(401, s.poll(token(&open), "").status());
    assert_eq!(1, s.node.size());
    s.broadcast("42");
    assert_eq!(lines(&waiting.join().unwrap())[0]["message"], 42);
    assert_eq!(lines(&s.poll(token(&active), MESSAGE))[0]["message"], "hello");
}

#[test]
fn deviation_d245_cors_and_post_headers() {
    let mut c = crate::config::Config::new();
    c.server.allowed_origins = "https://app.example".into();
    let s = Served::new(c, Arc::new(App::default()));
    let head = |method: &str, origin: &str| {
        support::request(s.addr, &format!("{method} /lp HTTP/1.1\r\nHost: x\r\nOrigin: {origin}"), b"")
    };
    for method in ["OPTIONS", "POST"] {
        let denied = head(method, "https://other.example");
        assert_eq!(403, denied.status);
        assert_eq!(None, denied.header("access-control-allow-origin"));
    }
    let (series, rejected) = counts(&s.metrics);
    assert!(series.contains(&("origin", 2)));
    assert_eq!(rejected, 2);
    let preflight = head("OPTIONS", "https://app.example");
    assert_eq!(204, preflight.status);
    assert_eq!(Some("POST, OPTIONS"), preflight.header("access-control-allow-methods"));
    assert_eq!(Some("https://app.example"), preflight.header("access-control-allow-origin"));
    assert_eq!(Some("true"), preflight.header("access-control-allow-credentials"));
    assert_eq!(Some(POLL_HEADERS), preflight.header("access-control-expose-headers"));
    for name in ["X-JID", "Authorization", "X-Cabby-Poll-ID", "X-Anycable-Poll-ID"] {
        assert!(support::lists(preflight.header("access-control-allow-headers"), name));
    }
    assert_eq!(405, support::get(s.addr, "/lp").status);
    let wildcard = Served::standard();
    for response in [wildcard.open(""), wildcard.poll("unknown", "")] {
        let headers = response.headers();
        assert_eq!(headers["access-control-allow-origin"], "*");
        assert!(!headers.contains_key("access-control-allow-credentials"));
        assert_eq!(headers["access-control-expose-headers"], POLL_HEADERS);
        assert_eq!(headers["content-type"], "application/x-ndjson; charset=utf-8");
        assert_eq!(headers["cache-control"], "private, no-cache, no-store, must-revalidate, max-age=0");
        assert_eq!(headers["x-accel-buffering"], "no");
        assert_eq!(headers["x-content-type-options"], "nosniff");
        assert_eq!(headers["x-cabby-version"], crate::version::CABBY);
        assert_eq!(headers["x-anycable-version"], crate::version::ANYCABLE_COMPAT);
    }
}

#[test]
fn deviation_d245_request_and_line_limits() {
    let mut c = crate::config::Config::new();
    c.poll.max_body_size = 128;
    c.ws.max_message_size = 64;
    let s = Served::new(c, Arc::new(App::default()));
    let oversized = "z".repeat(129);
    assert_eq!(413, s.open(&oversized).status());
    assert_eq!(0, s.node.size());
    let open = s.open("");
    let id = token(&open);
    assert_eq!(413, s.poll(id, &oversized).status());
    assert_eq!(2, lines(&s.poll(id, &format!("{SUBSCRIBE}\n{MESSAGE}"))).len());
    assert_eq!(lines(&s.poll(id, &"z".repeat(65)))[0]["reason"], "invalid_frame");
    assert_eq!(401, s.poll(id, "").status());
    assert_eq!(counts(&s.metrics), want(Some(DisconnectReason::InvalidFrame)));
}

#[test]
fn deviation_d245_pending_limit_closes_slow_clients() {
    let mut c = crate::config::Config::new();
    c.ws.max_pending_size = 256;
    let s = Served::new(c, Arc::new(App::default()));
    let open = s.open(SUBSCRIBE);
    let id = token(&open);
    for _ in 0..4 {
        s.broadcast(&"x".repeat(100));
    }
    wait_until("overflow closes the session", || s.client(id).conn.state().closed);
    let terminal = s.poll(id, "");
    assert_eq!(lines(&terminal), [json!({"type":"disconnect","reason":"too_slow","reconnect":true})]);
    assert_eq!(401, s.poll(id, "").status());
    assert_eq!(counts(&s.metrics), want(Some(DisconnectReason::TooSlow)));
}

#[test]
fn deviation_d245_timeout_and_discard_after_decode_failure() {
    let mut c = crate::config::Config::new();
    c.poll.interval = 1;
    c.poll.max_body_size = 0;
    let s = Served::new(c, Arc::new(App::default()));
    let open = s.open(&format!("{}\n{SUBSCRIBE}\n{{\n{MESSAGE}", " ".repeat(1_048_576)));
    assert_eq!(2, lines(&open).len());
    // Command POSTs return promptly even when commands produce no reply (here discarded after bad JSON).
    let start = Instant::now();
    let discarded = s.poll(token(&open), MESSAGE);
    assert!(start.elapsed() < Duration::from_millis(500));
    assert_eq!(200, discarded.status());
    assert!(discarded.body().is_empty());
    // Empty idle polls wait up to poll_interval.
    let idle_start = Instant::now();
    let empty = s.poll(token(&open), "");
    assert!(idle_start.elapsed() >= Duration::from_millis(950));
    assert_eq!(200, empty.status());
    assert!(empty.body().is_empty());
    s.broadcast("1");
    assert_eq!(lines(&s.poll(token(&open), ""))[0]["message"], 1);
}

#[test]
fn deviation_d245_shutdown_flushes_restart_and_releases_node() {
    let s = Served::standard();
    let weak = Arc::downgrade(&s.node);
    let registry = Arc::downgrade(&s.registry);
    let open = s.open("");
    let waiting = s.waiting(token(&open));
    server::runtime_handle().block_on(s.server.shutdown_graceful(IO_DEADLINE)).unwrap();
    let reply = waiting.join().unwrap();
    assert_eq!(lines(&reply), [json!({"type":"disconnect","reason":"server_restart","reconnect":true})]);
    assert_eq!(counts(&s.metrics), want(Some(DisconnectReason::ServerRestart)));
    drop(s);
    wait_until("the sweeper to exit", || registry.upgrade().is_none());
    assert_node_dropped(&weak, IO_DEADLINE);
}

#[test]
fn deviation_d245_pending_bytes_include_newlines_and_zero_disables_the_limit() {
    for limit in [0, 6] {
        let conn = PollConnection::new(limit);
        for _ in 0..2 {
            conn.write(b"{}", Instant::now()).unwrap();
        }
        assert_eq!(conn.state().pending, b"{}\n{}\n");
        conn.write(b"{}", Instant::now()).unwrap();
        if limit == 0 {
            assert_eq!(conn.state().pending, b"{}\n{}\n{}\n");
        } else {
            assert!(conn.state().closed);
            assert_eq!(conn.state().pending, b"{\"type\":\"disconnect\",\"reason\":\"too_slow\",\"reconnect\":true}\n");
        }
    }
}

#[test]
fn deviation_d245_drain_wakes_waiter_before_listener_shutdown() {
    let s = Served::standard();
    let open = s.open("");
    let id = token(&open);
    let waiting = s.waiting(id);
    let ctx = Context::default().with_timeout(IO_DEADLINE);
    server::runtime_handle().block_on(s.node.drain(Duration::from_millis(100), &ctx));
    assert_eq!(lines(&waiting.join().unwrap())[0]["reason"], "server_restart");
    assert_eq!(401, s.poll(id, "").status());
}

#[test]
fn deviation_d245_poll_respects_the_shared_socket_limit_and_mount_path() {
    let mut c = crate::config::Config::new();
    c.server.max_conn = 1;
    c.poll.path = "/custom".into();
    let s = Served::new(c, Arc::new(App::default()));
    assert_eq!(404, s.open("").status());
    let open = post(s.addr, "/custom", None, "");
    let id = token(&open);
    // Opening a second live session while the first is active is refused with 503 under max_conn=1.
    assert_eq!(503, post(s.addr, "/custom", None, "").status());
    assert_eq!(want(Some(DisconnectReason::MaxConn)), counts(&s.metrics));
    // Polling the existing session respects the socket limit while another socket is held.
    let mut first = support::connect(s.addr);
    write!(first, "POST /custom HTTP/1.1\r\nHost: x\r\nX-Cabby-Poll-ID: {id}\r\n\r\n").unwrap();
    wait_until("the socket slot to be held", || s.client(id).conn.state().waiter.is_some());
    let mut next = support::connect(s.addr);
    let body = format!("{SUBSCRIBE}\n");
    write!(
        next,
        "POST /custom HTTP/1.1\r\nHost: x\r\nX-Cabby-Poll-ID: {id}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    next.set_read_timeout(Some(Duration::from_millis(150))).unwrap();
    let err = next.read(&mut [0]).unwrap_err();
    assert!(matches!(err.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut));
    drop(first);
    next.set_read_timeout(Some(IO_DEADLINE)).unwrap();
    assert_eq!(200, support::read_response(&mut next).status);
    drop(next);
    // Once the first session closes and retires, opening a new session succeeds.
    s.client(id).disconnect(true);
    assert_eq!(200, post(s.addr, "/custom", Some(("x-cabby-poll-id", id)), "").status());
    wait_until("retired session to leave the registry", || s.registry.clients().is_empty());
    assert_eq!(200, post(s.addr, "/custom", None, "").status());
}

#[test]
fn deviation_d245_command_limits_are_shared_across_polls() {
    let mut c = crate::config::Config::new();
    c.app.client_command_rate = 1;
    c.app.client_command_burst = 1;
    let s = Served::new(c, Arc::new(App::default()));
    let open = s.open(SUBSCRIBE);
    let batch = [MESSAGE; 3].join("\n");
    let reply = s.poll(token(&open), &batch);
    assert_eq!(lines(&reply), [json!({"type":"disconnect","reason":"rate_limited","reconnect":true})]);
    assert_eq!(want(Some(DisconnectReason::RateLimited)), counts(&s.metrics));
}

#[test]
fn deviation_d245_presence_and_unsubscribe() {
    let s = Served::standard();
    let open = s.open(SUBSCRIBE);
    let id = token(&open);
    let join = r#"{"command":"join","identifier":"chat","presence":{"id":"member"}}"#;
    let presence = r#"{"command":"presence","identifier":"chat"}"#;
    let leave = r#"{"command":"leave","identifier":"chat"}"#;
    assert_eq!(lines(&s.poll(id, join))[0]["message"]["type"], "join");
    assert_eq!(lines(&s.poll(id, presence))[0]["type"], "presence");
    assert_eq!(lines(&s.poll(id, leave))[0]["message"]["type"], "leave");
    let unsubscribe = r#"{"command":"unsubscribe","identifier":"chat"}"#;
    let pong = r#"{"command":"pong"}"#;
    let ping = r#"{"command":"ping"}"#;
    assert_eq!(lines(&s.poll(id, &format!("{unsubscribe}\n{pong}\n{ping}")))[0]["type"], "pong");
    assert!(s.client(id).session.subscriptions().channels().is_empty());
}

#[test]
fn deviation_d245_open_extracts_jwt_and_strips_restore_headers() {
    let mut c = crate::config::Config::new();
    c.server.request_id_as_session_id = true;
    c.jwt.secret = "secret".into();
    c.rpc.proxy_headers = vec!["x-anycable-restore-sid".into(), "x-cabby-restore-sid".into()];
    let app = Arc::new(App::default());
    let s = Served::new(c, app.clone());
    let head = "POST /lp HTTP/1.1\r\nHost: localhost\r\nX-Request-ID: chosen\r\nX-JID: token\r\n\
                X-Anycable-Restore-Sid: old--credential\r\nX-Cabby-Restore-Sid: other--credential";
    let reply = support::request(s.addr, head, b"");
    assert_eq!(200, reply.status);
    let id = reply.header("x-cabby-poll-id").unwrap();
    assert_ne!(id, "chosen");
    assert_eq!(s.client(id).session.get_id(), "chosen");
    let env = &app.auth.lock().unwrap()[0];
    let headers = env.headers.as_ref().unwrap();
    assert_eq!(headers["x-jid"], "token");
    assert!(!headers.keys().any(|key| key.ends_with("restore-sid")));
    assert_eq!(401, s.poll("chosen", "").status());
}

#[test]
fn deviation_d245_auth_before_body_command_cap_and_duplicate_headers() {
    // Unauthenticated chunked request fails 401 before reading body.
    let s_unauth = Served::new(crate::config::Config::new(), Auth::new(None));
    let mut sock = support::connect(s_unauth.addr);
    write!(sock, "POST /lp HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap();
    assert_eq!(401, support::read_response(&mut sock).status);
    assert!(s_unauth.registry.clients().is_empty());

    // Authenticated chunked request over max_body_size cleans up the newly opened session.
    let mut c = crate::config::Config::new();
    c.poll.max_body_size = 16;
    let s = Served::new(c, Arc::new(App::default()));
    let mut sock = support::connect(s.addr);
    write!(
        sock,
        "POST /lp HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n20\r\n{}\r\n0\r\n\r\n",
        "a".repeat(32)
    )
    .unwrap();
    assert_eq!(413, support::read_response(&mut sock).status);
    assert!(s.registry.clients().is_empty());

    // Oversized Content-Length on an existing session returns 413 without preempting the active waiter.
    let open = s.open("");
    let id = token(&open);
    let mut c2 = crate::config::Config::new();
    c2.poll.max_body_size = 64;
    let s_limit = Served::new(c2, Arc::new(App::default()));
    let open_sub = s_limit.open(SUBSCRIBE);
    let sub_id = token(&open_sub);
    let waiting = s_limit.waiting(sub_id);
    assert_eq!(413, s_limit.poll(sub_id, &"a".repeat(65)).status());
    assert!(s_limit.client(sub_id).conn.state().waiter.is_some());
    s_limit.broadcast("after-413");
    assert_eq!(lines(&waiting.join().unwrap())[0]["message"], "after-413");

    // Duplicate or conflicting poll ID headers return 400.
    let dup = support::request(
        s.addr,
        &format!("POST /lp HTTP/1.1\r\nHost: localhost\r\nX-Anycable-Poll-ID: {id}\r\nX-Anycable-Poll-ID: {id}"),
        b"",
    );
    assert_eq!(400, dup.status);
    let conflict = support::request(
        s.addr,
        &format!("POST /lp HTTP/1.1\r\nHost: localhost\r\nX-Anycable-Poll-ID: {id}\r\nX-Cabby-Poll-ID: other"),
        b"",
    );
    assert_eq!(400, conflict.status);

    // Per-POST command cap disconnects with invalid_frame; blank lines do not count toward the cap.
    let s2 = Served::standard();
    let open2 = s2.open(SUBSCRIBE);
    let id2 = token(&open2);
    let blanks = "\n".repeat(10_000);
    assert_eq!(lines(&s2.poll(id2, &format!("{blanks}{MESSAGE}")))[0]["message"], "hello");
    let too_many = vec![r#"{"command":"pong"}"#; MAX_COMMANDS_PER_POST + 1].join("\n");
    assert_eq!(lines(&s2.poll(id2, &too_many))[0]["reason"], "invalid_frame");
    assert_eq!(401, s2.poll(id2, "").status());

    // Cancelled opening request leaves no orphan session.
    let gone = CancellationToken::new();
    gone.cancel();
    let req = HttpRequest {
        method: "POST".into(),
        target: "/lp".into(),
        host: "localhost".into(),
        tls: false,
        headers: Vec::new(),
        remote_addr: String::new(),
    };
    let info = RequestInfo::for_session(&req, None, false).unwrap();
    let endpoint = Endpoint::new(s2.node.clone(), s2.server.shutdown_token(), &crate::config::Config::new());
    let res = endpoint.open(info, gone);
    assert!(res.is_err());
    assert!(endpoint.registry.clients().is_empty());
}
