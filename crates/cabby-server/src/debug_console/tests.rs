//! The console over real sockets, on a server the runner starts as `cabby` does.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use cabby_bench::ports::{self, Port};
use cabby_core::common::{
    CommandResult, ConnectResult, Controller, ControllerError, Outcome, SessionEnv, Status, StreamMessage,
};
use serde_json::{Value, json};
use tungstenite::{Message, WebSocket};

use super::http::{MAX_LIVE_FEEDS, session_cookie};
use super::*;
use crate::cli::{Runner, RunnerOption, new_config_from_cli};
use crate::metrics::Metrics;
use crate::node::test_support::{assert_node_dropped, wait_until};
use crate::node::{Node, NullController};
use crate::server::HttpServer;
use crate::server::tests::support::{self, IO_DEADLINE, RawResponse, connect, read_response};

const SECRET: &str = "console-secret";
const PUSHER: [&str; 3] = ["--pusher_app_id=a", "--pusher_app_key=k", "--pusher_secret=s"];

/// A running server, stopped when dropped.
struct Served {
    runner: Option<Runner>,
    main: Port,
    console: Port,
}

type Client = WebSocket<TcpStream>;

impl Served {
    /// A public server with the console on a port of its own.
    fn new(args: &[&str]) -> Self {
        let console = [&["--debug_console", "--public", "--public_streams"], args].concat();
        Self::start(&console, Arc::new(NullController))
    }

    fn start(args: &[&str], controller: Arc<dyn Controller>) -> Self {
        let [main, console] = ports::reserve_n::<2>();
        let fixed = [
            "--host=127.0.0.1".to_owned(),
            format!("--port={}", main.get()),
            format!("--debug_console_port={}", console.get()),
            format!("--debug_console_secret={SECRET}"),
            "--broker=memory".into(),
            "--broadcast_adapter=http".into(),
            format!("--http_broadcast_port={}", main.get()),
        ];
        let args: Vec<&str> = ["cabby", "--ignore-config-path"]
            .into_iter()
            .chain(fixed.iter().map(String::as_str))
            .chain(args.iter().copied())
            .collect();
        let config = new_config_from_cli(&args, &Default::default(), Vec::new()).expect("valid flags").0;
        let options = vec![
            RunnerOption::Name("Cabby".into()),
            RunnerOption::Controller(Box::new(move |_, _| Ok(controller))),
            RunnerOption::DefaultBroker,
            RunnerOption::DefaultSubscriber,
            RunnerOption::DefaultBroadcaster,
        ];
        let mut runner = Runner::new(config, options).expect("a runner");
        runner.start_serving().expect("the server starts");
        Self { runner: Some(runner), main, console }
    }

    fn node(&self) -> Arc<Node> {
        self.runner.as_ref().and_then(Runner::node).expect("a node")
    }

    fn main(&self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.main.get()))
    }

    fn console(&self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.console.get()))
    }

    /// Sends `GET /_debug…` or `POST /_debug…` to the console with more header lines.
    fn request(&self, line: &str, headers: &[&str], body: &str) -> RawResponse {
        let (method, path) = line.split_once(' ').unwrap();
        let host = format!("Host: {}", self.console());
        let mut head = format!("{method} /_debug{path} HTTP/1.1");
        let own_host = headers.iter().any(|h| h.starts_with("Host:"));
        for header in (!own_host).then_some(host.as_str()).iter().chain(headers) {
            head.push_str(&format!("\r\n{header}"));
        }
        support::request(self.console(), &head, body.as_bytes())
    }

    fn cookie_name(&self) -> String {
        format!("cabby_debug_session_{}", self.console.get())
    }

    /// Signs in; returns the `Cookie` header of the session.
    fn login(&self) -> String {
        let resp = self.request("POST /login", &[], &json!({ "secret": SECRET }).to_string());
        assert_eq!(200, resp.status);
        format!("Cookie: {}", resp.header("set-cookie").unwrap().split(';').next().unwrap())
    }

    fn get(&self, path: &str) -> Value {
        json_body(&self.request(&format!("GET {path}"), &[BEARER], ""))
    }

    fn publish(&self, event: &Value) -> RawResponse {
        self.request("POST /api/publish", &[BEARER], &event.to_string())
    }

    /// Waits for an event of the tape that `matches`.
    fn event(&self, what: &str, matches: impl Fn(&Value) -> bool) -> Value {
        let mut found = None;
        wait_until(what, || {
            found =
                self.get("/api/events?limit=1000")["events"].as_array().unwrap().iter().find(|e| matches(e)).cloned();
            found.is_some()
        });
        found.unwrap()
    }

    fn feed(&self, headers: &[&str]) -> Feed {
        self.feed_as(BEARER, headers)
    }

    fn feed_as(&self, who: &str, headers: &[&str]) -> Feed {
        let mut socket = connect(self.console());
        let headers: String = headers.iter().map(|h| format!("{h}\r\n")).collect();
        let host = self.console();
        write!(socket, "GET /_debug/api/stream HTTP/1.1\r\nHost: {host}\r\n{who}\r\n{headers}\r\n").unwrap();
        let mut reader = BufReader::new(socket);
        let mut head = Vec::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).expect("a response head");
            if line.trim().is_empty() {
                break;
            }
            head.push(line.trim().to_ascii_lowercase());
        }
        Feed { head, reader }
    }

    /// A WebSocket client of `path` that got its first message.
    fn socket(&self, path: &str) -> (Client, Value) {
        let (mut ws, _) = tungstenite::client(format!("ws://{}{path}", self.main()), connect(self.main())).unwrap();
        let welcome = next(&mut ws);
        (ws, welcome)
    }

    fn cable(&self, stream: &str) -> Client {
        let (mut ws, welcome) = self.socket("/cable");
        assert_eq!("welcome", welcome["type"]);
        let identifier = json!({ "channel": "$pubsub", "stream_name": stream }).to_string();
        ws.send(Message::text(json!({ "command": "subscribe", "identifier": identifier }).to_string())).unwrap();
        assert_eq!("confirm_subscription", next(&mut ws)["type"]);
        ws
    }

    /// A Pusher client subscribed to `channel`, as user `42` of a presence channel.
    fn pusher(&self, channel: &str) -> Client {
        let (mut ws, established) = self.socket("/app/k");
        let data: Value = serde_json::from_str(established["data"].as_str().unwrap()).unwrap();
        let (sid, user) = (data["socket_id"].as_str().unwrap(), r#"{"user_id":"42","user_info":{"name":"Ada"}}"#);
        let mut data = json!({ "channel": channel });
        if channel.starts_with("presence-") {
            let signature = crate::pusher::Verifier::new("k", "s").sign(&format!("{sid}:{channel}:{user}"));
            data["auth"] = format!("k:{signature}").into();
            data["channel_data"] = user.into();
        }
        ws.send(Message::text(json!({ "event": "pusher:subscribe", "data": data }).to_string())).unwrap();
        assert_eq!("pusher_internal:subscription_succeeded", next(&mut ws)["event"]);
        ws
    }

    fn stop(&mut self) {
        if let Some(runner) = self.runner.take() {
            for step in runner.shutdownables() {
                step.shutdown().expect("a shutdown step");
            }
        }
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.stop();
        }
    }
}

const BEARER: &str = "Authorization: Bearer console-secret";

/// The next message that is not a ping.
fn next(ws: &mut Client) -> Value {
    loop {
        if let Message::Text(text) = ws.read().expect("a message") {
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["type"] != "ping" {
                return value;
            }
        }
    }
}

fn json_body(resp: &RawResponse) -> Value {
    let body = String::from_utf8_lossy(&resp.body);
    assert_eq!(200, resp.status, "{body}");
    serde_json::from_str(&body).unwrap()
}

struct Feed {
    head: Vec<String>,
    reader: BufReader<TcpStream>,
}

impl Feed {
    /// The next event: its id, name and data; `None` when the response ended.
    fn next(&mut self) -> Option<(Option<u64>, String, Value)> {
        let (mut id, mut name) = (None, String::new());
        loop {
            let mut line = String::new();
            if self.reader.read_line(&mut line).expect("a line") == 0 || line == "0\r\n" {
                return None;
            }
            if let Some(v) = line.strip_prefix("id: ") {
                id = v.trim().rsplit_once(':').map(|(_, id)| id.parse().unwrap());
            } else if let Some(v) = line.strip_prefix("event: ") {
                name = v.trim().to_owned();
            } else if let Some(v) = line.strip_prefix("data: ") {
                return Some((id, name, serde_json::from_str(v).unwrap()));
            }
        }
    }

    /// The next `debug` event's id and channel.
    fn debug(&mut self) -> (u64, String) {
        loop {
            let (id, name, data) = self.next().expect("a live feed");
            if name == "debug" {
                assert_eq!(id, data["id"].as_u64());
                return (id.unwrap(), data["channel"].as_str().unwrap().to_owned());
            }
            assert_eq!(("snapshot", None), (name.as_str(), id));
        }
    }
}

fn assert_secured(resp: &RawResponse, what: &str) {
    for (name, value) in SECURITY_HEADERS {
        assert_eq!(Some(value), resp.header(name), "{what}: {name}");
    }
}

const SECURITY_HEADERS: [(&str, &str); 4] = [
    (
        "content-security-policy",
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; \
         base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
    ),
    ("x-content-type-options", "nosniff"),
    ("referrer-policy", "no-referrer"),
    ("cache-control", "no-store"),
];

#[test]
fn deviation_d248_nothing_is_mounted_or_recorded_when_off() {
    assert!(!Config::default().enabled);
    let served = Served::start(&["--public"], Arc::new(NullController));
    assert!(served.node().debug_tape().is_none());
    assert_eq!(404, support::get(served.main(), "/_debug").status);
    assert!(TcpStream::connect_timeout(&served.console(), Duration::from_secs(1)).is_err(), "no listener");
}

#[test]
fn deviation_d248_port_0_mounts_the_console_on_the_main_server() {
    let served = Served::new(&["--debug_console_port=0"]);
    let resp = support::get(served.main(), "/_debug");
    assert_eq!(200, resp.status);
    assert_secured(&resp, "index");
    assert_eq!(401, support::get(served.main(), "/_debug/api/snapshot").status);
    assert_eq!(200, support::get(served.main(), "/health").status);
    let host = "GET /_debug HTTP/1.1\r\nHost: example.com";
    assert_eq!(403, support::request(served.main(), host, b"").status);
    assert!(TcpStream::connect_timeout(&served.console(), Duration::from_secs(1)).is_err(), "no other listener");
}

#[test]
fn deviation_d248_signing_in_and_out() {
    let served = Served::new(&[]);
    for path in ["snapshot", "streams", "streams/presence?stream=s", "events", "stream", "unknown"] {
        assert_eq!(401, served.request(&format!("GET /api/{path}"), &[], "").status, "{path}");
        let wrong = format!("Cookie: {}=99999999999.0.00", served.cookie_name());
        assert_eq!(401, served.request(&format!("GET /api/{path}"), &[&wrong], "").status, "{path}");
    }
    assert_eq!(401, served.request("POST /api/publish", &[], r#"{"mode":"stream","stream":"s","data":1}"#).status);

    let form = "Content-Type: application/x-www-form-urlencoded";
    for (headers, body) in [(&[][..], json!({ "secret": SECRET }).to_string()), (&[form], format!("secret={SECRET}"))] {
        let resp = served.request("POST /login", headers, &body);
        assert_eq!(200, resp.status);
        let cookie = resp.header("set-cookie").expect("a cookie").to_owned();
        let (pair, attributes) = cookie.split_once("; ").unwrap();
        assert_eq!("Path=/_debug; Max-Age=43200; HttpOnly; SameSite=Strict", attributes);
        assert!(pair.starts_with(&format!("{}=", served.cookie_name())) && !cookie.contains(SECRET), "{cookie}");
        assert_eq!(200, served.request("GET /api/snapshot", &[&format!("Cookie: a=b; {pair}")], "").status);
        assert_eq!(401, served.request("GET /api/snapshot", &[&format!("Cookie: {pair}0")], "").status);
    }
    // Opened without a port (behind a proxy), the cookie has the plain name.
    let resp = served.request("POST /login", &["Host: localhost"], &json!({ "secret": SECRET }).to_string());
    assert!(resp.header("set-cookie").unwrap().starts_with("cabby_debug_session="), "{resp:?}");
    assert_eq!(200, served.request("GET /api/snapshot", &[BEARER], "").status);

    let resp = served.request("POST /logout", &[], "");
    assert_eq!(200, resp.status);
    let cleared = format!("{}=; Path=/_debug; Max-Age=0; HttpOnly; SameSite=Strict", served.cookie_name());
    assert_eq!(Some(cleared.as_str()), resp.header("set-cookie"));

    for body in ["", "{}", r#"{"secret":1}"#, "secret=x"] {
        assert_eq!(400, served.request("POST /login", &[], body).status, "{body}");
    }
    assert_eq!(413, served.request("POST /login", &[], &"x".repeat(4097)).status);
    let tls = session_cookie("name", "/_debug", "v", 1, true);
    assert_eq!("name=v; Path=/_debug; Max-Age=1; HttpOnly; SameSite=Strict; Secure", tls);
}

/// On a TLS listener the session cookie is `Secure`. The console is mounted on
/// a listener made here: a runner would set its certificate for every server
/// this process creates later.
#[test]
fn deviation_d248_the_cookie_of_a_tls_listener_is_secure() {
    let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    let ssl = crate::server::SslConfig {
        cert_path: format!("{fixtures}/server.crt"),
        key_path: format!("{fixtures}/server.key"),
    };
    let served = Served::new(&[]);
    let node = served.node();
    let tape = node.debug_tape().expect("a tape").clone();
    let server = HttpServer::new("127.0.0.1", "0", Some(&ssl), 0).unwrap();
    let config =
        Config { enabled: true, secret: SECRET.into(), allowed_hosts: "127.0.0.1".into(), ..Config::default() };
    let facts = Facts {
        protocols: Vec::new(),
        broker: String::new(),
        pubsub: String::new(),
        broadcast_adapters: Vec::new(),
        pusher: false,
        webhooks: false,
    };
    let metrics = Arc::new(Metrics::new(Vec::new(), 0));
    Console::mount(&config, (&server, "127.0.0.1", 0), (node, tape, metrics), facts).unwrap();
    let host = support::start(&server);
    let _guard = support::ServerGuard(server);
    let mut client = crate::server::tests::tls_client(&ssl, &[]);
    let mut socket = connect(host);
    let mut tls = rustls::Stream::new(&mut client, &mut socket);
    let body = json!({ "secret": SECRET }).to_string();
    write!(tls, "POST /_debug/login HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    let resp = read_response(&mut tls);
    assert_eq!(200, resp.status);
    assert!(resp.header("set-cookie").unwrap().ends_with("; Secure"), "{resp:?}");
}

/// A cookie that signed out is refused, wherever a copy of it is used, and
/// other sessions go on.
#[test]
fn deviation_d248_signing_out_ends_the_session() {
    let served = Served::new(&[]);
    let (cookie, other) = (served.login(), served.login());
    let status = |cookie: &str| served.request("GET /api/snapshot", &[cookie], "").status;
    assert_eq!((200, 200), (status(&cookie), status(&other)));
    let mut feed = served.feed_as(&cookie, &[]);
    assert!(feed.next().is_some());
    assert_eq!(200, served.request("POST /logout", &[&cookie], "").status);
    assert_eq!((401, 200), (status(&cookie), status(&other)));
    assert_eq!(401, served.request("GET /api/stream", &[&cookie], "").status);
    assert_eq!(200, served.publish(&json!({ "mode": "stream", "stream": "after-logout", "data": 1 })).status);
    while let Some((_, kind, data)) = feed.next() {
        assert_ne!(
            Some("after-logout"),
            (kind == "debug").then(|| data["channel"].as_str()).flatten(),
            "post-logout event must not be delivered"
        );
    }
}

/// A browser sends the cookies of `localhost` to every port of it: a console
/// on each of two ports keeps its own session.
#[test]
fn deviation_d248_consoles_on_two_ports_keep_their_sessions() {
    let consoles = [Served::new(&[]), Served::new(&[])];
    let [one, two] = consoles.each_ref().map(Served::login);
    let both = format!("{one}; {}", two.trim_start_matches("Cookie: "));
    let status = |served: &Served| served.request("GET /api/snapshot", &[&both], "").status;
    assert_eq!([200, 200], consoles.each_ref().map(status));
    assert_eq!(200, consoles[0].request("POST /logout", &[&both], "").status);
    assert_eq!([401, 200], consoles.each_ref().map(status));
}

/// The hub reports subscriptions under a lock of its own, so recording them
/// must not wait for the tape.
#[test]
fn deviation_d248_a_stalled_tape_reader_holds_up_nothing() {
    let served = Served::new(&[]);
    let node = served.node();
    // A reader that keeps the tape until told, or for IO_DEADLINE: whatever
    // waits for the tape then goes on, and the test fails instead of hanging.
    let tape = node.debug_tape().unwrap().clone();
    let (held, holds) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let _stalled = tape.ring();
        held.send(()).unwrap();
        let _ = released.recv_timeout(IO_DEADLINE);
    });
    holds.recv().unwrap();
    let mut ws = served.cable("room");
    let sent = StreamMessage { stream: "room".into(), data: r#""hi""#.into(), ..Default::default() };
    node.handle_stream_message(sent).unwrap();
    assert_eq!("hi", next(&mut ws)["message"]);
    let identifier = json!({ "channel": "$pubsub", "stream_name": "room" }).to_string();
    ws.send(Message::text(json!({ "command": "unsubscribe", "identifier": identifier }).to_string())).unwrap();
    wait_until("the subscription to end", || node.hub().streams_size() == 0);
    assert!(!reader.is_finished(), "all of it happened while the reader had the tape");
    release.send(()).unwrap();
    reader.join().unwrap();
    let kinds = || {
        let events = served.get("/api/events");
        events["events"].as_array().unwrap().iter().map(|e| e["kind"].as_str().unwrap().to_owned()).collect::<Vec<_>>()
    };
    wait_until("the events, in order", || kinds() == ["connect", "subscribe", "broadcast", "unsubscribe"]);
}

#[test]
fn deviation_d248_repeated_failures_are_answered_429() {
    let served = Served::new(&[]);
    let wrong = json!({ "secret": "wrong" }).to_string();
    let cookie = served.login();
    for _ in 0..5 {
        assert_eq!(401, served.request("POST /login", &[], &wrong).status);
        assert_eq!(401, served.request("GET /api/snapshot", &["Authorization: Bearer wrong"], "").status);
    }
    let right = json!({ "secret": SECRET }).to_string();
    for resp in [
        served.request("POST /login", &[], &wrong),
        served.request("POST /login", &[], &right),
        served.request("GET /api/snapshot", &[BEARER], ""),
    ] {
        assert_eq!(429, resp.status);
        assert!((1..=60).contains(&resp.header("retry-after").unwrap().parse::<u64>().unwrap()), "{resp:?}");
        assert_secured(&resp, "429");
    }
    assert_eq!(200, served.request("GET /api/snapshot", &[&cookie], "").status, "a session goes on");
}

#[test]
fn deviation_d248_other_hosts_are_refused_on_every_path() {
    let served = Served::new(&[]);
    let port = served.console.get();
    for path in ["", "/", "/app.js", "/api/snapshot"] {
        for host in ["other.example", &format!("other.example:{port}"), "localhost:1"] {
            let resp = served.request(&format!("GET {path}"), &[&format!("Host: {host}"), BEARER], "");
            assert_eq!(403, resp.status, "{host} {path}");
            assert_secured(&resp, "403");
        }
        for host in ["localhost", "127.0.0.1", "[::1]"] {
            for host in [host.to_owned(), format!("{host}:{port}")] {
                let resp = served.request(&format!("GET {path}"), &[&format!("Host: {host}"), BEARER], "");
                assert_eq!(200, resp.status, "{host} {path}");
            }
        }
    }

    let served = Served::new(&["--debug_console_allowed_hosts=debug.example.com"]);
    for (host, status) in [("debug.example.com", 200), ("Debug.Example.com:443", 200), ("localhost", 403)] {
        assert_eq!(status, served.request("GET ", &[&format!("Host: {host}")], "").status, "{host}");
    }
}

#[test]
fn deviation_d248_cross_origin_posts_and_feeds_are_refused() {
    let served = Served::new(&[]);
    let own = format!("Origin: http://{}", served.console());
    let event = json!({ "mode": "stream", "stream": "s", "data": 1 }).to_string();
    let login = json!({ "secret": SECRET }).to_string();
    for (line, body) in [("POST /login", &login), ("POST /logout", &String::new()), ("POST /api/publish", &event)] {
        for other in
            ["Origin: http://other.example", "Origin: null", "Sec-Fetch-Site: cross-site", "Sec-Fetch-Site: same-site"]
        {
            let resp = served.request(line, &[BEARER, other], body);
            assert_eq!(403, resp.status, "{line} {other}");
            assert!(resp.header("set-cookie").is_none());
        }
        assert_eq!(200, served.request(line, &[BEARER, &own, "Sec-Fetch-Site: same-origin"], body).status, "{line}");
    }
    for other in ["Origin: http://other.example", "Sec-Fetch-Site: cross-site"] {
        assert_eq!(403, served.request("GET /api/stream", &[BEARER, other], "").status, "{other}");
    }
    assert_eq!("http/1.1 200 ok", served.feed(&[&own, "Sec-Fetch-Site: same-origin"]).head[0]);
}

#[test]
fn deviation_d248_every_response_has_the_security_headers() {
    let served = Served::new(&["--debug_console_path=/ops/live"]);
    let ask = |line: &str, headers: &str, body: &str| {
        let (method, path) = line.split_once(' ').unwrap();
        let head = format!("{method} /ops/live{path} HTTP/1.1\r\nHost: {}{headers}", served.console());
        support::request(served.console(), &head, body.as_bytes())
    };
    let bearer = format!("\r\n{BEARER}");
    let html = "text/html; charset=utf-8";
    for (line, headers, status, kind) in [
        ("GET ", "", 200, html),
        ("GET /", "", 200, html),
        ("GET /app.css", "", 200, "text/css; charset=utf-8"),
        ("GET /app.js", "", 200, "text/javascript; charset=utf-8"),
        ("GET /api/snapshot", &bearer, 200, "application/json"),
        ("GET /api/snapshot", "", 401, "application/json"),
        ("GET /nothing", "", 404, "application/json"),
        ("GET /api/nothing", &bearer, 404, "application/json"),
        ("GET /login", "", 405, "application/json"),
        ("DELETE /api/events", &bearer, 405, "application/json"),
        ("POST /login", "", 400, "application/json"),
        ("GET /api/events?after=x", &bearer, 400, "application/json"),
    ] {
        let resp = ask(line, headers, "");
        assert_eq!((status, Some(kind)), (resp.status, resp.header("content-type")), "{line}");
        assert_secured(&resp, line);
    }
    assert_eq!(Some("POST"), ask("GET /login", "", "").header("allow"));
    let index = String::from_utf8(ask("GET ", "", "").body).unwrap();
    assert!(index.contains(r#"<script src="/ops/live/app.js" defer></script>"#) && !index.contains("{{"), "{index}");

    let served = Served::new(&[]);
    let feed = served.feed(&[]);
    assert!(feed.head.contains(&"content-type: text/event-stream".to_owned()), "{:?}", feed.head);
    for (name, value) in SECURITY_HEADERS {
        assert!(feed.head.contains(&format!("{name}: {value}").to_ascii_lowercase()), "{name}: {:?}", feed.head);
    }
}

/// The policy allows no inline script or style, and text from clients is
/// never read as markup.
#[test]
fn deviation_d248_the_page_has_nothing_inline_or_external() {
    let (html, css, js) =
        (include_str!("assets/index.html"), include_str!("assets/app.css"), include_str!("assets/app.js"));
    for banned in ["<style", " style=", " onclick=", " onload=", "javascript:", "https://"] {
        assert!(!html.contains(banned), "{banned}");
    }
    assert!(html.matches("<script").count() == 1 && html.contains("defer></script>"));
    for banned in ["innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "Function(", "http"] {
        assert!(!js.contains(banned), "{banned}");
    }
    assert!(!css.contains("url(") && !css.contains("@import"));
}

#[test]
fn deviation_d248_stream_events_reach_subscribers_and_the_tape() {
    let served = Served::new(&["--sse", "--ds"]);
    let mut ws = served.cable("chat/1");
    let open = |target: &str| {
        let mut socket = connect(served.main());
        write!(socket, "GET {target} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
        BufReader::new(socket)
    };
    let mut readers = [
        ("SSE", open("/events?stream=chat/1")),
        ("Durable Streams, SSE", open("/ds/chat/1?offset=now&live=sse")),
        ("Durable Streams, long poll", open("/ds/chat/1?offset=now&live=long-poll")),
    ];
    wait_until("every subscription", || served.get("/api/streams")["streams"][0]["subscribers"] == 4);
    let resp = served.publish(&json!({ "mode": "stream", "stream": "chat/1", "data": { "text": "hi" } }));
    assert_eq!(200, resp.status);
    assert_eq!(json!({ "text": "hi" }), next(&mut ws)["message"]);
    for (name, reader) in &mut readers {
        let (mut event, mut line) = (String::new(), String::new());
        while !event.contains(r#"{"text":"hi"}"#) || (*name == "SSE" && line != "\n") {
            if line.trim().is_empty() {
                event.clear();
            }
            line.clear();
            assert_ne!(0, reader.read_line(&mut line).expect(name), "{name} ended without the message");
            event.push_str(&line);
        }
        assert!(*name != "SSE" || event.contains("id: "), "an SSE client resumes after its ID: {event}");
    }
    drop(readers);
    wait_until("one subscriber left", || served.get("/api/streams")["streams"][0]["subscribers"] == 1);

    let sent = served.event("the broadcast", |e| e["kind"] == "broadcast");
    assert_eq!(("chat/1", "stream"), (sent["channel"].as_str().unwrap(), sent["protocol"].as_str().unwrap()));
    assert_eq!((json!(r#"{"text":"hi"}"#), json!(false)), (sent["payload_preview"].clone(), sent["truncated"].clone()));
    let connected = served.event("the connection", |e| e["kind"] == "connect");
    let subscribed = served.event("the subscription", |e| e["kind"] == "subscribe");
    assert_eq!("chat/1", subscribed["channel"]);
    assert!(connected["id"].as_u64() < subscribed["id"].as_u64() && subscribed["id"].as_u64() < sent["id"].as_u64());

    let streams = served.get("/api/streams?prefix=chat");
    assert_eq!(json!({ "streams": [{ "stream": "chat/1", "kind": "stream", "subscribers": 1 }], "total": 1 }), streams);
    assert_eq!(json!({ "streams": [], "total": 0 }), served.get("/api/streams?prefix=other"));

    let snapshot = served.get("/api/snapshot");
    assert_eq!(json!(1), snapshot["streams"]);
    assert_eq!(json!(1), snapshot["counters"]["broadcast_msg_total"]);
    assert_eq!((json!("memory"), json!(false)), (snapshot["broker"].clone(), snapshot["pusher"].clone()));
    assert_eq!(json!(["action_cable", "sse", "ds"]), snapshot["protocols"]);
    assert_eq!(served.node().id(), snapshot["node_id"]);

    ws.close(None).unwrap();
    let ended = |kind: &str| served.event(kind, |e| e["kind"] == kind);
    assert!(ended("unsubscribe")["id"].as_u64() > sent["id"].as_u64());
    ended("disconnect");

    let pusher = json!({ "mode": "pusher", "channel": "c", "event": "e", "data": 1 });
    let resp = served.publish(&pusher);
    assert_eq!(400, resp.status);
    assert!(String::from_utf8_lossy(&resp.body).contains("Pusher is not configured"), "{resp:?}");
    for invalid in [
        json!([]),
        json!({ "mode": "other", "stream": "s", "data": 1 }),
        json!({ "mode": "stream", "stream": "", "data": 1 }),
        json!({ "mode": "stream", "stream": "s" }),
    ] {
        assert_eq!(400, served.publish(&invalid).status, "{invalid}");
    }
    let large = json!({ "mode": "stream", "stream": "s", "data": "x".repeat(64 * 1024) });
    assert_eq!(413, served.publish(&large).status);
}

#[test]
fn deviation_d248_pusher_events_presence_and_webhooks() {
    let receiver = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("--pusher_webhook_url=http://{}/hook", receiver.local_addr().unwrap());
    let webhooks = [&url, "--pusher_webhook_allow_private_ips", "--pusher_webhook_batch_window=0"];
    let served = Served::new(&[&PUSHER[..], &webhooks[..]].concat());
    let hooks = std::thread::spawn(move || {
        // The first is answered, the second refused for good.
        [200, 400].map(|status| {
            let (mut socket, _) = receiver.accept().unwrap();
            socket.set_read_timeout(Some(IO_DEADLINE)).unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
                if line == "\r\n" {
                    break;
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            write!(socket, "HTTP/1.1 {status} Test\r\nContent-Length: 0\r\n\r\n").unwrap();
            serde_json::from_slice::<Value>(&body).unwrap()["events"][0]["name"].as_str().unwrap().to_owned()
        })
    });

    // Both observers see the channel being occupied: the webhook and the tape.
    let mut ws = served.pusher("presence-room");
    let subscribed = served.event("the subscription", |e| e["kind"] == "subscribe" && e["channel"] == "presence-room");
    assert_eq!("pusher", subscribed["protocol"]);
    assert_eq!(["channel_occupied", "member_added"].map(String::from), hooks.join().unwrap());
    let delivered = |outcome: &str| served.event(outcome, |e| e["kind"] == "webhook" && e["event"] == outcome);
    assert!(delivered("sent")["payload_preview"].as_str().unwrap().contains("channel_occupied"));
    assert!(delivered("failed")["summary"].as_str().unwrap().contains("attempts: 1"));
    let events = served.get("/api/events?limit=1000").to_string();
    assert!(!events.contains("/hook") && !events.contains(SECRET), "{events}");

    let presence = served.get("/api/streams/presence?stream=presence-room");
    assert_eq!(
        (json!(1), json!("42")),
        (presence["total"].clone(), presence["records"][0]["id"].clone()),
        "{presence}"
    );
    assert_eq!(400, served.request("GET /api/streams/presence", &[BEARER], "").status);
    let streams = served.get("/api/streams");
    assert_eq!(json!([{ "stream": "presence-room", "kind": "pusher", "subscribers": 1 }]), streams["streams"]);

    let event = json!({ "mode": "pusher", "channel": "presence-room", "event": "greet", "data": { "text": "hi" } });
    assert_eq!(200, served.publish(&event).status);
    let received = next(&mut ws);
    assert_eq!(
        ("greet", r#"{"text":"hi"}"#),
        (received["event"].as_str().unwrap(), received["data"].as_str().unwrap())
    );
    let sent = served.event("the broadcast", |e| e["kind"] == "broadcast" && e["event"] == "greet");
    assert_eq!(("pusher", "presence-room"), (sent["protocol"].as_str().unwrap(), sent["channel"].as_str().unwrap()));
    assert_eq!((json!(true), json!(true)), {
        let snapshot = served.get("/api/snapshot");
        (snapshot["pusher"].clone(), snapshot["webhooks"].clone())
    });
}

#[test]
fn deviation_d251_the_console_keeps_sign_ins_and_the_streams_of_users_to_itself() {
    let served = Served::new(&PUSHER);
    let verifier = crate::pusher::Verifier::new("k", "s");
    let user = r#"{"id":"42","email":"ada@example.com"}"#;
    let sign_in = |sign: &dyn Fn(&str) -> String| {
        let (mut ws, established) = served.socket("/app/k");
        let data: Value = serde_json::from_str(established["data"].as_str().unwrap()).unwrap();
        let signature = sign(data["socket_id"].as_str().unwrap());
        let signin =
            json!({ "event": "pusher:signin", "data": { "auth": format!("k:{signature}"), "user_data": user } });
        ws.send(Message::text(signin.to_string())).unwrap();
        (next(&mut ws)["event"].clone(), signature, ws)
    };
    let (accepted, signature, mut ws) = sign_in(&|sid| verifier.sign(&format!("{sid}::user::{user}")));
    assert_eq!("pusher:signin_success", accepted);
    let (refused, forged, _) = sign_in(&|_| "f00d".repeat(16));
    assert_eq!("pusher:error", refused);

    // The console reaches a user as the REST API does.
    let event = json!({ "mode": "pusher", "channel": "#server-to-user-42", "event": "greet", "data": {} });
    assert_eq!(200, served.publish(&event).status);
    let received = next(&mut ws);
    assert_eq!((&json!("greet"), &json!("#server-to-user-42")), (&received["event"], &received["channel"]));
    served.event("the broadcast", |e| e["kind"] == "broadcast" && e["event"] == "greet");

    // Not by the internal name of the user's stream, which is not listed.
    let stream = crate::pusher::users::stream("42");
    for event in [
        json!({ "mode": "stream", "stream": stream, "data": {} }),
        json!({ "mode": "stream", "stream": "#server-to-user-42", "data": {} }),
        json!({ "mode": "pusher", "channel": stream, "event": "greet", "data": {} }),
        json!({ "mode": "pusher", "channel": "#server-to-user-", "event": "greet", "data": {} }),
    ] {
        assert_eq!(400, served.publish(&event).status, "{event}");
    }
    assert_eq!(None, served.node().broker().history_since(&stream, 0).unwrap());
    let _cable = served.cable("orders");
    let listed = json!([{ "stream": "orders", "kind": "stream", "subscribers": 1 }]);
    for query in ["limit=1", "limit=200"] {
        let streams = served.get(&format!("/api/streams?{query}"));
        assert_eq!((&listed, &json!(1)), (&streams["streams"], &streams["total"]));
    }
    assert_eq!(0, served.get(&format!("/api/streams?prefix={stream}"))["total"]);

    let tape = served.get("/api/events?limit=1000").to_string();
    for private in [signature.as_str(), &forged, "ada@example.com"] {
        assert!(!tape.contains(private), "{tape}");
    }
}

#[test]
fn deviation_d248_presence_without_a_broker_is_answered_501() {
    let served = Served::new(&["--broker=none"]);
    assert_eq!(501, served.request("GET /api/streams/presence?stream=s", &[BEARER], "").status);
}

#[test]
fn deviation_d248_a_feed_catches_up_and_goes_on() {
    let served = Served::new(&["--debug_console_max_events=3"]);
    let publish = |name: &str| {
        assert_eq!(200, served.publish(&json!({ "mode": "stream", "stream": name, "data": 1 })).status);
    };
    for name in ["a", "b", "c", "d"] {
        publish(name);
    }
    wait_until("the last event", || served.get("/api/snapshot")["events"]["last_id"] == 4);
    let seen = |feed: &mut Feed, n: usize| (0..n).map(|_| feed.debug()).collect::<Vec<_>>();
    let named = |events: &[(u64, &str)]| events.iter().map(|(id, s)| (*id, (*s).to_owned())).collect::<Vec<_>>();

    let mut feed = served.feed(&["Last-Event-ID: 2"]);
    assert_eq!(named(&[(3, "c"), (4, "d")]), seen(&mut feed, 2));
    let mut behind = served.feed(&["Last-Event-ID: 0"]);
    assert_eq!(named(&[(2, "b"), (3, "c"), (4, "d")]), seen(&mut behind, 3), "the oldest is no longer kept");
    let run = served.get("/api/snapshot")["run_id"].as_str().unwrap().to_owned();
    assert_eq!(run, served.get("/api/events")["run_id"]);
    let mut resumed = served.feed(&[&format!("Last-Event-ID: {run}:3")]);
    assert_eq!(named(&[(4, "d")]), seen(&mut resumed, 1));
    // An ID from before a restart, whichever number this run has reached.
    for id in ["900", "other-run:3", "other-run:900"] {
        let mut restarted = served.feed(&[&format!("Last-Event-ID: {id}")]);
        assert_eq!(named(&[(2, "b"), (3, "c"), (4, "d")]), seen(&mut restarted, 3), "{id}");
    }
    let after = |id: &str| served.get(&format!("/api/events?after={id}"))["events"].as_array().unwrap().len();
    assert_eq!((1, 3), (after(&format!("{run}:3")), after("other-run:3")));
    let mut live = served.feed(&[]);
    publish("e");
    assert_eq!(named(&[(5, "e")]), seen(&mut feed, 1));
    assert_eq!(named(&[(5, "e")]), seen(&mut resumed, 1));
    assert_eq!(named(&[(5, "e")]), seen(&mut live, 1), "only events from now on");

    let events = served.get("/api/events?after=3&limit=1");
    assert_eq!((json!(3), json!(5), 1), {
        (events["oldest_id"].clone(), events["last_id"].clone(), events["events"].as_array().unwrap().len())
    });
    assert_eq!("d", events["events"][0]["channel"]);
    assert_eq!("e", served.get("/api/events?limit=1")["events"][0]["channel"]);

    // Snapshots keep coming.
    let mut snapshots = 0;
    while snapshots < 2 {
        let (_, name, data) = live.next().expect("a live feed");
        snapshots += usize::from(name == "snapshot" && data["uptime_seconds"].is_u64());
    }
}

#[test]
fn deviation_d248_open_feeds_are_limited_and_end_with_the_server() {
    let mut served = Served::new(&[]);
    let mut feeds: Vec<Feed> = (0..MAX_LIVE_FEEDS).map(|_| served.feed(&[])).collect();
    assert!(feeds.iter().all(|feed| feed.head[0] == "http/1.1 200 ok"));
    let refused = served.request("GET /api/stream", &[BEARER], "");
    assert_eq!(503, refused.status);
    assert_secured(&refused, "503");

    drop(feeds.pop());
    wait_until("a free slot", || {
        let feed = served.feed(&[]);
        let open = feed.head[0] == "http/1.1 200 ok";
        if open {
            feeds.push(feed);
        }
        open
    });

    let node = Arc::downgrade(&served.node());
    let started = std::time::Instant::now();
    served.stop();
    assert!(started.elapsed() < IO_DEADLINE, "the feeds do not hold the shutdown");
    for feed in &mut feeds {
        while feed.next().is_some() {}
    }
    assert_node_dropped(&node, IO_DEADLINE);
}

/// An application that refuses connections to `/cable?token=no`, and fails
/// every command.
struct Failing;

impl Controller for Failing {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn authenticate(&self, _: &str, env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        let url = env.map_or("", |env| env.url.as_ref());
        if url.contains("token=error") {
            return Outcome { result: None, error: Some(ControllerError::new("the application is down")) };
        }
        let refused = url.contains("token=no");
        let status = if refused { Status::Failure } else { Status::Success };
        let transmissions = vec![json!({ "type": if refused { "disconnect" } else { "welcome" } }).to_string()];
        let result = ConnectResult { status, transmissions, identifier: "user-1".into(), ..Default::default() };
        Outcome { result: Some(result), error: None }
    }
    fn subscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: Some(ControllerError::new("the application is down")) }
    }
    fn unsubscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: None }
    }
    fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: None }
    }
    fn disconnect(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &[String]) -> Result<(), ControllerError> {
        Ok(())
    }
}

#[test]
fn deviation_d248_application_errors_are_on_the_tape_without_request_details() {
    let served = Served::start(&["--debug_console"], Arc::new(Failing));
    let error = |call: &str, text: &str| {
        served.event(text, |e| {
            e["kind"] == "error" && e["event"] == call && e["summary"].as_str().unwrap().contains(text)
        })
    };
    let (mut ws, _) = served.socket("/cable?token=yes");
    ws.send(Message::text(r#"{"command":"subscribe","identifier":"{\"channel\":\"Chat\"}"}"#)).unwrap();
    assert_eq!("action_cable", error("subscribe", "the application is down")["protocol"]);
    let (_refused, _) = served.socket("/cable?token=no");
    error("authenticate", "Connection rejected");
    let connect_to = |query: &str| {
        tungstenite::client(format!("ws://{}/cable?{query}", served.main()), connect(served.main())).unwrap().0
    };
    let _failed = connect_to("token=error");
    error("authenticate", "the application is down");

    let events = served.get("/api/events?limit=1000");
    let connects = events["events"].as_array().unwrap().iter().filter(|e| e["kind"] == "connect").count();
    assert_eq!(1, connects, "refused clients never connected");
    assert!(events.to_string().contains("user-1") && !events.to_string().contains("token="), "{events}");
}

#[test]
fn deviation_d248_settings_are_checked_when_enabled() {
    let valid = Config { enabled: true, secret: SECRET.into(), ..Config::default() };
    assert_eq!(Ok(()), valid.validate());
    type Change = fn(&mut Config);
    let cases: [(&str, Change); 13] = [
        ("--debug_console_secret", |c| c.secret.clear()),
        ("--debug_console_secret", |c| c.secret = "  ".into()),
        ("--debug_console_secret", |c| c.secret = "none".into()),
        ("--debug_console_host", |c| c.host.clear()),
        ("--debug_console_path", |c| c.path.clear()),
        ("--debug_console_path", |c| c.path = "/".into()),
        ("--debug_console_path", |c| c.path = "debug".into()),
        ("--debug_console_path", |c| c.path = "/debug/".into()),
        ("--debug_console_path", |c| c.path = "/a/../b".into()),
        ("--debug_console_path", |c| c.path = "/a;b\"<".into()),
        ("--debug_console_max_events", |c| c.max_events = 0),
        ("--debug_console_max_events", |c| c.max_events = MAX_EVENTS_LIMIT + 1),
        ("--debug_console_allowed_hosts", |c| c.allowed_hosts = "*".into()),
    ];
    for (flag, change) in cases {
        let mut config = valid.clone();
        change(&mut config);
        assert!(config.validate().unwrap_err().contains(flag), "{config:?}");
        config.enabled = false;
        assert_eq!(Ok(()), config.validate());
    }
    assert!(!format!("{valid:?}").contains(SECRET));

    let warned = |host: &str, port, server: &str, tls| {
        Config { host: host.into(), port, ..valid.clone() }.exposure_warning(server, tls).is_some()
    };
    assert!(warned("0.0.0.0", 1, "localhost", false) && warned("127.0.0.1", 0, "", false));
    assert!(!warned("0.0.0.0", 1, "0.0.0.0", true));
    for host in ["127.0.0.1", "::1", "[::1]", "localhost"] {
        assert!(!warned(host, 1, "0.0.0.0", false) && !warned("0.0.0.0", 0, host, false), "{host}");
    }
}
