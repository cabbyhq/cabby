//! D-200: per-connection limits on every client endpoint, mounted as the
//! runner mounts them (Action Cable over WebSocket, Pusher, SSE, Durable
//! Streams) on one node, server and memory broker. The tests read the
//! tokens taken from each session's token buckets.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::broker::{self as core_broker, Broker};
use cabby_core::common::{
    CommandResult, ConnectResult, Controller, ControllerError, Outcome, SessionEnv, Status, StreamMessage,
};
use cabby_core::router::RouterController;
use cabby_core::streams::{self, StreamsController};
use serde_json::{Value, json};
use tungstenite::{ClientRequestBuilder, WebSocket};

use super::session_options::default_websocket_handler;
use crate::config::Config;
use crate::metrics::{Instrumenter, Metrics};
use crate::node::test_support::{Auth, assert_counted, wait_until};
use crate::node::{
    self, Bucket, Clock, DisconnectReason, LegacySubscriber, Limits, METRICS_FAILED_COMMAND_RECEIVED, Node, NodeOption,
    Rate, Session, SystemClock, Ticker, Timer,
};
use crate::server::HttpServer;
use crate::server::tests::support::{connect, start};
use crate::{ds, pusher, sse, ws};

const PUSHER_KEY: &str = "278d425bdf160c739803";

/// A bucket of `burst` tokens that gets no token back within a test.
fn burst(burst: u32) -> Option<Rate> {
    Some(Rate { interval: Duration::from_secs(3600), burst })
}

/// The identifier of the public stream `name`.
fn stream(name: &str) -> String {
    json!({"channel": "$pubsub", "stream_name": name}).to_string()
}

/// The system clock, its `now` moved on by [`SkewedClock::advance`]: time
/// for the token buckets passes at once, timers keep real time.
#[derive(Default)]
struct SkewedClock {
    skew: Mutex<Duration>,
}

impl SkewedClock {
    fn advance(&self, by: Duration) {
        *self.skew.lock().unwrap_or_else(PoisonError::into_inner) += by;
    }
}

impl Clock for SkewedClock {
    fn now(&self) -> Instant {
        Instant::now() + *self.skew.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn after(&self, delay: Duration, f: Box<dyn FnOnce() + Send>) -> Box<dyn Timer> {
        SystemClock.after(delay, f)
    }
    fn ticker(&self, period: Duration) -> Arc<dyn Ticker> {
        SystemClock.ticker(period)
    }
}

/// What a [`Counting`] controller runs at each subscribe call, with the
/// session's id.
type OnSubscribe = Box<dyn Fn(&str) + Send + Sync>;

/// `inner`, counting the subscribe calls it gets; each call runs `on_subscribe`
/// first, with the session's id, when set.
struct Counting<C> {
    inner: Arc<C>,
    subscribes: AtomicUsize,
    on_subscribe: OnceLock<OnSubscribe>,
}

impl<C: Controller> Controller for Counting<C> {
    fn start(&self) -> Result<(), ControllerError> {
        self.inner.start()
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        self.inner.shutdown()
    }
    fn authenticate(&self, sid: &str, env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        self.inner.authenticate(sid, env)
    }
    fn subscribe(&self, sid: &str, env: Option<&SessionEnv>, ids: &str, channel: &str) -> Outcome<CommandResult> {
        self.subscribes.fetch_add(1, Ordering::SeqCst);
        if let Some(f) = self.on_subscribe.get() {
            f(sid);
        }
        self.inner.subscribe(sid, env, ids, channel)
    }
    fn unsubscribe(&self, sid: &str, env: Option<&SessionEnv>, ids: &str, channel: &str) -> Outcome<CommandResult> {
        self.inner.unsubscribe(sid, env, ids, channel)
    }
    fn perform(&self, sid: &str, env: Option<&SessionEnv>, ids: &str, ch: &str, data: &str) -> Outcome<CommandResult> {
        self.inner.perform(sid, env, ids, ch, data)
    }
    fn disconnect(
        &self,
        sid: &str,
        env: Option<&SessionEnv>,
        ids: &str,
        subs: &[String],
    ) -> Result<(), ControllerError> {
        self.inner.disconnect(sid, env, ids, subs)
    }
}

/// Metrics that count the gauge increments, and drop everything else.
struct GaugeIncrements(Arc<AtomicUsize>);

impl Instrumenter for GaugeIncrements {
    fn counter_increment(&self, _name: &str) {}
    fn counter_add(&self, _name: &str, _value: u64) {}
    fn gauge_increment(&self, _name: &str) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn gauge_decrement(&self, _name: &str) {}
    fn gauge_set(&self, _name: &str, _value: u64) {}
    fn register_counter(&self, _name: &str, _desc: &str) {}
    fn register_gauge(&self, _name: &str, _desc: &str) {}
    fn register_labeled_counter(&self, _: &str, _: &str, _: &'static str, _: &'static [&'static str]) {}
    fn labeled_counter_increment(&self, _name: &str, _value: &str) {}
}

/// A node with `limits` behind every client endpoint: `/cable` (Action
/// Cable), the Pusher path, `/events` (SSE) and `/ds/*` (Durable Streams).
/// Connections are authenticated; public streams and Pusher channels can be
/// subscribed to.
struct Served {
    node: Arc<Node>,
    limits: Limits,
    metrics: Arc<Metrics>,
    /// The `$pubsub` controller (public streams).
    pubsub: Arc<Counting<StreamsController>>,
    /// The times the SSE endpoint counted an active client.
    sse_clients: Arc<AtomicUsize>,
    addr: SocketAddr,
    server: Arc<HttpServer>,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.shutdown();
    }
}

impl Served {
    fn new(limits: Limits) -> Self {
        Self::with_clock(limits, Arc::new(SystemClock))
    }

    fn with_clock(limits: Limits, clock: Arc<dyn Clock>) -> Self {
        let metrics = Arc::new(Metrics::new(Vec::new(), 0));
        let config = node::Config { disconnect_mode: node::DISCONNECT_MODE_NEVER.into(), ..node::Config::new() };
        let opts =
            vec![NodeOption::Instrumenter(metrics.clone()), NodeOption::Limits(limits), NodeOption::Clock(clock)];
        let node = Node::new(config, opts);
        let memory = Arc::new(core_broker::Memory::new(
            Some(Arc::new(LegacySubscriber::new(node.clone()))),
            Some(node.clone()),
            &core_broker::Config::new(),
            Arc::new(core_broker::SystemClock),
        ));
        memory.set_epoch("ep");
        let broker: Arc<dyn Broker> = memory.clone();
        broker.start().unwrap();
        node.set_broker(broker.clone());
        // A Durable Streams read from `1::ep` finds nothing new and waits live.
        let first = StreamMessage { stream: "s".into(), data: r#"{"n":1}"#.into(), ..Default::default() };
        broker.handle_broadcast(&first).unwrap();

        let pusher_conf = pusher::Config {
            app_id: "app".into(),
            app_key: PUSHER_KEY.into(),
            secret: "s".into(),
            ..pusher::Config::new()
        };
        let streams = Arc::new(StreamsController::for_config(&streams::Config {
            public: true,
            presence: true,
            ..streams::Config::new()
        }));
        let mut router =
            RouterController::new(Auth::transmitting(Some(Status::Success), vec![r#"{"type":"welcome"}"#.into()]));
        router
            .route(pusher::CHANNEL_NAME, Arc::new(pusher::Controller::new(Some(broker.clone()), pusher_conf.clone())))
            .unwrap();
        let pubsub = Arc::new(Counting {
            inner: streams.clone(),
            subscribes: AtomicUsize::new(0),
            on_subscribe: OnceLock::new(),
        });
        router.route("$pubsub", pubsub.clone()).unwrap();
        node.set_controller(Arc::new(router));
        node.start().unwrap();

        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        let shutdown = server.shutdown_token();
        let ds_conf = ds::Config { skip_auth: true, poll_interval: 1, ..ds::Config::new() };
        server.setup_handler("/cable", default_websocket_handler(node.clone(), &Config::new()));
        server.setup_handler(
            &pusher_conf.websocket_path(),
            pusher::websocket_handler(node.clone(), &pusher_conf, &ws::Config::new(), None, 15),
        );
        let sse_clients = Arc::new(AtomicUsize::new(0));
        let sse_metrics = Arc::new(GaugeIncrements(sse_clients.clone()));
        server.setup_handler(
            "/events",
            sse::handler(node.clone(), Some(sse_metrics), shutdown.clone(), None, &sse::Config::new()),
        );
        server.setup_handler(
            "/ds/*",
            ds::handler(node.clone(), broker, Some(streams), None, shutdown, None, &ds_conf).unwrap(),
        );
        let addr = start(&server);
        Self { node, limits, metrics, pubsub, sse_clients, addr, server }
    }

    /// The one session connected, once it is.
    fn session(&self) -> Arc<Session> {
        wait_until("one session", || self.node.hub().sessions().len() == 1);
        self.node.hub().sessions().pop().unwrap()
    }

    /// Waits until no session is connected.
    fn no_sessions(&self) {
        wait_until("no session", || self.node.hub().sessions().is_empty());
    }

    fn failed_commands(&self) -> u64 {
        self.metrics.counter(METRICS_FAILED_COMMAND_RECEIVED).map_or(0, |c| c.value())
    }

    /// The tokens taken from a session's command and whisper buckets.
    fn taken(&self, s: &Session) -> (u32, u32) {
        let taken = |bucket| self.limits.rate(bucket).map_or(0, |r| s.limits().taken(bucket, r, Instant::now()));
        (taken(Bucket::Command), taken(Bucket::Whisper))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Protocol {
    ActionCable,
    Pusher,
}

impl Protocol {
    /// The client ping, free of charge: the server answers it once it has
    /// handled the commands sent before.
    fn ping(self) -> Value {
        match self {
            Self::ActionCable => json!({"command": "ping"}),
            Self::Pusher => json!({"event": "pusher:ping", "data": {}}),
        }
    }

    fn is_pong(self, frame: &Value) -> bool {
        match self {
            Self::ActionCable => frame["type"] == "pong",
            Self::Pusher => frame["event"] == "pusher:pong",
        }
    }
}

/// A WebSocket client of `/cable` or the Pusher endpoint.
struct Client {
    ws: WebSocket<TcpStream>,
    protocol: Protocol,
}

impl Client {
    fn connect(served: &Served, protocol: Protocol) -> Self {
        let (path, welcome) = match protocol {
            Protocol::ActionCable => ("/cable".to_owned(), ("type", "welcome")),
            Protocol::Pusher => (format!("/app/{PUSHER_KEY}"), ("event", "pusher:connection_established")),
        };
        let uri = format!("ws://{}{path}", served.addr).parse().unwrap();
        let mut req = ClientRequestBuilder::new(uri);
        if protocol == Protocol::ActionCable {
            req = req.with_sub_protocol("actioncable-v1-json");
        }
        let (ws, _) = tungstenite::client(req, connect(served.addr)).expect("handshake");
        let mut client = Self { ws, protocol };
        let first = client.recv().expect("a welcome");
        assert_eq!(welcome.1, first[welcome.0], "{first}");
        client
    }

    fn send(&mut self, frame: &Value) {
        self.ws.send(tungstenite::Message::text(frame.to_string())).expect("send");
    }

    /// The next frame, server pings left out; `None` once the server closes.
    fn recv(&mut self) -> Option<Value> {
        loop {
            match self.ws.read() {
                Ok(tungstenite::Message::Text(t)) => {
                    let frame: Value = serde_json::from_str(t.as_str()).unwrap();
                    if frame["type"] != "ping" {
                        return Some(frame);
                    }
                }
                Ok(tungstenite::Message::Close(_)) | Err(_) => return None,
                Ok(_) => {}
            }
        }
    }

    /// Sends `frame` (if any), then a ping; the frames answered before the pong.
    fn exchange(&mut self, frame: Option<&Value>) -> Vec<Value> {
        self.exchange_text(frame.map(Value::to_string).as_deref())
    }

    /// [`Client::exchange`] for a frame already written out.
    fn exchange_text(&mut self, frame: Option<&str>) -> Vec<Value> {
        if let Some(frame) = frame {
            self.ws.send(tungstenite::Message::text(frame)).expect("send");
        }
        self.send(&self.protocol.ping());
        let mut answered = Vec::new();
        loop {
            let frame = self.recv().expect("the pong");
            if self.protocol.is_pong(&frame) {
                return answered;
            }
            answered.push(frame);
        }
    }

    /// Sends `frame`, which overruns the client's limits: the server answers
    /// with `disconnect` and closes.
    fn overrun(&mut self, frame: &Value) -> Value {
        self.send(frame);
        let disconnect = self.recv().expect("the disconnect");
        assert_eq!(None, self.recv(), "closed after {disconnect}");
        disconnect
    }
}

/// Sends an HTTP request whose response streams; the reader of the response.
fn send(addr: SocketAddr, method: &str, target: &str, body: &str) -> BufReader<TcpStream> {
    let mut stream = connect(addr);
    write!(stream, "{method} {target} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    BufReader::new(stream)
}

/// The status of a response, read up to the end of its status line.
fn status(r: &mut impl BufRead) -> u16 {
    let mut line = String::new();
    r.read_line(&mut line).unwrap();
    line.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or_else(|| panic!("{line:?}"))
}

/// [`send`], and the response's status.
fn open(addr: SocketAddr, method: &str, target: &str, body: &str) -> (u16, BufReader<TcpStream>) {
    let mut r = send(addr, method, target, body);
    (status(&mut r), r)
}

/// A live Durable Streams read in each mode: SSE from the start, a long-poll
/// that waits for what follows the stream's first message.
const DS_LIVE_READS: [&str; 2] = ["/ds/s?offset=-1&live=sse", "/ds/s?offset=1::ep&live=long-poll"];

/// Reads until `needle` has been read.
fn read_until(r: &mut impl BufRead, needle: &str) {
    let mut seen = String::new();
    while !seen.contains(needle) {
        let mut line = String::new();
        assert!(r.read_line(&mut line).unwrap() > 0, "EOF before {needle:?}: {seen}");
        seen.push_str(&line);
    }
}

/// What follows the status line, up to the end of the chunked body.
fn read_body(r: &mut impl BufRead) -> String {
    let mut rest = String::new();
    loop {
        let mut line = String::new();
        assert!(r.read_line(&mut line).unwrap() > 0, "EOF before the end of the body: {rest}");
        if line == "0\r\n" {
            return rest;
        }
        rest.push_str(&line);
    }
}

/// A POST to `/events` subscribing to each stream, one command a line.
fn sse_batch(streams: &[Value]) -> String {
    streams.iter().map(|cmd| format!("{cmd}\n")).collect()
}

fn subscribe(id: &str) -> Value {
    json!({"command": "subscribe", "identifier": id})
}

/// Pins D-200: every client operation costs its bucket exactly one token,
/// on every transport: a subscribe (each one of an SSE batch, and with a
/// history request in it), unsubscribe, perform, history, presence, join,
/// leave and an unknown command a command token, a whisper or Pusher client
/// event a whisper token. Pings and pongs (each exchange ends with a ping),
/// `pusher:ping` and `pusher:signin` cost nothing; Durable Streams reads
/// are not limited.
#[test]
fn deviation_d200_each_operation_costs_one_token() {
    let limits = Limits { max_subscriptions: None, commands: burst(1000), whispers: burst(1000) };
    let (s, t) = (stream("s"), stream("t"));

    let cable: Vec<(&str, Option<Value>, (u32, u32))> = vec![
        ("subscribe", Some(subscribe(&s)), (1, 0)),
        (
            "subscribe with history",
            Some(json!({"command": "subscribe", "identifier": t, "history": {"since": 1}})),
            (1, 0),
        ),
        ("message", Some(json!({"command": "message", "identifier": s, "data": "{\"action\":\"speak\"}"})), (1, 0)),
        ("history", Some(json!({"command": "history", "identifier": s, "history": {"since": 1}})), (1, 0)),
        ("presence", Some(json!({"command": "presence", "identifier": s})), (1, 0)),
        ("join", Some(json!({"command": "join", "identifier": s, "presence": {"id": "u1", "info": "x"}})), (1, 0)),
        ("leave", Some(json!({"command": "leave", "identifier": s})), (1, 0)),
        ("whisper", Some(json!({"command": "whisper", "identifier": s, "data": {"typing": true}})), (0, 1)),
        ("unsubscribe", Some(json!({"command": "unsubscribe", "identifier": s})), (1, 0)),
        ("unknown", Some(json!({"command": "shout", "identifier": t})), (1, 0)),
        ("pong", Some(json!({"command": "pong"})), (0, 0)),
        ("ping", None, (0, 0)),
    ];
    let pusher: Vec<(&str, Option<Value>, (u32, u32))> = vec![
        ("pusher:subscribe", Some(json!({"event": "pusher:subscribe", "data": {"channel": "chat"}})), (1, 0)),
        ("client event", Some(json!({"event": "client-typing", "channel": "chat", "data": {}})), (0, 1)),
        ("pusher:unsubscribe", Some(json!({"event": "pusher:unsubscribe", "data": {"channel": "chat"}})), (1, 0)),
        ("pusher:pong", Some(json!({"event": "pusher:pong", "data": {}})), (0, 0)),
        ("pusher:ping", None, (0, 0)),
    ];
    for (protocol, ops) in [(Protocol::ActionCable, cable), (Protocol::Pusher, pusher)] {
        let served = Served::new(limits);
        let mut client = Client::connect(&served, protocol);
        let session = served.session();
        for (name, op, tokens) in ops {
            let before = served.taken(&session);
            client.exchange(op.as_ref());
            let after = served.taken(&session);
            assert_eq!(tokens, (after.0 - before.0, after.1 - before.1), "{protocol:?} {name}");
        }
        if protocol == Protocol::Pusher {
            // An event the server does not take: the session reads no command
            // after it (D-074), so the client goes, and nothing was charged.
            let before = served.taken(&session);
            client.send(&json!({"event": "pusher:signin", "data": {"auth": "a", "user_data": "{}"}}));
            drop(client);
            served.no_sessions();
            assert_eq!(before, served.taken(&session), "pusher:signin");
        }
    }

    // SSE: a GET subscribes once, a POST once per command.
    let served = Served::new(limits);
    let with_history = json!({"command": "subscribe", "identifier": stream("u"), "history": {"since": 1}});
    for (name, method, target, body, tokens) in [
        ("GET", "GET", "/events?stream=s", String::new(), 1),
        ("POST", "POST", "/events", sse_batch(&[subscribe(&s), subscribe(&t), with_history]), 3),
    ] {
        let (status, r) = open(served.addr, method, target, &body);
        assert_eq!(200, status, "SSE {name}");
        assert_eq!((tokens, 0), served.taken(&served.session()), "SSE {name}");
        drop(r);
        served.no_sessions();
    }

    // Durable Streams: a live read is not limited, and makes no bucket.
    let served = Served::new(limits);
    for target in DS_LIVE_READS {
        let mut r = send(served.addr, "GET", target, "");
        let session = served.session();
        status(&mut r);
        drop(r);
        served.no_sessions();
        assert!(!session.has_limits(), "{target}");
    }
}

/// `frame` with its `"DEEP"` string replaced by an array nested deeper than
/// the default decoder goes (D-056).
fn deep(frame: &Value) -> String {
    frame.to_string().replace(r#""DEEP""#, &format!("{}{}", "[".repeat(5000), "]".repeat(5000)))
}

/// Pins D-216 with D-200: a message that needs a deep decode takes a command
/// token before it, which its command uses: whatever its command, it costs
/// one command token in all, on top of a whisper or client event's whisper
/// token; a held unsubscribe and the leave of a joined presence, which take
/// a token without being refused, use that one too.
#[test]
fn deviation_d216_a_deep_message_costs_one_command_token() {
    let limits = Limits { max_subscriptions: None, commands: burst(1000), whispers: burst(1000) };
    let s = stream("s");
    let cable: Vec<(&str, Value, (u32, u32))> = vec![
        ("subscribe", json!({"command": "subscribe", "identifier": s, "data": "DEEP"}), (1, 0)),
        ("message", json!({"command": "message", "identifier": s, "data": "DEEP"}), (1, 0)),
        ("whisper", json!({"command": "whisper", "identifier": s, "data": "DEEP"}), (1, 1)),
        ("join", json!({"command": "join", "identifier": s, "presence": {"id": "u1", "info": "x"}}), (1, 0)),
        ("leave of the joined presence", json!({"command": "leave", "identifier": s, "data": "DEEP"}), (1, 0)),
        ("leave of no presence", json!({"command": "leave", "identifier": s, "data": "DEEP"}), (1, 0)),
        ("held unsubscribe", json!({"command": "unsubscribe", "identifier": s, "data": "DEEP"}), (1, 0)),
        ("unsubscribe of nothing held", json!({"command": "unsubscribe", "identifier": s, "data": "DEEP"}), (1, 0)),
        ("ping", json!({"command": "ping", "data": "DEEP"}), (1, 0)),
    ];
    let pusher: Vec<(&str, Value, (u32, u32))> = vec![
        ("pusher:subscribe", json!({"event": "pusher:subscribe", "data": {"channel": "chat"}}), (1, 0)),
        ("client event", json!({"event": "client-typing", "channel": "chat", "data": "DEEP"}), (1, 1)),
    ];
    for (protocol, ops) in [(Protocol::ActionCable, cable), (Protocol::Pusher, pusher)] {
        let served = Served::new(limits);
        let mut client = Client::connect(&served, protocol);
        let session = served.session();
        for (name, op, tokens) in ops {
            let frame = if op.to_string().contains(r#""DEEP""#) { deep(&op) } else { op.to_string() };
            let before = served.taken(&session);
            client.exchange_text(Some(&frame));
            let after = served.taken(&session);
            assert_eq!(tokens, (after.0 - before.0, after.1 - before.1), "{protocol:?} {name}");
        }
    }
}

/// Pins D-200: with no limit set, the commands of a session, joins, leaves
/// and unsubscribes included, make no token bucket; nor do deep messages
/// (D-216).
#[test]
fn deviation_d200_no_limits_no_buckets() {
    let served = Served::new(Limits::default());
    let mut client = Client::connect(&served, Protocol::ActionCable);
    let s = stream("s");
    for op in [
        subscribe(&s),
        json!({"command": "message", "identifier": s, "data": "{}"}),
        json!({"command": "whisper", "identifier": s, "data": {}}),
        json!({"command": "join", "identifier": s, "presence": {"id": "u1", "info": "x"}}),
        json!({"command": "leave", "identifier": s}),
        json!({"command": "leave", "identifier": s}),
        json!({"command": "unsubscribe", "identifier": s}),
        json!({"command": "unsubscribe", "identifier": s}),
    ] {
        client.exchange(Some(&op));
    }
    for op in
        [json!({"command": "ping", "data": "DEEP"}), json!({"command": "message", "identifier": s, "data": "DEEP"})]
    {
        client.exchange_text(Some(&deep(&op)));
    }
    assert!(!served.session().has_limits());
}

/// Pins D-200: a session holds at most `max_subscriptions_per_session`
/// subscriptions, on every transport. One over the cap gets
/// `reject_subscription` (Action Cable, SSE) or `pusher:subscription_error`
/// with status 429; an SSE request goes on with its other subscriptions.
/// Durable Streams reads are not limited.
#[test]
fn deviation_d200_the_subscription_cap_on_every_transport() {
    let cap = |max| Limits { max_subscriptions: Some(max), ..Limits::default() };
    let (s, t) = (stream("s"), stream("t"));

    let served = Served::new(cap(1));
    let mut cable = Client::connect(&served, Protocol::ActionCable);
    assert_eq!("confirm_subscription", cable.exchange(Some(&subscribe(&s)))[0]["type"]);
    assert_eq!(vec![json!({"type": "reject_subscription", "identifier": t})], cable.exchange(Some(&subscribe(&t))));
    cable.exchange(Some(&json!({"command": "unsubscribe", "identifier": s})));
    assert_eq!("confirm_subscription", cable.exchange(Some(&subscribe(&t)))[0]["type"], "the cap counts held ones");
    drop(cable);
    served.no_sessions();

    let mut client = Client::connect(&served, Protocol::Pusher);
    let pusher_subscribe = |channel: &str| json!({"event": "pusher:subscribe", "data": {"channel": channel}});
    let got = client.exchange(Some(&pusher_subscribe("a")));
    assert_eq!("pusher_internal:subscription_succeeded", got[0]["event"], "{got:?}");
    let got = client.exchange(Some(&pusher_subscribe("b")));
    assert_eq!(1, got.len(), "{got:?}");
    assert_subscription_error(&got[0], "b", "too many subscriptions");
    drop(client);
    served.no_sessions();

    let (status, mut r) = open(served.addr, "POST", "/events", &sse_batch(&[subscribe(&s), subscribe(&t)]));
    assert_eq!(200, status);
    read_until(&mut r, "event: confirm_subscription");
    read_until(&mut r, "event: reject_subscription");
    assert_eq!(1, served.session().subscriptions().channels().len());
    drop(r);
    served.no_sessions();

    // Not even a cap of none (which no setting makes) limits a Durable
    // Streams read. A long-poll that gets nothing ends with 204.
    let served = Served::new(cap(0));
    for (target, ok) in DS_LIVE_READS.into_iter().zip([200, 204]) {
        assert_eq!(ok, open(served.addr, "GET", target, "").0, "{target}");
    }
    assert_counted(&served.metrics, None);
}

fn assert_subscription_error(frame: &Value, channel: &str, error: &str) {
    assert_eq!("pusher:subscription_error", frame["event"], "{frame}");
    assert_eq!(channel, frame["channel"], "{frame}");
    let data: Value = serde_json::from_str(frame["data"].as_str().expect("data as a string")).unwrap();
    assert_eq!(json!({"type": "LimitReached", "error": error, "status": 429}), data);
}

/// Pins D-200: an Action Cable client out of command tokens gets
/// `reject_subscription` for a subscribe, and nothing for its other commands,
/// which count as failed; one out of whisper tokens gets nothing either. Its
/// `3 × burst`-th refusal by one bucket within 10 s disconnects it with
/// `rate_limited`, free to reconnect, counted once in `disconnects_total`.
#[test]
fn deviation_d200_an_action_cable_client_out_of_tokens() {
    let served = Served::new(Limits { max_subscriptions: None, commands: burst(2), whispers: burst(1) });
    let mut client = Client::connect(&served, Protocol::ActionCable);
    let (s, t) = (stream("s"), stream("t"));
    let on_s = |command: &str| json!({"command": command, "identifier": s, "data": "{}", "history": {"since": 1}});

    assert_eq!("confirm_subscription", client.exchange(Some(&subscribe(&s)))[0]["type"]);
    client.exchange(Some(&json!({"command": "whisper", "identifier": s, "data": {}})));
    client.exchange(Some(&on_s("presence")));

    // Out of tokens: refusals 1 and 2 of 6.
    assert_eq!(vec![json!({"type": "reject_subscription", "identifier": t})], client.exchange(Some(&subscribe(&t))));
    for command in ["message", "whisper", "history", "presence", "join"] {
        let failed = served.failed_commands();
        assert_eq!(Vec::<Value>::new(), client.exchange(Some(&on_s(command))), "{command}");
        assert_eq!(failed + 1, served.failed_commands(), "{command}");
    }
    assert_counted(&served.metrics, None);

    let disconnect = client.overrun(&on_s("message"));
    assert_eq!(json!({"type": "disconnect", "reason": "rate_limited", "reconnect": true}), disconnect);
    assert_counted(&served.metrics, Some(DisconnectReason::RateLimited));
    served.no_sessions();
    assert_counted(&served.metrics, Some(DisconnectReason::RateLimited));
}

/// Pins D-200: a Pusher client out of command tokens gets
/// `pusher:subscription_error` with status 429 for a subscription; one out of
/// whisper tokens gets `pusher:error` with code 4301 for a client event,
/// which counts as failed. A subscription with a signature that does not
/// verify gets the rejection it gets with no limit. Its `3 × burst`-th
/// refusal by one bucket within 10 s disconnects it (`pusher:error` 4200,
/// `rate_limited`), counted once.
#[test]
fn deviation_d200_a_pusher_client_out_of_tokens() {
    let served = Served::new(Limits { max_subscriptions: None, commands: burst(1), whispers: burst(1) });
    let mut client = Client::connect(&served, Protocol::Pusher);
    let pusher_subscribe = |channel: &str| json!({"event": "pusher:subscribe", "data": {"channel": channel}});
    let typing = json!({"event": "client-typing", "channel": "chat", "data": {}});

    assert_eq!("pusher_internal:subscription_succeeded", client.exchange(Some(&pusher_subscribe("chat")))[0]["event"]);
    assert_eq!(Vec::<Value>::new(), client.exchange(Some(&typing)));
    let failed = served.failed_commands();
    let got = client.exchange(Some(&typing));
    assert_eq!(vec![json!({"event": "pusher:error", "data": {"message": "rate limited", "code": 4301}})], got);
    assert_eq!(failed + 1, served.failed_commands(), "a refused client event");

    let got = client.exchange(Some(&pusher_subscribe("news")));
    assert_eq!(1, got.len(), "{got:?}");
    assert_subscription_error(&got[0], "news", "rate limited");
    assert_eq!(failed + 1, served.failed_commands(), "a refused subscription is answered, not counted");

    let bad_signature = json!({"event": "pusher:subscribe", "data": {"channel": "private-x", "auth": "k:bad"}});
    let unlimited = Served::new(Limits::default());
    let mut free = Client::connect(&unlimited, Protocol::Pusher);
    let rejected = free.exchange(Some(&bad_signature));
    assert_eq!("pusher:error", rejected[0]["event"], "{rejected:?}");
    assert_eq!(rejected, client.exchange(Some(&bad_signature)), "a signature that does not verify");
    assert_counted(&served.metrics, None);

    let disconnect = client.overrun(&pusher_subscribe("news"));
    assert_eq!(json!({"event": "pusher:error", "data": {"message": "rate_limited", "code": 4200}}), disconnect);
    served.no_sessions();
    assert_counted(&served.metrics, Some(DisconnectReason::RateLimited));
}

/// Pins D-200: an SSE request whose subscriptions run out of command tokens
/// goes on with those that got one; the others get `reject_subscription`.
#[test]
fn deviation_d200_sse_out_of_tokens() {
    let served = Served::new(Limits { max_subscriptions: None, commands: burst(1), whispers: None });
    let (status, mut r) =
        open(served.addr, "POST", "/events", &sse_batch(&[subscribe(&stream("s")), subscribe(&stream("t"))]));
    assert_eq!(200, status);
    read_until(&mut r, "event: confirm_subscription");
    read_until(&mut r, "event: reject_subscription");
    assert_eq!(1, served.session().subscriptions().channels().len());
    drop(r);
    served.no_sessions();
}

/// Pins D-200: an SSE request whose refusals overrun its bucket mid-batch is
/// disconnected with `rate_limited`, counted once: the rest of the batch is
/// not subscribed (no subscribe call), and the response is `429` with what
/// the session sent, its disconnect last.
#[test]
fn deviation_d200_an_sse_batch_that_overruns() {
    let served = Served::new(Limits { max_subscriptions: None, commands: burst(1), whispers: None });
    let batch: Vec<Value> = ["s", "t", "u", "v", "w", "x"].map(|name| subscribe(&stream(name))).into();
    let (status, mut r) = open(served.addr, "POST", "/events", &sse_batch(&batch));
    assert_eq!(429, status);
    let rest = read_body(&mut r);
    let events: Vec<&str> = rest.lines().filter_map(|line| line.strip_prefix("event: ")).collect();
    assert_eq!(
        vec!["welcome", "confirm_subscription", "reject_subscription", "reject_subscription", "disconnect"],
        events,
        "{rest}"
    );
    assert!(rest.contains(r#""reason":"rate_limited","reconnect":true"#), "{rest}");
    assert_eq!(1, served.pubsub.subscribes.load(Ordering::SeqCst), "only the first subscribe got a token");
    served.no_sessions();
    assert_counted(&served.metrics, Some(DisconnectReason::RateLimited));
}

/// Pins D-200: an SSE session closed during its batch (here by a remote
/// disconnect while its first subscribe is handled, the last one or not)
/// gets `200` with what it got, its disconnect last, and is never an active
/// SSE client; the rest of the batch is not subscribed.
#[test]
fn deviation_d200_an_sse_session_closed_during_its_batch() {
    for names in [&["s"][..], &["s", "t", "u"]] {
        let served = Served::new(Limits { max_subscriptions: None, commands: burst(5), whispers: None });
        let node = Arc::downgrade(&served.node);
        let hook: OnSubscribe = Box::new(move |sid| {
            let node = node.upgrade().expect("the node");
            let session = node.hub().sessions().into_iter().find(|s| s.get_id() == sid).expect("the session");
            let reason = DisconnectReason::Remote.label();
            session.disconnect_with_message(&cabby_core::common::DisconnectMessage::new(reason, false), reason);
        });
        assert!(served.pubsub.on_subscribe.set(hook).is_ok());
        let batch: Vec<Value> = names.iter().map(|name| subscribe(&stream(name))).collect();
        let (status, mut r) = open(served.addr, "POST", "/events", &sse_batch(&batch));
        assert_eq!(200, status, "{names:?}");
        let rest = read_body(&mut r);
        let events: Vec<&str> = rest.lines().filter_map(|line| line.strip_prefix("event: ")).collect();
        assert_eq!(vec!["welcome", "disconnect"], events, "{names:?}: {rest}");
        assert_eq!(1, served.pubsub.subscribes.load(Ordering::SeqCst), "{names:?}: the rest is not subscribed");
        assert_eq!(0, served.sse_clients.load(Ordering::SeqCst), "{names:?}: never an active SSE client");
        served.no_sessions();
    }
}

/// Pins D-200: an unsubscribe of a subscription the session holds, and a
/// leave of a presence its client joined, free what the session holds: they
/// take a command token when there is one, and are never refused. Out of
/// tokens, a client still gives them up.
#[test]
fn deviation_d200_freeing_unsubscribe_and_leave_are_never_refused() {
    let s = stream("s");
    let presence = json!({"id": "u1", "info": "x"});
    let plain = |command: &str| json!({"command": command, "identifier": s});
    let joining = |command: &str| json!({"command": command, "identifier": s, "presence": presence});
    // The presence joined by a join command, or by the subscribe alone.
    for (how, joins) in [("join", vec![plain("subscribe"), joining("join")]), ("subscribe", vec![joining("subscribe")])]
    {
        let burst_of_joins = u32::try_from(joins.len()).unwrap();
        let served = Served::new(Limits { max_subscriptions: None, commands: burst(burst_of_joins), whispers: None });
        let mut client = Client::connect(&served, Protocol::ActionCable);
        // Whether `frame` was refused (counted as failed, the others succeed).
        let mut refused = |frame: &Value| {
            let failed = served.failed_commands();
            client.exchange(Some(frame));
            served.failed_commands() > failed
        };
        for frame in &joins {
            assert!(!refused(frame), "{how}: {frame}");
        }
        // Out of tokens.
        assert!(!refused(&plain("leave")), "{how}: the joined presence");
        assert!(refused(&plain("leave")), "{how}: no presence joined");
        assert!(!refused(&plain("unsubscribe")), "{how}: the subscription held");
        assert_eq!(Vec::<String>::new(), served.session().subscriptions().channels(), "{how}: unsubscribed");
        assert_counted(&served.metrics, None);
    }
}

/// Pins D-200: an unsubscribe of an identifier the session does not hold is
/// charged as any command: `3 × burst` of them within 10 s disconnect the
/// client with `rate_limited`.
#[test]
fn deviation_d200_unsubscribes_of_nothing_held_overrun() {
    let served = Served::new(Limits { max_subscriptions: None, commands: burst(1), whispers: None });
    let mut client = Client::connect(&served, Protocol::ActionCable);
    let unknown = json!({"command": "unsubscribe", "identifier": stream("t")});
    client.exchange(Some(&subscribe(&stream("s"))));
    for _ in 0..2 {
        client.exchange(Some(&unknown));
    }
    assert_eq!(2, served.failed_commands());
    let disconnect = client.overrun(&unknown);
    assert_eq!(json!({"type": "disconnect", "reason": "rate_limited", "reconnect": true}), disconnect);
    served.no_sessions();
    assert_counted(&served.metrics, Some(DisconnectReason::RateLimited));
}

/// Pins D-200: an Action Cable client's `3 × burst`-th refused whisper within
/// 10 s disconnects it with `rate_limited`, counted once.
#[test]
fn deviation_d200_whispers_that_overrun() {
    let served = Served::new(Limits { max_subscriptions: None, commands: None, whispers: burst(1) });
    let mut client = Client::connect(&served, Protocol::ActionCable);
    let s = stream("s");
    let whisper = json!({"command": "whisper", "identifier": s, "data": {"typing": true}});
    client.exchange(Some(&subscribe(&s)));
    for _ in 0..3 {
        assert_eq!(Vec::<Value>::new(), client.exchange(Some(&whisper)));
    }
    assert_eq!(2, served.failed_commands());
    let disconnect = client.overrun(&whisper);
    assert_eq!(json!({"type": "disconnect", "reason": "rate_limited", "reconnect": true}), disconnect);
    served.no_sessions();
    assert_counted(&served.metrics, Some(DisconnectReason::RateLimited));
}

/// Pins D-200 on the node's clock: a token comes back after its interval,
/// and only `3 × burst` refusals within 10 s of the first disconnect: the
/// last one 9 s after the first does.
#[test]
fn deviation_d200_refill_and_the_window_on_the_node_clock() {
    const INTERVAL: Duration = Duration::from_secs(60);
    let clock = Arc::new(SkewedClock::default());
    let limits = Limits { commands: Some(Rate { interval: INTERVAL, burst: 1 }), ..Limits::default() };
    let served = Served::with_clock(limits, clock.clone());
    let mut client = Client::connect(&served, Protocol::ActionCable);
    let s = stream("s");
    let history = json!({"command": "history", "identifier": s, "history": {"since": 1}});
    // Whether `history` was refused: it gets no answer.
    let refused = |client: &mut Client| client.exchange(Some(&history)).is_empty();

    client.exchange(Some(&subscribe(&s)));
    assert!(refused(&mut client));
    clock.advance(INTERVAL);
    assert!(!refused(&mut client), "the token is back");
    assert!(refused(&mut client), "a new window: 1");
    assert!(refused(&mut client), "2");
    // Past the window of the first refusal: a new window, no disconnect.
    clock.advance(node::OVERRUN_WINDOW + Duration::from_millis(1));
    assert!(refused(&mut client), "a new window: 1");
    assert!(refused(&mut client), "2");
    assert_counted(&served.metrics, None);
    clock.advance(node::OVERRUN_WINDOW - Duration::from_secs(1));
    let disconnect = client.overrun(&history);
    assert_eq!("rate_limited", disconnect["reason"]);
    assert_counted(&served.metrics, Some(DisconnectReason::RateLimited));
}
