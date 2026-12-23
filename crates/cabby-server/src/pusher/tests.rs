//! Pusher unit tests beyond the translated suite: deviation pins and an
//! end-to-end run of the mount API (WebSocket endpoint and REST API on a real
//! server, node, router and memory broker).

use std::io::Cursor;
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Weak};

use cabby_core::broker::{self as core_broker, Broadcaster};
use cabby_core::common::{RemoteCommandMessage, StreamMessage, StreamMessageMetadata};
use cabby_core::router::RouterController;
use serde_json::json;
use tungstenite::{ClientRequestBuilder, WebSocket};

use super::*;
use crate::node::NullController;
use crate::server::tests::support::{IO_DEADLINE, connect, request, start};

// --- D-029 / D-030: missing and null payloads ---

/// D-029: `pusher:subscribe` / `pusher:unsubscribe` without a data object fail
/// to decode.
#[test]
fn deviation_d029_subscription_without_data_is_a_decode_error() {
    let coder = Encoder::new();
    for raw in [
        r#"{"event":"pusher:subscribe"}"#,
        r#"{"event":"pusher:subscribe","data":null}"#,
        r#"{"event":"pusher:unsubscribe"}"#,
    ] {
        let err = coder.decode_message(raw.as_bytes()).expect_err(raw);
        assert_eq!("missing subscription data", err.0, "{raw}");
    }
}

/// A verified presence `channel_data` of `null` fails the subscription with an
/// error status: it has no user id, as in AnyCable 1.6.23. Before (D-030),
/// Cabby reported `failed to unmarshal presence data`.
#[test]
fn null_presence_data_fails_the_subscription() {
    let ctrl = Controller::new(None, Config::new());
    let identifier = channel_to_identifier("presence-room");
    let mut env = SessionEnv::new("ws://example.com/app/key", None);
    env.merge_channel_state(
        &identifier,
        &StringMap::from([
            ("channel_data".to_owned(), "null".to_owned()),
            (VERIFIED_STATE_FIELD.to_owned(), "1".to_owned()),
        ]),
    );

    let out = ctrl.subscribe("1.1", Some(&env), "", &identifier);

    assert_eq!(Status::Error, out.result.expect("result").status);
    assert_eq!("presence data must contain user_id", out.error.expect("error").message);
}

/// A private or presence subscription that reaches the controller without the
/// executor's verification is rejected, as in AnyCable 1.6.23; public channels
/// need none.
#[test]
fn unverified_private_channels_are_rejected() {
    let ctrl = Controller::new(None, Config::new());
    let identifier = channel_to_identifier("private-room");
    let env = SessionEnv::new("ws://example.com/app/key", None);

    let res = ctrl.subscribe("1.1", Some(&env), "", &identifier).result.expect("result");
    assert_eq!(Status::Failure, res.status);
    assert_eq!(vec![common::rejection_message(&identifier)], res.transmissions);

    let public = channel_to_identifier("room");
    assert_eq!(Status::Success, ctrl.subscribe("1.1", Some(&env), "", &public).result.expect("result").status);
}

/// With `public_channel_prefix` set, a public channel is subscribed to only
/// when its name starts with the prefix; any other public name is rejected as
/// an unverified private channel is. `private-` and `presence-` channels are
/// unaffected, and an empty prefix allows every public name.
#[test]
fn the_public_channel_prefix_limits_public_channels() {
    let status = |prefix: &str, channel: &str, verified: bool| {
        let ctrl = Controller::new(None, Config { public_channel_prefix: prefix.into(), ..Config::new() });
        let identifier = channel_to_identifier(channel);
        let mut env = SessionEnv::new("ws://example.com/app/key", None);
        if verified {
            env.merge_channel_state(&identifier, &StringMap::from([(VERIFIED_STATE_FIELD.to_owned(), "1".to_owned())]));
        }
        let res = ctrl.subscribe("1.1", Some(&env), "", &identifier).result.expect("result");
        if res.status == Status::Failure {
            assert_eq!(vec![common::rejection_message(&identifier)], res.transmissions, "{channel}");
        }
        res.status
    };

    assert_eq!(Status::Success, status("public-", "public-room", false));
    assert_eq!(Status::Success, status("public-", "public-", false));
    assert_eq!(Status::Failure, status("public-", "room", false));
    assert_eq!(Status::Failure, status("public-", "Public-room", false));
    assert_eq!(Status::Success, status("public-", "private-room", true));
    assert_eq!(Status::Failure, status("public-", "private-room", false));
    assert_eq!(Status::Success, status("public-", "presence-room", true));
    assert_eq!(Status::Success, status("", "room", false));
}

/// D-030: a signed `POST .../events` with a `null` body is answered 422.
#[test]
fn deviation_d030_null_event_body_is_unprocessable() {
    struct Forbidden;
    impl BroadcastHandler for Forbidden {
        fn handle_broadcast(&self, _: &[u8]) -> Result<(), BroadcastError> {
            panic!("unexpected broadcast")
        }
        fn handle_pubsub(&self, _: &[u8]) {
            panic!("unexpected broadcast")
        }
    }

    let mut conf = Config::new();
    conf.app_id = "app".into();
    conf.app_key = "key".into();
    conf.secret = "secret".into();
    let broker =
        Arc::new(core_broker::Memory::new(None, None, &core_broker::Config::new(), Arc::new(core_broker::SystemClock)));
    let api = RestApi::new(Arc::new(Forbidden), broker, conf.clone());

    let body = b"null";
    let target = signed_target(&conf, "POST", "/apps/app/events", Some(body));
    let req = http::Request::builder()
        .method("POST")
        .uri(target)
        .body(Box::new(Cursor::new(body.to_vec())) as Box<dyn Read + Send>)
        .unwrap();

    assert_eq!(422, api.handle(req).status().as_u16());
}

/// A REST API (no server) on a memory broker, with a handler recording
/// broadcasts, for the settings `configure` gives.
fn rest_api(configure: impl FnOnce(&mut Config)) -> (Config, RestApi, Arc<RecordedBroadcasts>) {
    let mut conf = Config::new();
    conf.app_id = "app".into();
    conf.app_key = "key".into();
    conf.secret = "secret".into();
    configure(&mut conf);
    let broker =
        Arc::new(core_broker::Memory::new(None, None, &core_broker::Config::new(), Arc::new(core_broker::SystemClock)));
    let recorded = Arc::new(RecordedBroadcasts::default());
    (conf.clone(), RestApi::new(recorded.clone(), broker, conf), recorded)
}

/// The REST API on a server bound to port 0, with a handler recording
/// broadcasts, whose body reads may take `body_timeout`.
fn served_api(body_timeout: std::time::Duration) -> (Config, Arc<HttpServer>, SocketAddr, Arc<RecordedBroadcasts>) {
    served_api_with(body_timeout, |_| {})
}

/// [`served_api`] with the settings changed by `configure`.
fn served_api_with(
    body_timeout: std::time::Duration,
    configure: impl FnOnce(&mut Config),
) -> (Config, Arc<HttpServer>, SocketAddr, Arc<RecordedBroadcasts>) {
    let (conf, mut api, recorded) = rest_api(configure);
    api.body_timeout = body_timeout;
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler(&conf.api_path(), Arc::new(api).into_handler());
    let addr = start(&server);
    (conf, server, addr, recorded)
}

/// Pins D-186 on the Pusher REST API (`--http_broadcast_cors`).
#[test]
fn deviation_d186_cors_credentials_only_for_listed_origins() {
    crate::server::tests::support::assert_cors_credentials_only_for_listed_origins("/apps/app/events", |hosts| {
        let (_, server, addr, _) = served_api_with(crate::server::BODY_READ_TIMEOUT, |conf| {
            conf.add_cors_headers = true;
            conf.cors_hosts = hosts.to_owned();
        });
        (addr, crate::server::tests::support::ServerGuard(server))
    });
}

/// D-150 on the Pusher REST API's server.
#[test]
fn deviation_d150_a_large_head_closes_the_connection_on_the_api_server() {
    let (_, server, addr, _) = served_api(crate::server::BODY_READ_TIMEOUT);
    let prefix = "POST /apps/app/events HTTP/1.1\r\nHost: x\r\nContent-Length: 0";
    crate::server::tests::support::assert_closes_after_a_large_head(addr, prefix, 401);
    server.shutdown();
}

/// TCP keep-alive on the Pusher REST API's server's accepted sockets.
#[test]
fn the_pusher_api_server_sets_tcp_keep_alive() {
    let (_, server, _, _) = served_api(crate::server::BODY_READ_TIMEOUT);
    crate::server::tests::support::assert_accepted_sockets_keep_alive(&server);
    server.shutdown();
}

#[derive(Default)]
struct RecordedBroadcasts(std::sync::Mutex<Vec<Vec<u8>>>);

impl BroadcastHandler for RecordedBroadcasts {
    fn handle_broadcast(&self, json: &[u8]) -> Result<(), BroadcastError> {
        self.0.lock().unwrap().push(json.to_vec());
        Ok(())
    }
    fn handle_pubsub(&self, _: &[u8]) {}
}

/// Pins D-119 for the Pusher REST API: a signed `POST .../events` whose body
/// stops arriving is answered 422 when the body timeout passes, as Go answers
/// a failed body read (and the connection closes); nothing is broadcast.
#[test]
fn deviation_d119_a_stalled_events_body_is_answered_at_the_deadline() {
    use crate::server::tests::support::{SHORT_BODY_TIMEOUT, assert_answered_at_the_deadline, stalled_body};
    let (conf, server, addr, recorded) = served_api(SHORT_BODY_TIMEOUT);
    let body = br#"{"name":"e","channels":["chat"],"data":"{}"}"#;
    let target = signed_target(&conf, "POST", "/apps/app/events", Some(body));
    let (resp, elapsed) = stalled_body(addr, &format!("POST {target} HTTP/1.1\r\nHost: x"), body.len(), &body[..8]);
    assert_answered_at_the_deadline(&resp, elapsed, 422);
    assert!(recorded.0.lock().unwrap().is_empty());
    server.shutdown();
}

/// D-119: a signed `POST .../events` whose body arrives in parts, all within
/// the body timeout, is broadcast as before.
#[test]
fn deviation_d119_a_slow_events_body_within_the_deadline_is_broadcast() {
    use crate::server::tests::support::slow_body;
    let (conf, server, addr, recorded) = served_api(std::time::Duration::from_millis(900));
    let body = br#"{"name":"e","channels":["chat"],"data":"{}"}"#;
    let target = signed_target(&conf, "POST", "/apps/app/events", Some(body));
    let resp =
        slow_body(addr, &format!("POST {target} HTTP/1.1\r\nHost: x"), body, std::time::Duration::from_millis(150));
    assert_eq!((200, &b"{}"[..]), (resp.status, &resp.body[..]));
    assert_eq!(1, recorded.0.lock().unwrap().len());
    server.shutdown();
}

// --- Socket IDs ---

/// Whether `id` matches `\A\d+\.\d+\z`, Pusher's socket id format.
fn valid_socket_id(id: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit());
    id.split_once('.').is_some_and(|(a, b)| digits(a) && digits(b))
}

#[test]
fn generated_socket_ids_have_the_socket_id_format() {
    let id = generate_socket_id();
    assert!(valid_socket_id(&id), "{id:?}");
    for not in ["", "abc", "1234", "1234.", ".1234", "12.34.56", "1٣.2", "1234.5678\n"] {
        assert!(!valid_socket_id(not), "{not:?}");
    }
}

/// A generated socket id names one connection: ids generated at once (as
/// for a burst of clients reconnecting in the same second) differ.
#[test]
fn generated_socket_ids_differ() {
    const IDS: usize = 10_000;
    let ids: std::collections::HashSet<String> = (0..IDS).map(|_| generate_socket_id()).collect();
    assert_eq!(IDS, ids.len());
}

// --- End to end ---

/// Signs a REST request as Pusher clients do (`auth_version=1.0`).
fn signed_target(conf: &Config, method: &str, path: &str, body: Option<&[u8]>) -> String {
    signed_target_with(conf, method, path, body, &[])
}

/// Signs a REST request as the official Pusher server libraries do
/// (pusher-http-node's `createSignedQueryString`): `auth_key`,
/// `auth_timestamp`, `auth_version` (`1.0`), `body_md5` with a body, and
/// `params` (which here may also replace those), sorted by key and written
/// unescaped, then `auth_signature`.
fn signed_target_with(conf: &Config, method: &str, path: &str, body: Option<&[u8]>, params: &[(&str, &str)]) -> String {
    use md5::Digest as _;

    let ts = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let mut all = std::collections::BTreeMap::from([
        ("auth_key".to_owned(), conf.app_key.clone()),
        ("auth_timestamp".to_owned(), ts.to_string()),
        ("auth_version".to_owned(), "1.0".to_owned()),
    ]);
    if let Some(body) = body {
        all.insert("body_md5".to_owned(), hex(&md5::Md5::digest(body)));
    }
    all.extend(params.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())));
    let query = all.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");
    let signature = Verifier::new(&conf.app_key, &conf.secret).sign(&format!("{method}\n{path}\n{query}"));
    format!("{path}?{query}&auth_signature={signature}")
}

/// Hands broadcasts straight back to its nodes: the one it was made for, and
/// those that [`App::join`]ed it.
#[derive(Default)]
struct Loopback {
    nodes: std::sync::Mutex<Vec<Weak<Node>>>,
    /// Whether what is published gets lost, as while Redis is unreachable.
    down: std::sync::atomic::AtomicBool,
}

impl Loopback {
    fn add(&self, node: &Arc<Node>) {
        self.nodes.lock().unwrap().push(Arc::downgrade(node));
    }

    fn node(&self) -> Option<Arc<Node>> {
        self.nodes().into_iter().next()
    }

    fn nodes(&self) -> Vec<Arc<Node>> {
        if self.down.load(std::sync::atomic::Ordering::SeqCst) {
            return Vec::new();
        }
        self.nodes.lock().unwrap().iter().filter_map(Weak::upgrade).collect()
    }
}

impl Broadcaster for Loopback {
    fn broadcast(&self, msg: &StreamMessage) {
        self.nodes().iter().for_each(|node| node.broadcast(msg));
    }

    fn broadcast_command(&self, msg: &RemoteCommandMessage) {
        self.nodes().iter().for_each(|node| node.execute_remote_command(msg));
    }

    fn subscribe(&self, _: &str) {}

    fn unsubscribe(&self, _: &str) {}
}

struct App {
    conf: Config,
    addr: SocketAddr,
    _server: Arc<HttpServer>,
    node: Arc<Node>,
    /// The node's metrics.
    metrics: Arc<crate::metrics::Metrics>,
    /// Set for a node that shares its channels with others (D-250).
    cluster: Option<Arc<cluster::Cluster>>,
    pubsub: Arc<Loopback>,
}

/// What `cli.Runner` mounts when Pusher is enabled, on a fresh server.
fn app() -> App {
    app_with(&ws::Config::new())
}

/// [`app`] with the given WebSocket settings.
fn app_with(ws_config: &ws::Config) -> App {
    build_app(ws_config, None, "")
}

/// [`app`] with `public_channel_prefix`.
fn app_with_public_channel_prefix(prefix: &str) -> App {
    build_app(&ws::Config::new(), None, prefix)
}

/// [`app`] with `$pubsub` routed for the node's other sessions, as configured.
fn app_with_pubsub(streams: &cabby_core::streams::Config) -> App {
    build_app(&ws::Config::new(), Some(streams), "")
}

fn build_app(ws_config: &ws::Config, pubsub: Option<&cabby_core::streams::Config>, public_channel_prefix: &str) -> App {
    configured_app(ws_config, pubsub, public_channel_prefix, crate::node::Config::new(), 15)
}

fn configured_app(
    ws_config: &ws::Config,
    pubsub: Option<&cabby_core::streams::Config>,
    public_channel_prefix: &str,
    node_config: crate::node::Config,
    presence_ttl: i64,
) -> App {
    app_on(ws_config, pubsub, public_channel_prefix, node_config, presence_ttl, |loopback, node, config| {
        let clock = Arc::new(core_broker::SystemClock);
        let presenter = Some(node.weak_presenter());
        (Arc::new(core_broker::Memory::new(Some(loopback), presenter, config, clock)), None)
    })
}

/// [`configured_app`] on the broker, and in the cluster, that `broker` gives.
fn app_on(
    ws_config: &ws::Config,
    pubsub: Option<&cabby_core::streams::Config>,
    public_channel_prefix: &str,
    node_config: crate::node::Config,
    presence_ttl: i64,
    broker: impl FnOnce(Arc<Loopback>, &Arc<Node>, &core_broker::Config) -> (Arc<dyn Broker>, Option<Arc<cluster::Cluster>>),
) -> App {
    let prefix = |conf: &mut Config| conf.public_channel_prefix = public_channel_prefix.into();
    app_on_configured(ws_config, pubsub, node_config, presence_ttl, prefix, broker)
}

/// [`configured_app`] on the broker that `broker` makes, with the Pusher
/// settings that `configure` changes.
fn app_with_broker(
    ws_config: &ws::Config,
    pubsub: Option<&cabby_core::streams::Config>,
    node_config: crate::node::Config,
    presence_ttl: i64,
    configure: impl FnOnce(&mut Config),
    broker: impl FnOnce(&Arc<Node>) -> Arc<dyn Broker>,
) -> App {
    app_on_configured(ws_config, pubsub, node_config, presence_ttl, configure, |_, node, _| (broker(node), None))
}

fn app_on_configured(
    ws_config: &ws::Config,
    pubsub: Option<&cabby_core::streams::Config>,
    node_config: crate::node::Config,
    presence_ttl: i64,
    configure: impl FnOnce(&mut Config),
    broker: impl FnOnce(Arc<Loopback>, &Arc<Node>, &core_broker::Config) -> (Arc<dyn Broker>, Option<Arc<cluster::Cluster>>),
) -> App {
    let mut conf = Config::new();
    conf.app_id = "my-test-id".into();
    conf.app_key = "278d425bdf160c739803".into();
    conf.secret = "7ad3773142a6692b25b8".into();
    configure(&mut conf);

    let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
    let node = Node::new(node_config, vec![crate::node::NodeOption::Instrumenter(metrics.clone())]);
    let loopback = Arc::new(Loopback::default());
    loopback.add(&node);
    let config = core_broker::Config { presence_ttl, ..core_broker::Config::new() };
    let (broker, cluster) = broker(loopback.clone(), &node, &config);
    broker.start().unwrap();
    node.set_broker(broker.clone());

    let mut router = RouterController::new(Arc::new(NullController));
    router.route(CHANNEL_NAME, Arc::new(Controller::new(Some(broker.clone()), conf.clone()))).unwrap();
    if let Some(streams) = pubsub {
        let streams_controller = Arc::new(cabby_core::streams::StreamsController::for_config(streams));
        router.route(&streams.pubsub_channel, streams_controller).unwrap();
    }
    node.set_controller(Arc::new(router));
    node.start().unwrap();

    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler(&conf.websocket_path(), websocket_handler(node.clone(), &conf, ws_config, None, presence_ttl));
    let query: Arc<dyn ChannelQuery> = match &cluster {
        Some(cluster) => {
            cluster.observe(node.hub());
            cluster.clone()
        }
        None => Arc::new(NodeChannelQuery(node.clone())),
    };
    let api = Arc::new(
        RestApi::new(Arc::new(NodeBroadcastHandler(node.clone())), broker, conf.clone()).with_channel_query(query),
    );
    server.setup_handler(&conf.api_path(), api.into_handler());
    let addr = start(&server);

    App { conf, addr, _server: server, node, metrics, cluster, pubsub: loopback }
}

impl App {
    /// Joins the other nodes of the cluster, if there is one, and waits until
    /// changes are no longer kept back.
    fn join(&self) {
        if let Some(cluster) = &self.cluster {
            cluster.start().unwrap();
            cluster.wait_for_the_hold();
        }
    }
}

impl Drop for App {
    /// Ends the cluster's thread, also when a test fails.
    fn drop(&mut self) {
        if let Some(cluster) = &self.cluster {
            cluster.stop();
        }
    }
}

/// A node session (not a Pusher one) that drops what it is sent.
struct Discard;

impl crate::node::Connection for Discard {
    fn write(&self, _msg: &[u8], _deadline: std::time::Instant) -> Result<(), crate::node::ConnectionError> {
        Ok(())
    }
    fn write_binary(&self, _msg: &[u8], _deadline: std::time::Instant) -> Result<(), crate::node::ConnectionError> {
        Ok(())
    }
    fn write_ping(&self, _deadline: std::time::Instant) -> Result<(), crate::node::ConnectionError> {
        Ok(())
    }
    fn read(&self) -> Result<Vec<u8>, crate::node::ConnectionError> {
        Err(crate::node::ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, _code: i32, _reason: &str) {}
}

type Client = WebSocket<TcpStream>;

impl App {
    /// Puts the two apps' nodes in one cluster.
    fn link(&self, other: &App) {
        self.pubsub.add(&other.node);
        other.pubsub.add(&self.node);
    }

    /// Connects; returns the client and its socket id.
    fn connect(&self) -> (Client, String) {
        self.open(&[])
    }

    /// Connects with `X-Request-ID: <request_id>`; returns the client and the
    /// socket id of its `pusher:connection_established`.
    fn connect_with_request_id(&self, request_id: &str) -> (Client, String) {
        self.open(&[("X-Request-ID", request_id)])
    }

    /// Connects with `headers`; returns the client and the socket id of its
    /// `pusher:connection_established`.
    fn open(&self, headers: &[(&str, &str)]) -> (Client, String) {
        let uri: tungstenite::http::Uri = format!("ws://{}{}", self.addr, self.conf.websocket_path()).parse().unwrap();
        let req = headers.iter().fold(ClientRequestBuilder::new(uri), |req, (k, v)| req.with_header(*k, *v));
        let (mut ws, _resp) = tungstenite::client(req, connect(self.addr)).expect("handshake");
        let welcome: Value = serde_json::from_str(&recv(&mut ws)).unwrap();
        assert_eq!("pusher:connection_established", welcome["event"], "{welcome}");
        let data: Value = serde_json::from_str(welcome["data"].as_str().unwrap()).unwrap();
        assert_eq!(json!(30), data["activity_timeout"], "{data}");
        (ws, data["socket_id"].as_str().unwrap().to_owned())
    }

    fn subscribe(&self, ws: &mut Client, socket_id: &str, channel: &str, channel_data: Option<&str>) -> String {
        self.send_subscribe(ws, socket_id, channel, channel_data);
        recv(ws)
    }

    /// Sends a signed `pusher:subscribe`.
    fn send_subscribe(&self, ws: &mut Client, socket_id: &str, channel: &str, channel_data: Option<&str>) {
        self.send_subscribe_signed_for(ws, socket_id, channel, channel_data, channel_data);
    }

    /// Sends a `pusher:subscribe` with `channel_data`, signed for `signed_data`.
    fn send_subscribe_signed_for(
        &self,
        ws: &mut Client,
        socket_id: &str,
        channel: &str,
        signed_data: Option<&str>,
        channel_data: Option<&str>,
    ) {
        let verifier = Verifier::new(&self.conf.app_key, &self.conf.secret);
        let auth = match signed_data {
            Some(data) => format!("{}:{}", self.conf.app_key, verifier.sign(&format!("{socket_id}:{channel}:{data}"))),
            None => format!("{}:{}", self.conf.app_key, verifier.sign(&format!("{socket_id}:{channel}"))),
        };
        let mut data = json!({"channel": channel, "auth": auth});
        if let Some(d) = channel_data {
            data["channel_data"] = json!(d);
        }
        send(ws, &json!({"event": "pusher:subscribe", "data": data}).to_string());
    }

    fn api(&self, method: &str, target: &str, body: &[u8]) -> (u16, String) {
        let res = request(self.addr, &format!("{method} {target} HTTP/1.1\r\nHost: {}", self.addr), body);
        (res.status, String::from_utf8(res.body).unwrap())
    }

    /// The ids of the presence channel's users, sorted.
    fn users(&self, channel: &str) -> Vec<String> {
        let target = signed_target(&self.conf, "GET", &format!("/apps/my-test-id/channels/{channel}/users"), None);
        let (status, users) = self.api("GET", &target, b"");
        assert_eq!(200, status, "{users}");
        let users: Value = serde_json::from_str(&users).unwrap();
        let mut ids: Vec<String> =
            users["users"].as_array().unwrap().iter().map(|u| u["id"].as_str().unwrap().to_owned()).collect();
        ids.sort_unstable();
        ids
    }

    /// Waits (bounded) until the channel's users are `ids`: presence is recorded
    /// after the confirmation is sent.
    fn wait_for_users(&self, channel: &str, ids: &[&str]) {
        let deadline = std::time::Instant::now() + IO_DEADLINE;
        loop {
            let got = self.users(channel);
            if got == ids {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "users of {channel}: {got:?}, want {ids:?}");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// The channel state of `channel` in the session `socket_id`.
    fn channel_state(&self, socket_id: &str, channel: &str) -> Option<StringMap> {
        let session = self.node.hub().sessions().into_iter().find(|s| s.get_id() == socket_id).expect("the session");
        session.get_env().channel_states.unwrap_or_default().get(&channel_to_identifier(channel)).cloned()
    }

    /// Posts the event `name` to `channel` through the REST API.
    fn trigger(&self, channel: &str, name: &str) {
        let body = json!({"name": name, "channel": channel, "data": "{}"}).to_string();
        let target = signed_target(&self.conf, "POST", "/apps/my-test-id/events", Some(body.as_bytes()));
        assert_eq!((200, "{}".to_owned()), self.api("POST", &target, body.as_bytes()));
    }
}

impl App {
    /// A client subscribed to the public channel `all-chat` whose socket
    /// keeps little of what it does not read.
    fn reader_of_all_chat(&self) -> Client {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_io().build().unwrap();
        let stream = runtime.block_on(async {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.set_recv_buffer_size(16 * 1024).unwrap();
            socket.connect(self.addr).await.unwrap().into_std().unwrap()
        });
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(IO_DEADLINE)).unwrap();
        let uri: tungstenite::http::Uri = format!("ws://{}{}", self.addr, self.conf.websocket_path()).parse().unwrap();
        let (mut ws, _resp) = tungstenite::client(ClientRequestBuilder::new(uri), stream).expect("handshake");
        recv(&mut ws);
        send(&mut ws, r#"{"event":"pusher:subscribe","data":{"channel":"all-chat"}}"#);
        let confirmed = recv(&mut ws);
        assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
        ws
    }

    /// Broadcasts `n` events of 32 KiB to `all-chat`, or fewer once no
    /// session is left.
    fn flood_all_chat(&self, n: usize) {
        let data = json!({"event": "big", "data": "x".repeat(32 * 1024)}).to_string();
        for _ in 0..n {
            self.node.broadcast(&StreamMessage { stream: "all-chat".into(), data: data.clone(), ..Default::default() });
            if self.node.size() == 0 {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    fn counter(&self, name: &str) -> u64 {
        self.metrics.counter(name).map_or(0, |c| c.value())
    }
}

/// A Pusher session takes the pending size limit of the WebSocket settings
/// (`max_pending_size`), as an Action Cable session does: a client that reads
/// nothing while more than that waits for it is disconnected as too slow.
#[test]
fn a_pusher_client_that_falls_max_pending_size_behind_is_disconnected() {
    let ws_config = ws::Config { max_pending_size: 64 * 1024, write_timeout: 60, ..ws::Config::new() };
    let app = app_with(&ws_config);
    let client = app.reader_of_all_chat();
    // At most 12.5 MiB.
    app.flood_all_chat(400);
    let deadline = std::time::Instant::now() + IO_DEADLINE;
    while app.node.size() != 0 {
        assert!(std::time::Instant::now() < deadline, "the session stays");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(1, app.counter(crate::node::METRICS_DISCONNECTED_SLOW_CLIENTS), "disconnected as too slow");
    drop(client);
}

/// A Pusher session takes the write timeout of the WebSocket settings
/// (`write_timeout`), as an Action Cable session does: with 60 s, a client
/// that reads nothing for 3 s keeps its connection (the session's own
/// default is 2 s).
#[test]
fn a_pusher_session_takes_the_websocket_write_timeout() {
    let ws_config = ws::Config { max_pending_size: 0, write_timeout: 60, ..ws::Config::new() };
    let app = app_with(&ws_config);
    let client = app.reader_of_all_chat();
    // 2 MiB: more than the sockets take.
    app.flood_all_chat(64);
    std::thread::sleep(std::time::Duration::from_secs(3));
    assert_eq!(1, app.node.size(), "the session stays");
    assert_eq!(0, app.counter(crate::node::METRICS_WRITE_TIMEOUT));
    drop(client);
}

/// The REST event `name` (data `{}`) on `presence-room`, as a subscriber gets it.
fn room_event(name: &str) -> String {
    format!(r#"{{"event":"{name}","data":"{{}}","channel":"presence-room"}}"#)
}

/// The `pusher_internal:<event>` frame on `presence-room` for `user`, who has no user info.
fn room_member_event(event: &str, user: &str) -> String {
    format!(r#"{{"event":"pusher_internal:{event}","data":"{{\"user_id\":\"{user}\"}}","channel":"presence-room"}}"#)
}

fn recv(ws: &mut Client) -> String {
    let deadline = std::time::Instant::now() + IO_DEADLINE;
    loop {
        assert!(std::time::Instant::now() < deadline, "no frame in time");
        match ws.read().expect("a frame") {
            tungstenite::Message::Text(t) => return t.as_str().to_owned(),
            tungstenite::Message::Ping(_) | tungstenite::Message::Pong(_) => {}
            other => panic!("unexpected frame {other:?}"),
        }
    }
}

fn send(ws: &mut Client, text: &str) {
    ws.send(tungstenite::Message::text(text)).expect("send");
}

#[test]
fn serves_the_pusher_protocol_and_rest_api() {
    let app = app();

    // Public channel + REST event.
    let (mut a, a_id) = app.connect();
    assert_eq!(
        r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"all-chat"}"#,
        app.subscribe(&mut a, &a_id, "all-chat", None)
    );

    let body = br#"{"name":"test-event","channel":"all-chat","data":"{\"message\":\"hello\"}"}"#;
    let target = signed_target(&app.conf, "POST", "/apps/my-test-id/events", Some(body));
    assert_eq!((200, "{}".to_owned()), app.api("POST", &target, body));
    assert_eq!(r#"{"event":"test-event","data":"{\"message\":\"hello\"}","channel":"all-chat"}"#, recv(&mut a));

    // Ping/pong.
    send(&mut a, r#"{"event":"pusher:ping","data":{}}"#);
    assert_eq!(r#"{"event":"pusher:pong"}"#, recv(&mut a));

    // Private channel: a bad signature is rejected; client events reach the others.
    let (mut b, b_id) = app.connect();
    send(&mut b, r#"{"event":"pusher:subscribe","data":{"channel":"private-foobar","auth":"bla-bla"}}"#);
    assert_eq!(r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#, recv(&mut b));

    let ok = r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"private-foobar"}"#;
    assert_eq!(ok, app.subscribe(&mut a, &a_id, "private-foobar", None));
    assert_eq!(ok, app.subscribe(&mut b, &b_id, "private-foobar", None));

    send(&mut a, r#"{"event":"client-message","channel":"private-foobar","data":{"text":"hi","n":1.50}}"#);
    assert_eq!(r#"{"event":"client-message","data":{"n":1.5,"text":"hi"},"channel":"private-foobar"}"#, recv(&mut b));

    // Presence: confirmation with members, member_added for the others, users API.
    let data_a = r#"{"user_id":"10","user_info":{"name":"Mr. Channels"}}"#;
    assert_eq!(
        r#"{"event":"pusher_internal:subscription_succeeded","data":"{\"presence\":{\"count\":1,\"ids\":[\"10\"],\"hash\":{\"10\":{\"name\":\"Mr. Channels\"}}}}","channel":"presence-room"}"#,
        app.subscribe(&mut a, &a_id, "presence-room", Some(data_a))
    );
    // The join goes to the other members only (D-136): a gets none for itself.
    app.wait_for_users("presence-room", &["10"]);
    let data_b = r#"{"user_id":"42","user_info":{"name":"Lolo"}}"#;
    let confirmed = app.subscribe(&mut b, &b_id, "presence-room", Some(data_b));
    assert!(confirmed.contains(r#"\"count\":2"#), "{confirmed}");
    assert_eq!(
        r#"{"event":"pusher_internal:member_added","data":"{\"user_id\":\"42\",\"user_info\":{\"name\":\"Lolo\"}}","channel":"presence-room"}"#,
        recv(&mut a)
    );

    let target = signed_target(&app.conf, "GET", "/apps/my-test-id/channels/presence-room/users", None);
    let (status, users) = app.api("GET", &target, b"");
    assert_eq!(200, status);
    let users: Value = serde_json::from_str(&users).unwrap();
    let mut ids: Vec<&str> = users["users"].as_array().unwrap().iter().map(|u| u["id"].as_str().unwrap()).collect();
    ids.sort_unstable();
    assert_eq!(vec!["10", "42"], ids);

    let target = signed_target(&app.conf, "GET", "/apps/my-test-id/channels/private-foobar/users", None);
    assert_eq!(400, app.api("GET", &target, b"").0);

    // Unauthenticated requests and unsupported methods.
    assert_eq!(401, app.api("POST", "/apps/my-test-id/events?auth_timestamp=1", body).0);
    assert_eq!(422, app.api("DELETE", "/apps/my-test-id/events", b"").0);
}

/// With `public_channel_prefix` set, a Pusher client subscribes to public
/// channels whose names start with it and is refused any other public name
/// (`pusher:error`, as for a private channel with a bad signature); private
/// and presence channels with a valid signature are confirmed as before.
#[test]
fn the_public_channel_prefix_refuses_other_public_channels() {
    let app = app_with_public_channel_prefix("public-");
    let (mut a, a_id) = app.connect();
    let rejected = r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#;
    let succeeded = |channel: &str| {
        format!(r#"{{"event":"pusher_internal:subscription_succeeded","data":"{{}}","channel":"{channel}"}}"#)
    };

    assert_eq!(succeeded("public-chat"), app.subscribe(&mut a, &a_id, "public-chat", None));
    assert_eq!(rejected, app.subscribe(&mut a, &a_id, "user_1", None));
    assert_eq!(succeeded("private-chat"), app.subscribe(&mut a, &a_id, "private-chat", None));
    let confirmed = app.subscribe(&mut a, &a_id, "presence-room", Some(r#"{"user_id":"10"}"#));
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");

    // Only the confirmed public channel gets broadcasts.
    app.trigger("user_1", "missed");
    app.trigger("public-chat", "delivered");
    assert_eq!(r#"{"event":"delivered","data":"{}","channel":"public-chat"}"#, recv(&mut a));
}

/// Pins D-178: a channel whose stream the pub/sub cannot carry is refused as
/// one the application refuses (`pusher:error`); other channels are confirmed.
#[test]
fn deviation_d178_a_channel_pubsub_cannot_carry_is_refused() {
    let app = app();
    crate::pubsub::refuse_stream(&app.node, "all-chat");
    let (mut a, a_id) = app.connect();
    assert_eq!(
        r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#,
        app.subscribe(&mut a, &a_id, "all-chat", None)
    );
    assert_eq!(
        r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"other-chat"}"#,
        app.subscribe(&mut a, &a_id, "other-chat", None)
    );
}

/// Pins D-136: the socket whose subscription adds a user to a presence channel
/// gets no `member_added` for that user; the other subscribers get one. A
/// second socket of the same user adds nobody: no `member_added` at all. A REST
/// event after each join marks the end of what the join sent.
#[test]
fn deviation_d136_presence_joiner_gets_no_member_added_for_itself() {
    let app = app();
    let added = |user: &str| {
        format!(
            r#"{{"event":"pusher_internal:member_added","data":"{{\"user_id\":\"{user}\",\"user_info\":{{\"name\":\"{user}\"}}}}","channel":"presence-room"}}"#
        )
    };
    let join = |ws: &mut Client, socket: &str, user: &str| {
        let data = format!(r#"{{"user_id":"{user}","user_info":{{"name":"{user}"}}}}"#);
        let confirmed = app.subscribe(ws, socket, "presence-room", Some(&data));
        assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
    };

    let (mut a, a_id) = app.connect();
    join(&mut a, &a_id, "alice");
    app.wait_for_users("presence-room", &["alice"]);
    app.trigger("presence-room", "after-alice");
    assert_eq!(room_event("after-alice"), recv(&mut a));

    let (mut b, b_id) = app.connect();
    join(&mut b, &b_id, "bob");
    assert_eq!(added("bob"), recv(&mut a));
    app.trigger("presence-room", "after-bob");
    assert_eq!(room_event("after-bob"), recv(&mut a));
    assert_eq!(room_event("after-bob"), recv(&mut b));

    let (mut a2, a2_id) = app.connect();
    join(&mut a2, &a2_id, "alice");
    // a2's later frames are handled after its subscription and presence join.
    send(&mut a2, r#"{"event":"client-after-alice-again","channel":"presence-room","data":{}}"#);
    let client_marker = r#"{"event":"client-after-alice-again","data":{},"channel":"presence-room"}"#;
    assert_eq!(client_marker, recv(&mut a));
    assert_eq!(client_marker, recv(&mut b));
    app.trigger("presence-room", "after-alice-again");
    for ws in [&mut a, &mut b, &mut a2] {
        assert_eq!(room_event("after-alice-again"), recv(ws));
    }
    assert_eq!(vec!["alice", "bob"], app.users("presence-room"));
}

/// Pins D-057: `POST .../batch_events` broadcasts every event of the batch to its
/// channel (upstream answers 200 and broadcasts nothing); over 10 events is a 400.
#[test]
fn deviation_d057_batch_events_are_broadcast() {
    let app = app();
    let (mut a, a_id) = app.connect();
    app.subscribe(&mut a, &a_id, "chat-1", None);
    app.subscribe(&mut a, &a_id, "chat-2", None);

    let body = br#"{"batch":[{"name":"e1","channel":"chat-1","data":"{\"n\":1}"},{"name":"e2","channel":"chat-2","data":"{\"n\":2}"}]}"#;
    let target = signed_target(&app.conf, "POST", "/apps/my-test-id/batch_events", Some(body));
    assert_eq!((200, "{}".to_owned()), app.api("POST", &target, body));
    // Each event reaches its own stream; streams aren't ordered with respect to
    // each other, so the two deliveries may arrive in either order.
    let mut got = [recv(&mut a), recv(&mut a)];
    got.sort();
    assert_eq!(
        [
            r#"{"event":"e1","data":"{\"n\":1}","channel":"chat-1"}"#.to_owned(),
            r#"{"event":"e2","data":"{\"n\":2}","channel":"chat-2"}"#.to_owned()
        ],
        got
    );

    let events: Vec<String> = (0..11).map(|i| format!(r#"{{"name":"e","channel":"chat-1","data":"{i}"}}"#)).collect();
    let big = format!(r#"{{"batch":[{}]}}"#, events.join(","));
    let target = signed_target(&app.conf, "POST", "/apps/my-test-id/batch_events", Some(big.as_bytes()));
    assert_eq!(400, app.api("POST", &target, big.as_bytes()).0);

    let bad = br#"{"events":[]}"#;
    let target = signed_target(&app.conf, "POST", "/apps/my-test-id/batch_events", Some(bad));
    assert_eq!(422, app.api("POST", &target, bad).0);
}

/// Pins D-066: Pusher never accepts signatures computed with an empty secret,
/// neither in the verifier nor in the REST API.
#[test]
fn deviation_d066_pusher_rejects_an_empty_secret() {
    let empty = Verifier::new("my-key", "");
    let empty_key_channel_sig = format!("my-key:{}", empty.sign("1234.1234:private-room"));
    assert!(!empty.verify_channel("1234.1234", "private-room", &empty_key_channel_sig));
    let info = r#"{"user_id":"10"}"#;
    let presence = format!("my-key:{}", empty.sign(&format!("1234.1234:presence-room:{info}")));
    assert!(!empty.verify_presence_channel("1234.1234", "presence-room", info, &presence));
    let user = r#"{"id":"12345"}"#;
    let auth = format!("my-key:{}", empty.sign(&format!("1234.1234::user::{user}")));
    assert!(!empty.verify_user("1234.1234", user, &auth));
    let empty_key_rest_sig = empty.sign("POST\n/apps/app/events\nauth_key=my-key");
    assert!(!empty.verify("POST\n/apps/app/events\nauth_key=my-key", &empty_key_rest_sig));

    let broker =
        Arc::new(core_broker::Memory::new(None, None, &core_broker::Config::new(), Arc::new(core_broker::SystemClock)));
    struct Noop;
    impl BroadcastHandler for Noop {
        fn handle_broadcast(&self, _: &[u8]) -> Result<(), BroadcastError> {
            Ok(())
        }
        fn handle_pubsub(&self, _: &[u8]) {}
    }

    // A RestApi without a secret answers 401.
    let mut empty_conf = Config::new();
    empty_conf.app_id = "app".into();
    empty_conf.app_key = "my-key".into();
    let empty_api = RestApi::new(Arc::new(Noop), broker, empty_conf.clone());
    let body = br#"{"name":"e","channel":"c","data":"{}"}"#;
    let target = signed_target(&empty_conf, "POST", "/apps/app/events", Some(body));
    let req = http::Request::builder()
        .method("POST")
        .uri(target)
        .body(Box::new(Cursor::new(body.to_vec())) as Box<dyn Read + Send>)
        .unwrap();
    assert_eq!(401, empty_api.handle(req).status().as_u16());
}

// --- Encoder fast paths ---

/// A reply that an encoder can only read through its JSON (as any message
/// other than the common ones).
struct JsonOnly(cabby_core::common::EncodedMessage);

impl cabby_core::encoders::EncodedMessage for JsonOnly {
    fn get_type(&self) -> String {
        self.0.get_type()
    }
}

impl EncodedMessageJson for JsonOnly {
    fn to_json_value(&self) -> Value {
        self.0.to_json_value()
    }
}

/// Replies and disconnects read in place encode as they do through their JSON.
#[test]
fn replies_read_in_place_encode_as_through_their_json() {
    use cabby_core::common::{DisconnectMessage, EncodedMessage as Msg};
    let id = channel_to_identifier;
    let reply = |kind: &str, identifier: String, message: Option<Value>| Reply {
        kind: kind.to_owned(),
        identifier,
        message,
        ..Default::default()
    };
    let mut cases = vec![
        Msg::Reply(reply("", id("chat"), Some(json!({"event": "e", "data": "d"})))),
        Msg::Reply(reply("", id("chat"), Some(json!({"event": "e", "data": {"n": 1.50}})))),
        Msg::Reply(reply("", id("chat"), Some(json!({"event": "e"})))),
        Msg::Reply(reply("", id("chat"), Some(json!({"data": "no event"})))),
        Msg::Reply(reply("", id("chat"), Some(json!("a string")))),
        Msg::Reply(reply("", id("chat"), Some(Value::Null))),
        Msg::Reply(reply("", id("a<b>&\"q\"\\é"), Some(json!({"event": "e", "data": "x"})))),
        Msg::Reply(reply("", r#"{"stream":"s","channel":"$pusher"}"#.into(), Some(json!({"event": "e"})))),
        Msg::Reply(reply("", r#"{"channel":"other","stream":"s"}"#.into(), Some(json!({"event": "e"})))),
        Msg::Reply(reply("", "not json".into(), Some(json!({"event": "e"})))),
        Msg::Reply(reply(common::CONFIRMED_TYPE, id("chat"), None)),
        Msg::Reply(reply(common::CONFIRMED_TYPE, id("presence-room"), Some(json!("{\"presence\":{}}")))),
        Msg::Reply(reply(common::REJECTED_TYPE, id("chat"), None)),
        Msg::Reply(Reply { kind: common::WELCOME_TYPE.into(), sid: "1.2".into(), ..Default::default() }),
        Msg::Reply(reply(
            common::PRESENCE_TYPE,
            id("presence-r"),
            Some(json!({"type": "join", "id": "u", "info": {"a": 1}})),
        )),
        Msg::Reply(reply(common::PRESENCE_TYPE, id("presence-r"), Some(json!({"type": "leave", "id": "u"})))),
        Msg::Reply(reply(common::PRESENCE_TYPE, id("presence-r"), Some(json!({"type": "x", "id": "u"})))),
        Msg::Reply(reply(common::PRESENCE_TYPE, id("presence-r"), Some(json!({"type": "join", "id": 1})))),
        Msg::Reply(reply(common::PRESENCE_TYPE, id("presence-r"), None)),
        Msg::Reply(Reply {
            kind: common::DISCONNECT_TYPE.into(),
            reason: "r".into(),
            reconnect: true,
            ..Default::default()
        }),
        Msg::Disconnect(DisconnectMessage {
            kind: common::DISCONNECT_TYPE.into(),
            reason: "bye".into(),
            reconnect: true,
        }),
        Msg::Disconnect(DisconnectMessage {
            kind: common::DISCONNECT_TYPE.into(),
            reason: "".into(),
            reconnect: false,
        }),
    ];
    for c in ['\n', '\u{1}', '"', '\\'] {
        cases.push(Msg::Reply(reply("", id(&format!("a{c}b")), Some(json!({"event": "e"})))));
    }
    let coder = Encoder::new();
    for msg in cases {
        let fast = coder.encode_message(&msg).map(|f| f.map(|f| f.payload.to_vec()));
        let slow = coder.encode_message(&JsonOnly(msg.clone())).map(|f| f.map(|f| f.payload.to_vec()));
        assert_eq!(slow, fast, "{msg:?}");
    }
}

/// The REST API's typed broadcast is the node's broadcast of the message's JSON.
#[test]
fn a_typed_broadcast_is_the_broadcast_of_its_json() {
    let typed = Arc::new(RecordedBroadcasts::default());
    let msgs = [
        StreamMessage { stream: "c".into(), data: r#"{"event":"e","data":"<&>"}"#.into(), ..Default::default() },
        StreamMessage {
            stream: "c\u{e9}\"".into(),
            data: "x".into(),
            meta: Some(StreamMessageMetadata { exclude_socket: "1.2".into(), ..Default::default() }),
            ..Default::default()
        },
        StreamMessage { stream: String::new(), data: "x".into(), ..Default::default() },
    ];
    for msg in &msgs {
        typed.handle_stream_message(msg.clone()).unwrap();
    }
    let want: Vec<Vec<u8>> = msgs.iter().map(gojson::to_vec).collect();
    assert_eq!(want, *typed.0.lock().unwrap());
    for msg in msgs.iter().take(2) {
        let back = match cabby_core::common::pub_sub_message_from_json(&gojson::to_vec(msg)).unwrap() {
            cabby_core::common::PubSubMessage::Stream(m) => m,
            other => panic!("{other:?}"),
        };
        assert_eq!(*msg, back, "the typed path delivers what the JSON decodes to");
    }
}

// --- D-137: the server chooses the socket id ---

/// Pins D-137: by default the socket id is generated in Pusher's format
/// (`<digits>.<digits>`), also when `X-Request-ID` holds a valid socket id;
/// a subscription signed for the generated id succeeds.
#[test]
fn deviation_d137_the_socket_id_is_generated_by_default() {
    let app = app_with(&ws::Config::new());
    let (mut ws, socket_id) = app.connect_with_request_id("1234.5678");
    assert_ne!("1234.5678", socket_id);
    assert!(valid_socket_id(&socket_id), "{socket_id}");
    let (_, other) = app.connect_with_request_id("1234.5678");
    assert_ne!(socket_id, other, "each connection has its own socket id");
    assert_eq!(
        r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"private-foobar"}"#,
        app.subscribe(&mut ws, &socket_id, "private-foobar", None)
    );
}

/// A client that subscribes to a public stream through `$pubsub`
/// (`--public_streams`) whispers to it: the Pusher subscriber of the public
/// channel of that name does not receive it (only private and presence
/// channels take client events); an event posted afterwards arrives first.
#[test]
fn a_public_stream_whisper_does_not_reach_pusher_subscribers() {
    let mut streams = cabby_core::streams::Config::new();
    streams.public = true;
    let app = app_with_pubsub(&streams);
    let (mut pusher, pusher_id) = app.connect();
    assert_eq!(
        r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"orders"}"#,
        app.subscribe(&mut pusher, &pusher_id, "orders", None)
    );

    let node = &app.node;
    let session = crate::node::Session::new(node, Arc::new(Discard), "/cable", None, "cable-1", Vec::new());
    node.authenticated(&session, "cable-1");
    let identifier = json!({"channel": "$pubsub", "stream_name": "orders"}).to_string();
    let subscribe = Message { command: "subscribe".into(), identifier: identifier.clone(), ..Default::default() };
    node.subscribe(&session, &subscribe).expect("subscribe");
    let whisper = Message {
        command: "whisper".into(),
        identifier,
        data: Some(MessageData::Json(json!({"event": "order-created", "data": "{\"forged\":true}"}))),
        ..Default::default()
    };
    node.whisper(&session, &whisper).expect("whisper");

    app.trigger("orders", "marker");
    assert_eq!(r#"{"event":"marker","data":"{}","channel":"orders"}"#, recv(&mut pusher));
}

/// Pins D-231: `--no_streams_whisper` affects `$pubsub` only; Pusher client
/// events on private channels keep working.
#[test]
fn deviation_d231_no_streams_whisper_leaves_pusher_client_events_working() {
    let mut streams = cabby_core::streams::Config::new();
    streams.public = true;
    streams.whisper = true;
    streams.no_whisper = true;
    let app = app_with_pubsub(&streams);
    let (mut a, a_id) = app.connect();
    let (mut b, b_id) = app.connect();
    assert!(app.subscribe(&mut a, &a_id, "private-room", None).contains("subscription_succeeded"));
    assert!(app.subscribe(&mut b, &b_id, "private-room", None).contains("subscription_succeeded"));

    send(&mut a, &json!({"event": "client-typing", "channel": "private-room", "data": {"user": "a"}}).to_string());
    let got: Value = serde_json::from_str(&recv(&mut b)).expect("client event");
    assert_eq!(json!("client-typing"), got["event"]);
    assert_eq!(json!("private-room"), got["channel"]);
}

/// A presence subscription that fails (its `channel_data` names no user)
/// leaves the session no channel state for that channel.
#[test]
fn a_failed_presence_subscription_leaves_no_channel_state() {
    let app = app();
    let (mut a, a_id) = app.connect();
    // The failure is logged; the client is sent nothing.
    app.send_subscribe(&mut a, &a_id, "presence-room", Some("null"));
    // Commands run in order: once this one is confirmed, the failed one is done.
    let confirmed = app.subscribe(&mut a, &a_id, "public-chat", None);
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");

    assert_eq!(None, app.channel_state(&a_id, "presence-room"));
}

/// A validly signed subscribe to a presence channel the socket holds is
/// refused (the client is sent nothing) and leaves the channel as it was:
/// its `channel_data`, its members and their info, and no member event for
/// the others.
#[test]
fn a_duplicate_presence_subscription_keeps_the_held_channel_data() {
    let app = app();
    let x = r#"{"user_id":"10","user_info":{"name":"X"}}"#;
    let (mut a, a_id) = app.connect();
    let confirmed = app.subscribe(&mut a, &a_id, "presence-room", Some(x));
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
    app.wait_for_users("presence-room", &["10"]);
    let (mut b, b_id) = app.connect();
    let confirmed = app.subscribe(&mut b, &b_id, "presence-room", Some(r#"{"user_id":"42"}"#));
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
    assert_eq!(room_member_event("member_added", "42"), recv(&mut a));

    app.send_subscribe(&mut a, &a_id, "presence-room", Some(r#"{"user_id":"11","user_info":{"name":"Y"}}"#));
    // Commands run in order: once this one is confirmed, the duplicate is done.
    let confirmed = app.subscribe(&mut a, &a_id, "public-chat", None);
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
    app.trigger("presence-room", "marker");
    assert_eq!(room_event("marker"), recv(&mut a));
    assert_eq!(room_event("marker"), recv(&mut b));

    let state = app.channel_state(&a_id, "presence-room").expect("the held channel's state");
    assert_eq!(Some(x), state.get("channel_data").map(String::as_str), "{state:?}");
    assert_eq!(vec!["10", "42"], app.users("presence-room"));
    let (mut c, c_id) = app.connect();
    let confirmed = app.subscribe(&mut c, &c_id, "presence-room", Some(r#"{"user_id":"7"}"#));
    assert!(confirmed.contains(r#"\"10\":{\"name\":\"X\"}"#), "{confirmed}");
    assert!(!confirmed.contains(r#"\"11\""#), "{confirmed}");
    assert_eq!(room_member_event("member_added", "7"), recv(&mut b));

    // a leaves as the user it joined as.
    send(&mut a, r#"{"event":"pusher:unsubscribe","data":{"channel":"presence-room"}}"#);
    assert_eq!(room_member_event("member_removed", "10"), recv(&mut b));
}

/// A validly signed subscribe to a private channel the socket holds is
/// refused (the client is sent nothing) and the subscription is kept; one
/// with a bad signature is rejected.
#[test]
fn a_duplicate_private_subscription_is_refused() {
    let app = app();
    let (mut a, a_id) = app.connect();
    let ok = r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"private-chat"}"#;
    assert_eq!(ok, app.subscribe(&mut a, &a_id, "private-chat", None));

    app.send_subscribe(&mut a, &a_id, "private-chat", None);
    send(&mut a, r#"{"event":"pusher:subscribe","data":{"channel":"private-chat","auth":"bla-bla"}}"#);
    assert_eq!(r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#, recv(&mut a));
    app.trigger("private-chat", "marker");
    assert_eq!(r#"{"event":"marker","data":"{}","channel":"private-chat"}"#, recv(&mut a));

    let state = app.channel_state(&a_id, "private-chat").expect("the held channel's state");
    assert_eq!(Some("1"), state.get(VERIFIED_STATE_FIELD).map(String::as_str), "{state:?}");
}

// --- D-198: numeric presence user ids ---

/// D-198: a numeric `user_id` is the user whose id is the number's text, so
/// `10` and `"10"` from two sockets are one member: one `member_added` for the
/// others (with the id as a string), none for the second socket, and one
/// `member_removed` once both have left.
#[test]
fn deviation_d198_numeric_and_string_user_ids_are_one_member() {
    let app = app();

    let (mut c, c_id) = app.connect();
    let confirmed = app.subscribe(&mut c, &c_id, "presence-room", Some(r#"{"user_id":"42"}"#));
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
    app.wait_for_users("presence-room", &["42"]);

    let (mut a, a_id) = app.connect();
    let confirmed = app.subscribe(&mut a, &a_id, "presence-room", Some(r#"{"user_id":10}"#));
    assert!(confirmed.contains(r#"\"ids\":[\"42\",\"10\"]"#), "{confirmed}");
    assert_eq!(room_member_event("member_added", "10"), recv(&mut c));
    app.wait_for_users("presence-room", &["10", "42"]);

    let (mut b, b_id) = app.connect();
    let confirmed = app.subscribe(&mut b, &b_id, "presence-room", Some(r#"{"user_id":"10"}"#));
    assert!(confirmed.contains(r#"\"count\":2"#), "{confirmed}");
    app.trigger("presence-room", "after-b");
    assert_eq!(room_event("after-b"), recv(&mut c));
    assert_eq!(vec!["10", "42"], app.users("presence-room"));

    // The user stays while one of its sockets holds the channel.
    send(&mut a, r#"{"event":"pusher:unsubscribe","data":{"channel":"presence-room"}}"#);
    app.wait_for_users("presence-room", &["10", "42"]);
    app.trigger("presence-room", "after-a");
    assert_eq!(room_event("after-a"), recv(&mut c));
    send(&mut b, r#"{"event":"pusher:unsubscribe","data":{"channel":"presence-room"}}"#);
    assert_eq!(room_member_event("member_removed", "10"), recv(&mut c));
    app.wait_for_users("presence-room", &["42"]);
}

/// D-198: a numeric `user_id` keeps the text it is written with (no rounding,
/// trailing zeros kept), except that an exponent is written `e` with its sign.
#[test]
fn deviation_d198_numeric_user_ids_keep_their_text() {
    for (number, id) in [
        ("10", "10"),
        ("-7", "-7"),
        ("-0", "-0"),
        ("1.5", "1.5"),
        ("1.50", "1.50"),
        ("12345678901234567890123456789", "12345678901234567890123456789"),
        ("1e3", "1e+3"),
        ("1E+3", "1e+3"),
        ("2.5E-1", "2.5e-1"),
    ] {
        assert_eq!(id, decode_user_presence(&format!(r#"{{"user_id":{number}}}"#)).expect(number).id);
    }
    for other in ["true", "[10]", r#"{"id":10}"#] {
        let err = decode_user_presence(&format!(r#"{{"user_id":{other}}}"#)).expect_err(other);
        assert!(
            err.message.starts_with("failed to unmarshal presence data, cause: json: cannot unmarshal"),
            "{other}: {err:?}"
        );
    }
}

/// D-198: `serde_json` reads its private raw value form as the value its
/// text holds, so a `user_id` written in it is the user of that number. Its
/// private number form is an object like any other and fails the
/// subscription.
#[test]
fn deviation_d198_serde_json_private_forms() {
    let data = r#"{"user_id":{"$serde_json::private::RawValue":"10"}}"#;
    assert_eq!("10", decode_user_presence(data).expect(data).id);

    let data = r#"{"user_id":{"$serde_json::private::Number":"10"}}"#;
    assert_eq!(
        "failed to unmarshal presence data, cause: json: cannot unmarshal object into Go struct field \
         pusher.UserPresence.user_id of type string",
        decode_user_presence(data).expect_err(data).message
    );
}

/// D-198: the signature covers `channel_data` as the client sent it: data
/// that names the same user in other text (`"10"` for `10`, other spacing) or
/// another user is refused, and the data signed is confirmed.
#[test]
fn deviation_d198_the_signature_covers_channel_data_as_sent() {
    let app = app();
    let rejected = r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#;
    let signed = r#"{"user_id":10}"#;
    let (mut a, a_id) = app.connect();

    for sent in [r#"{"user_id":"10"}"#, r#"{"user_id": 10}"#, r#"{"user_id":11}"#, r#"{"user_id":10.0}"#] {
        app.send_subscribe_signed_for(&mut a, &a_id, "presence-room", Some(signed), Some(sent));
        assert_eq!(rejected, recv(&mut a), "{sent}");
    }
    assert_eq!(Vec::<String>::new(), app.users("presence-room"));

    app.send_subscribe_signed_for(&mut a, &a_id, "presence-room", Some(signed), Some(signed));
    let confirmed = recv(&mut a);
    assert!(confirmed.contains(r#"\"ids\":[\"10\"]"#), "{confirmed}");
    app.wait_for_users("presence-room", &["10"]);
}

/// Pins D-199: a Pusher handshake from an origin that is not allowed counts
/// one `origin` disconnect and one rejected client.
#[test]
fn deviation_d199_origin() {
    let app = build_app(&ws::Config { allowed_origins: "allowed.test".into(), ..ws::Config::new() }, None, "");
    let uri: tungstenite::http::Uri = format!("ws://{}{}", app.addr, app.conf.websocket_path()).parse().unwrap();
    let req = ClientRequestBuilder::new(uri).with_header("Origin", "http://other.test");
    match tungstenite::client(req, connect(app.addr)) {
        Err(tungstenite::HandshakeError::Failure(tungstenite::Error::Http(resp))) => assert_eq!(403, resp.status()),
        other => panic!("refused with 403, got {:?}", other.map(|(_, resp)| resp.status())),
    }
    crate::node::test_support::assert_counted(&app.metrics, Some(crate::node::DisconnectReason::Origin));
}

// --- D-204: cache channels ---

/// Pins D-204: Cabby keeps no last event for Pusher cache channels, so a
/// subscription to one (`cache-`, `private-cache-`,
/// `private-encrypted-cache-`, `presence-cache-`), signed or not, gets
/// `pusher:subscription_error` on its channel and receives nothing; other
/// channels whose names merely contain `cache` are served as before.
#[test]
fn deviation_d204_cache_channels_are_refused() {
    let app = app();
    let (mut a, socket_id) = app.connect();
    let refused = |channel: &str| {
        format!(
            r#"{{"event":"pusher:subscription_error","data":"{{\"type\":\"UnsupportedChannel\",\"error\":\"cache channels are not supported\",\"status\":400}}","channel":"{channel}"}}"#
        )
    };
    for channel in ["cache-private-x", "cache-presence-x", "cache-x"] {
        send(&mut a, &json!({"event": "pusher:subscribe", "data": {"channel": channel}}).to_string());
        assert_eq!(refused(channel), recv(&mut a), "{channel}");
    }
    for channel in ["private-cache-x", "private-encrypted-cache-x"] {
        assert_eq!(refused(channel), app.subscribe(&mut a, &socket_id, channel, None), "{channel}");
    }
    let member = r#"{"user_id":"10"}"#;
    assert_eq!(refused("presence-cache-x"), app.subscribe(&mut a, &socket_id, "presence-cache-x", Some(member)));

    let confirmed = app.subscribe(&mut a, &socket_id, "public-cache", None);
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
    for channel in ["cache-private-x", "private-cache-x", "presence-cache-x"] {
        app.trigger(channel, "missed");
    }
    app.trigger("public-cache", "marker");
    assert_eq!(r#"{"event":"marker","data":"{}","channel":"public-cache"}"#, recv(&mut a));
    assert_eq!(Vec::<String>::new(), app.users("presence-cache-x"));
}

/// D-204: events posted over the REST API to a cache channel name are
/// accepted ([`App::trigger`] expects `200 {}`); they reach no one, as no
/// client can subscribe there
/// ([`deviation_d204_cache_channels_are_refused`]).
#[test]
fn deviation_d204_rest_events_to_cache_channels_are_accepted() {
    let app = app();
    for channel in ["cache-x", "private-cache-x", "private-encrypted-cache-x", "presence-cache-x"] {
        app.trigger(channel, "missed");
    }
}

// --- D-205: REST API requests ---

/// Serves one request with [`RestApi::handle`]: the status and the body.
fn call(api: &RestApi, method: &str, target: &str, body: &[u8]) -> (u16, String) {
    let res = response(api, method, target, body);
    (res.status().as_u16(), String::from_utf8(res.into_body()).unwrap())
}

fn response(api: &RestApi, method: &str, target: &str, body: &[u8]) -> http::Response<Vec<u8>> {
    let req = http::Request::builder()
        .method(method)
        .uri(target)
        .body(Box::new(Cursor::new(body.to_vec())) as Box<dyn Read + Send>)
        .unwrap();
    api.handle(req)
}

/// Pins D-205: a REST request is served only when `auth_key` is the
/// application key, `auth_version` is `1.0`, every query parameter is signed
/// (keys sorted) and the query parses. Unknown paths are 404.
#[test]
fn deviation_d205_rest_requests_are_checked_as_pusher_defines() {
    let (conf, api, recorded) = rest_api(|_| {});
    let event = br#"{"name":"e","channel":"chat","data":"{}"}"#;
    let post = |path: &str, params: &[(&str, &str)]| {
        call(&api, "POST", &signed_target_with(&conf, "POST", path, Some(event), params), event).0
    };
    let get = |path: &str, params: &[(&str, &str)]| {
        call(&api, "GET", &signed_target_with(&conf, "GET", path, None, params), b"").0
    };
    let users = "/apps/app/channels/presence-room/users";

    assert_eq!(200, post("/apps/app/events", &[]));
    assert_eq!(200, get(users, &[]));
    assert_eq!(200, get(users, &[("info", "user_count")]));
    assert_eq!(200, get(users, &[("filter_by_prefix", "presence-"), ("info", "user_count,subscription_count")]));

    assert_eq!(401, post("/apps/app/events", &[("auth_key", "another-key")]), "another key");
    assert_eq!(401, post("/apps/app/events", &[("auth_version", "2.0")]), "another version");
    let unsigned = format!("{}&info=user_count", signed_target(&conf, "POST", "/apps/app/events", Some(event)));
    assert_eq!(401, call(&api, "POST", &unsigned, event).0, "a parameter left out of the signature");
    let unsigned = format!("{}&info=user_count", signed_target(&conf, "GET", users, None));
    assert_eq!(401, call(&api, "GET", &unsigned, b"").0, "a parameter left out of the signature");
    // A repeated key is signed in the order it was sent: parameters sort by key only.
    let ts = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let query = format!("auth_key={}&auth_timestamp={ts}&auth_version=1.0&x=2&x=1", conf.app_key);
    let signature = Verifier::new(&conf.app_key, &conf.secret).sign(&format!("GET\n{users}\n{query}"));
    let repeated = format!("{users}?{query}&auth_signature={signature}");
    assert_eq!(200, call(&api, "GET", &repeated, b"").0, "a repeated key signed in the order sent");
    let signed = signed_target(&conf, "POST", "/apps/app/events", Some(event));
    for pair in ["a;b=1", "x=%zz"] {
        assert_eq!(401, call(&api, "POST", &format!("{signed}&{pair}"), event).0, "the query pair {pair}");
    }

    for path in ["/apps/app/anything", "/apps/app/channels/batch_events", "/apps/app/events/more", "/apps/app/"] {
        assert_eq!(404, post(path, &[]), "POST {path}");
    }
    for path in ["/apps/app/more/channels/presence-room/users", "/apps/app/channels/", "/apps/app/events"] {
        assert_eq!(404, get(path, &[]), "GET {path}");
    }
    assert_eq!(1, recorded.0.lock().unwrap().len(), "only the first event is broadcast");
}

/// Pins D-205: an event names at most 100 channels (`channels`), in
/// `POST .../events` and in each event of a batch; more is a 400 and nothing
/// of the request is broadcast.
#[test]
fn deviation_d205_an_event_names_at_most_100_channels() {
    let (conf, api, recorded) = rest_api(|_| {});
    let channels = |n: usize| (0..n).map(|i| format!("c{i}")).collect::<Vec<_>>();
    let post = |path: &str, body: Value| {
        let body = body.to_string();
        call(&api, "POST", &signed_target(&conf, "POST", path, Some(body.as_bytes())), body.as_bytes())
    };

    let event = |n: usize| json!({"name": "e", "channels": channels(n), "data": "{}"});
    assert_eq!(200, post("/apps/app/events", event(100)).0);
    assert_eq!(100, recorded.0.lock().unwrap().len());

    let too_many = (400, "Too many channels (101 > 100)".to_owned());
    assert_eq!(too_many, post("/apps/app/events", event(101)));
    let batch = json!({"batch": [{"name": "e", "channel": "chat", "data": "{}"}, event(101)]});
    assert_eq!(too_many, post("/apps/app/batch_events", batch));
    assert_eq!(100, recorded.0.lock().unwrap().len());
}

/// With `max_body_size` 0 or below, every request body is too large: a
/// signed event is answered 413 and not broadcast, on the server as through
/// [`RestApi::handle`].
#[test]
fn a_max_body_size_of_zero_or_less_refuses_every_body() {
    let body = br#"{"name":"e","channel":"chat","data":"{}"}"#;
    for max in [0, -1, i64::MIN] {
        let (conf, api, recorded) = rest_api(|conf| conf.max_body_size = max);
        let target = signed_target(&conf, "POST", "/apps/app/events", Some(body));
        assert_eq!(413, call(&api, "POST", &target, body).0, "{max}");
        assert!(recorded.0.lock().unwrap().is_empty());

        let (conf, server, addr, recorded) =
            served_api_with(crate::server::BODY_READ_TIMEOUT, |conf| conf.max_body_size = max);
        let target = signed_target(&conf, "POST", "/apps/app/events", Some(body));
        assert_eq!(413, request(addr, &format!("POST {target} HTTP/1.1\r\nHost: x"), body).status, "{max}");
        assert!(recorded.0.lock().unwrap().is_empty());
        server.shutdown();
    }
}

/// Pins D-205: a request carries exactly one `auth_signature` (the key in
/// any case); another one, even beside a valid signature, is 401.
#[test]
fn deviation_d205_a_request_has_one_auth_signature() {
    let (conf, api, recorded) = rest_api(|_| {});
    let body = br#"{"name":"e","channel":"chat","data":"{}"}"#;
    let signed = signed_target(&conf, "POST", "/apps/app/events", Some(body));
    assert_eq!(200, call(&api, "POST", &signed, body).0);
    for extra in ["auth_signature=junk", "AUTH_SIGNATURE=junk", "Auth_Signature="] {
        assert_eq!(401, call(&api, "POST", &format!("{signed}&{extra}"), body).0, "{extra}");
    }
    let (path, query) = signed.split_once('?').unwrap();
    let upper = query.replace("auth_signature=", "AUTH_SIGNATURE=");
    assert_eq!(401, call(&api, "POST", &format!("{path}?{upper}"), body).0, "the key in capitals only");
    assert_eq!(1, recorded.0.lock().unwrap().len(), "only the first request is broadcast");
}

/// Pins D-205: a request to an endpoint with a body (`events`,
/// `batch_events`) is 401 without `body_md5`, before its body is read: a
/// body over `max_body_size` is 401, not 413.
#[test]
fn deviation_d205_a_body_request_without_body_md5_is_refused_before_the_body_is_read() {
    let (conf, api, recorded) = rest_api(|conf| conf.max_body_size = 8);
    let body = br#"{"name":"e","channel":"chat","data":"{}"}"#;
    for path in ["/apps/app/events", "/apps/app/batch_events"] {
        assert_eq!(401, call(&api, "POST", &signed_target(&conf, "POST", path, None), body).0, "{path}");
        assert_eq!(413, call(&api, "POST", &signed_target(&conf, "POST", path, Some(body)), body).0, "{path}");
    }
    assert!(recorded.0.lock().unwrap().is_empty());
}

/// Pins D-205: without an application key (a [`RestApi`] built directly),
/// every request is 401, also one whose `auth_key` is empty.
#[test]
fn deviation_d205_an_empty_app_key_refuses_every_request() {
    let (conf, api, recorded) = rest_api(|conf| conf.app_key = String::new());
    let body = br#"{"name":"e","channel":"chat","data":"{}"}"#;
    assert_eq!(401, call(&api, "POST", &signed_target(&conf, "POST", "/apps/app/events", Some(body)), body).0);
    assert!(recorded.0.lock().unwrap().is_empty());
}

// --- D-206: the socket id is the server's ---

/// Pins D-206: with `request_id_as_session_id`, a Pusher connection still
/// gets a socket id the server generates (in Pusher's format), also when
/// `X-Request-ID` holds a valid socket id; two connections with the same
/// header get two ids, and the header is logged as the request id.
#[test]
fn deviation_d206_the_socket_id_is_generated_with_request_id_as_session_id() {
    let app = app_with(&ws::Config { request_id_as_session_id: true, ..ws::Config::new() });
    let (mut ws, socket_id) = app.connect_with_request_id("1234.5678");
    assert_ne!("1234.5678", socket_id);
    assert!(valid_socket_id(&socket_id), "{socket_id}");
    let (_other_ws, other) = app.connect_with_request_id("1234.5678");
    assert_ne!(socket_id, other, "each connection has its own socket id");
    assert_eq!(
        r#"{"event":"pusher_internal:subscription_succeeded","data":"{}","channel":"private-foobar"}"#,
        app.subscribe(&mut ws, &socket_id, "private-foobar", None)
    );
    let session = app.node.hub().sessions().into_iter().find(|s| s.get_id() == socket_id).expect("the session");
    let context = session.logger().context().iter().map(|a| format!("{}={:?}", a.key, a.value)).collect::<Vec<_>>();
    assert!(context.iter().any(|a| a.starts_with("request_id=") && a.contains("1234.5678")), "{context:?}");
}

// --- D-246: channel queries and event information ---

fn query(api: &RestApi, path: &str, params: &[(&str, &str)]) -> http::Response<Vec<u8>> {
    let target = signed_target_with(&api.conf, "GET", path, None, params);
    response(api, "GET", &target.replace(' ', "%20"), b"")
}

fn publish(api: &RestApi, endpoint: &str, value: Value) -> http::Response<Vec<u8>> {
    let path = format!("/apps/{}/{endpoint}", api.conf.app_id);
    let body = serde_json::to_vec(&value).unwrap();
    response(api, "POST", &signed_target(&api.conf, "POST", &path, Some(&body)), &body)
}

fn assert_json(res: http::Response<Vec<u8>>, expected: Value) {
    assert_eq!(200, res.status(), "{res:?}");
    assert_eq!("application/json", res.headers()[http::header::CONTENT_TYPE]);
    assert_eq!(expected, serde_json::from_slice::<Value>(res.body()).unwrap());
}

#[test]
fn deviation_d246_channel_queries() {
    let (conf, api, _) = rest_api(|_| {});
    let list = "/apps/app/channels";
    let room = "/apps/app/channels/presence-room";
    assert_json(query(&api, list, &[]), json!({"channels":{}}));
    assert_json(query(&api, room, &[("info", "")]), json!({"occupied":false}));
    assert_json(
        query(&api, room, &[("info", "user_count, subscription_count ,user_count")]),
        json!({"occupied":false,"user_count":0,"subscription_count":0}),
    );
    assert_json(
        query(&api, "/apps/app/channels/users", &[("info", "subscription_count")]),
        json!({"occupied":false,"subscription_count":0}),
    );
    for path in [list, room] {
        for info in [",", "user_count,", "cache", "unknown", " ", "subscription_count,,user_count"] {
            let res = query(&api, path, &[("filter_by_prefix", "presence-"), ("info", info)]);
            assert_eq!(400, res.status(), "{info}");
            assert_eq!("text/plain; charset=utf-8", res.headers()[http::header::CONTENT_TYPE]);
        }
        assert_eq!(401, call(&api, "GET", path, b"").0);
        let target = signed_target_with(
            &conf,
            "GET",
            path,
            None,
            &[("filter_by_prefix", "presence-"), ("info", "subscription_count")],
        );
        assert_eq!(401, call(&api, "GET", &target.replace("subscription_count", "user_count"), b"").0);
        assert_eq!(401, call(&api, "GET", &target.replace("=presence-", "=private-"), b"").0);
        assert_eq!(401, call(&api, "GET", &format!("{target}&auth_signature=x"), b"").0);
        for pair in [("auth_version", "2.0"), ("auth_key", "bad"), ("auth_timestamp", "1")] {
            assert_eq!(401, query(&api, path, &[pair]).status());
        }
    }
    let target = signed_target(&conf, "GET", room, None);
    assert_eq!(200, call(&api, "GET", &target.replace("-room", "%2Droom"), b"").0);
    assert_eq!(401, call(&api, "GET", &target.replace("-room", "-other"), b"").0);
    for path in [
        "/apps/app/channels/",
        "/apps/app/channels/a/b",
        "/apps/app/channels//users",
        "/apps/app/channels/a/b/users",
        "/apps/app/channels/a%2Fb",
        "/apps/app/channels/a/users/",
    ] {
        assert_eq!(404, query(&api, path, &[]).status(), "{path}");
    }
    assert_eq!(400, query(&api, list, &[("info", "user_count")]).status());
    assert_eq!(400, query(&api, list, &[("filter_by_prefix", "presence"), ("info", "user_count")]).status());
    assert_eq!(400, query(&api, "/apps/app/channels/public", &[("info", "user_count")]).status());
    assert_eq!(400, query(&api, "/apps/app/channels/public/users", &[]).status());
    assert_json(query(&api, "/apps/app/channels/presence-room/users", &[("info", "unknown")]), json!({"users":[]}));

    // Cap repeated info attributes.
    let too_many = vec!["subscription_count"; MAX_INFO_ATTRIBUTES + 1].join(",");
    assert_eq!(400, query(&api, room, &[("info", &too_many)]).status());
    assert_eq!(400, publish(&api, "events", json!({"channel":"chat","info":too_many})).status());
}

#[test]
fn deviation_d246_query_parameters_are_exact_and_unique() {
    let (conf, api, _) = rest_api(|_| {});
    let list = "/apps/app/channels";
    let room = "/apps/app/channels/presence-room";
    let ts = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let sign_raw = |method: &str, path: &str, raw_query: &str| {
        let pairs = query_pairs(raw_query).unwrap();
        let method_http: http::Method = method.parse().unwrap();
        let sig = Verifier::new(&conf.app_key, &conf.secret).sign_bytes(&string_to_sign(
            &method_http,
            path.as_bytes(),
            &pairs,
        ));
        format!("{path}?{raw_query}&auth_signature={sig}")
    };

    // Case mutation of recognized parameters must not strip filters or info while keeping the signature valid.
    for raw in [
        format!("Filter_by_prefix=presence-&auth_key=key&auth_timestamp={ts}&auth_version=1.0"),
        format!("Info=subscription_count&auth_key=key&auth_timestamp={ts}&auth_version=1.0"),
        format!("Auth_Key=key&auth_timestamp={ts}&auth_version=1.0"),
        format!("auth_key=key&Auth_Timestamp={ts}&auth_version=1.0"),
        format!("auth_key=key&auth_timestamp={ts}&Auth_Version=1.0"),
        // Duplicate recognized parameters (same case or mixed case) are refused.
        format!("auth_key=key&auth_timestamp={ts}&auth_version=1.0&filter_by_prefix=a&filter_by_prefix=b"),
        format!("auth_key=key&auth_timestamp={ts}&auth_version=1.0&Filter_by_prefix=a&filter_by_prefix=b"),
        format!("auth_key=key&auth_timestamp={ts}&auth_version=1.0&info=subscription_count&info=user_count"),
        format!("auth_key=key&auth_timestamp={ts}&auth_version=1.0&Info=subscription_count&info=user_count"),
    ] {
        assert_eq!(401, call(&api, "GET", &sign_raw("GET", list, &raw), b"").0, "{raw}");
    }
    let mixed_info = format!("Info=user_count&auth_key=key&auth_timestamp={ts}&auth_version=1.0");
    assert_eq!(401, call(&api, "GET", &sign_raw("GET", room, &mixed_info), b"").0);
    let body = br#"{"name":"e","channel":"chat","data":"{}"}"#;
    use md5::Digest as _;
    let md5 = hex(&md5::Md5::digest(body));
    let mixed_md5 = format!("Body_md5={md5}&auth_key=key&auth_timestamp={ts}&auth_version=1.0");
    assert_eq!(401, call(&api, "POST", &sign_raw("POST", "/apps/app/events", &mixed_md5), body).0);
}

#[test]
fn deviation_d246_signed_invalid_utf8() {
    let (conf, api, _) = rest_api(|_| {});
    let ts = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    for (suffix, extra) in [
        ("/%FF", ""),
        ("/presence-%FF/users", ""),
        ("", "&filter_by_prefix=%FF"),
        ("", "&info=%FF"),
        ("/chat", "&info=%FF"),
    ] {
        let path = format!("/apps/app/channels{suffix}");
        let params = format!("auth_key=key&auth_timestamp={ts}&auth_version=1.0{extra}");
        let raw = server::percent_decode(&format!("GET\n{path}\n{params}"));
        let signature = Verifier::new(&conf.app_key, &conf.secret).sign_bytes(&raw);
        let target = format!("{path}?{params}&auth_signature={signature}");
        assert_eq!(400, call(&api, "GET", &target, b"").0, "{target}");
    }
}

#[test]
fn deviation_d246_event_info() {
    let (_, api, recorded) = rest_api(|_| {});
    for info in ["cache", "subscription_count,", "user_count,,subscription_count"] {
        let res = publish(&api, "events", json!({"channel":"chat","info":info}));
        assert_eq!(400, res.status());
        assert_eq!("text/plain; charset=utf-8", res.headers()[http::header::CONTENT_TYPE]);
    }
    assert!(recorded.0.lock().unwrap().is_empty());
    api.broker.presence_add("presence-room", "s", "member", json!({})).unwrap();
    let res = publish(
        &api,
        "events",
        json!({"name":"e","channels":["presence-room","chat","chat"],
        "info":" user_count , subscription_count,subscription_count "}),
    );
    assert_json(
        res,
        json!({"channels":{"chat":{"subscription_count":0},"presence-room":{"subscription_count":0,"user_count":1}}}),
    );
    assert_eq!(3, recorded.0.lock().unwrap().len());
    assert_json(publish(&api, "events", json!({"info":"subscription_count"})), json!({"channels":{}}));
    let res = publish(&api, "events", json!({"channel":"chat","info":""}));
    assert_eq!(200, res.status());
    assert_eq!("text/plain; charset=utf-8", res.headers()[http::header::CONTENT_TYPE]);
    assert_eq!(b"{}", res.body().as_slice());
}

#[test]
fn deviation_d246_batch_info() {
    let (_, api, recorded) = rest_api(|_| {});
    for last in [
        json!({"channel":"chat","info":"unknown"}),
        json!({"channel":"chat","info":","}),
        json!({"channels":["x","y"],"info":"subscription_count"}),
    ] {
        let res = publish(&api, "batch_events", json!({"batch":[{"channel":"first"},last]}));
        assert_eq!(400, res.status());
    }
    assert!(recorded.0.lock().unwrap().is_empty());
    let res = publish(
        &api,
        "batch_events",
        json!({"batch":[
            {"channels":["x","y"]},
            {"channels":["presence-room"],"info":"user_count,subscription_count"},
            {"channel":"chat","info":"user_count"},
            {"info":"subscription_count"},
            {"channel":"chat","info":"subscription_count"}
        ]}),
    );
    assert_json(res, json!({"batch":[{},{"user_count":0,"subscription_count":0},{},{},{"subscription_count":0}]}));
    assert_eq!(5, recorded.0.lock().unwrap().len());
    let res = publish(&api, "batch_events", json!({"batch":[{"channel":"chat","info":""}]}));
    assert_eq!(200, res.status());
    assert_eq!("text/plain; charset=utf-8", res.headers()[http::header::CONTENT_TYPE]);
    assert_eq!(b"{}", res.body().as_slice());
}

#[test]
fn deviation_d246_presence_support_checked_before_broadcast() {
    let (conf, _, recorded) = rest_api(|_| {});
    let broker = Arc::new(core_broker::Legacy::new(Arc::new(Loopback::default())));
    let api = RestApi::new(recorded.clone(), broker, conf);
    let params = [("filter_by_prefix", "presence-"), ("info", "user_count")];
    for path in ["/apps/app/channels", "/apps/app/channels/presence-room", "/apps/app/channels/presence-room/users"] {
        assert_eq!(501, query(&api, path, &params).status());
    }
    assert_eq!(400, query(&api, "/apps/app/channels", &[("info", "user_count")]).status());
    assert_eq!(501, publish(&api, "events", json!({"channels":["chat","presence-room"],"info":"user_count"})).status());
    let batch = json!({"batch":[{"channel":"chat"}, {"channel":"presence-room","info":"user_count"}]});
    assert_eq!(501, publish(&api, "batch_events", batch).status());
    assert!(recorded.0.lock().unwrap().is_empty());
    assert_json(
        publish(&api, "events", json!({"channel":"chat","info":"user_count"})),
        json!({"channels":{"chat":{}}}),
    );
    assert_json(
        query(&api, "/apps/app/channels/presence-room", &[("info", "subscription_count")]),
        json!({"occupied":false,"subscription_count":0}),
    );
}

struct TestChannels;

tokio::task_local! {
    static HTTP_REQUEST: ();
}

impl ChannelQuery for TestChannels {
    fn occupied_channels(
        &self,
        prefix: &str,
        _: Option<&CancellationToken>,
    ) -> Result<Vec<(String, usize)>, QueryError> {
        assert!(HTTP_REQUEST.try_with(|_| ()).is_err(), "query ran in the HTTP request task");
        assert_eq!("presence-", prefix);
        Ok(vec![("presence-z".into(), 2), ("presence-a".into(), 1)])
    }

    fn channel_subscription_count(&self, _: &str) -> Result<usize, QueryError> {
        panic!("a list query should reuse the counts from occupied_channels")
    }
}

#[test]
fn deviation_d246_channel_list_runs_outside_the_http_task() {
    use crate::server::Handler;

    let (conf, api, _) = rest_api(|c| c.add_cors_headers = true);
    let handler = Arc::new(api.with_channel_query(Arc::new(TestChannels))).into_handler();
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler(&conf.api_path(), move |req| HTTP_REQUEST.scope((), handler.call(req)));
    let addr = start(&server);
    let _guard = crate::server::tests::support::ServerGuard(server);
    let target = signed_target_with(
        &conf,
        "GET",
        "/apps/app/channels",
        None,
        &[("filter_by_prefix", "presence-"), ("info", "subscription_count")],
    );
    let res = crate::server::tests::support::get(addr, &target);
    assert_eq!(200, res.status);
    assert_eq!(Some("*"), res.header("access-control-allow-origin"));
    assert_eq!(
        br#"{"channels":{"presence-a":{"subscription_count":1},"presence-z":{"subscription_count":2}}}"#,
        res.body.as_slice()
    );
}

#[test]
fn deviation_d246_presence_read_errors() {
    // A closed broker supports presence, but cannot complete a read.
    let broker = crate::broker::RedisBroker::new(
        None,
        None,
        &core_broker::Config::new(),
        &crate::redis::RedisConfig::new(),
        &crate::broker::RedisBrokerConfig::new(),
        None,
    )
    .unwrap();
    broker.shutdown().unwrap();
    let (conf, _, recorded) = rest_api(|_| {});
    let api = RestApi::new(recorded.clone(), Arc::new(broker), conf);
    assert_eq!(500, query(&api, "/apps/app/channels/presence-room", &[("info", "user_count")]).status());
    assert_eq!(400, query(&api, "/apps/app/channels/presence-room/users", &[]).status());
    // After broadcasting, a failed presence read omits `user_count` instead of
    // returning 500 so retrying publishers do not deliver the event twice.
    assert_json(
        publish(&api, "events", json!({"channel":"presence-room","info":"user_count,subscription_count"})),
        json!({"channels":{"presence-room":{"subscription_count":0}}}),
    );
    assert_json(
        publish(
            &api,
            "batch_events",
            json!({"batch":[{"channel":"presence-room","info":"user_count,subscription_count"}]}),
        ),
        json!({"batch":[{"subscription_count":0}]}),
    );
    assert_eq!(2, recorded.0.lock().unwrap().len());
    let api = api.with_channel_query(Arc::new(TestChannels));
    let params = [("filter_by_prefix", "presence-"), ("info", "user_count")];
    assert_eq!(500, query(&api, "/apps/app/channels", &params).status());

    // A client that is gone stops a query before it calls the broker.
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let err = api.get_channels(b"presence-", b"user_count", Some(&cancelled)).err().expect("cancelled");
    assert_eq!(499, err.status);
    let err = api.get_channel(b"presence-room", b"subscription_count", Some(&cancelled)).err().expect("cancelled");
    assert_eq!(499, err.status);
    assert_eq!(499, api.handle_get_users(b"presence-room", Some(&cancelled)).status);

    // It does not stop a publication, only the reads for the answer.
    let event = json!({"channel":"presence-room","info":"subscription_count,user_count"});
    assert_eq!(200, api.handle_events(&serde_json::to_vec(&event).unwrap(), Some(&cancelled)).status);
    let batch = serde_json::to_vec(&json!({"batch":[event]})).unwrap();
    assert_eq!(200, api.handle_batch_events(&batch, Some(&cancelled)).status);
    assert_eq!(4, recorded.0.lock().unwrap().len());
}

#[test]
fn deviation_d246_identifiers_match_the_encoded_channel_exactly() {
    for name in ["chat", "日本語", "a\\b", "a\"b", "a\nb", "<>&", "\u{2028}", "\u{2029}"] {
        let id = channel_to_identifier(name);
        assert!(is_pusher_channel_identifier(name, &id));
        assert!(!is_pusher_channel_identifier("other", &id));
        assert!(!is_pusher_channel_identifier(name, &id.replace("$pusher", "ChatChannel")));
        assert!(!is_pusher_channel_identifier(name, &format!("{id} ")));
    }
    assert!(!is_pusher_channel_identifier("<", &format!("{IDENTIFIER_PREFIX}<\"}}")));
}

#[test]
fn deviation_d246_live_channels() {
    let mut streams = cabby_core::streams::Config::new();
    streams.public = true;
    let app = app_with_pubsub(&streams);
    let node = &app.node;
    let cable = Session::new(node, Arc::new(Discard), "/cable", None, "cable-1", Vec::new());
    node.authenticated(&cable, "cable-1");
    for stream in ["orders", "only-cable"] {
        let identifier = json!({"channel":"$pubsub","stream_name":stream}).to_string();
        node.subscribe(
            &cable,
            &Message { command: "subscribe".into(), identifier: identifier.clone(), ..Default::default() },
        )
        .unwrap();
        assert_eq!(1, node.hub().stream_identifier_count(stream, &identifier));
    }

    // Serve the same node on the main HTTP listener and a dedicated API port.
    let port = cabby_bench::ports::reserve();
    let mut conf = app.conf.clone();
    conf.api_port = i64::from(port.get());
    let (http, _) = server::for_host_port("127.0.0.1", &port.get().to_string()).unwrap();
    let api = Server::new(Arc::new(NodeBroadcastHandler(node.clone())), node.broker(), conf)
        .with_channel_query(Arc::new(NodeChannelQuery(node.clone())));
    api.start().unwrap();
    api.run().unwrap();
    let addr = http.local_addr().unwrap();
    let _guard = crate::server::tests::support::ServerGuard(http);
    let get = |suffix: &str, params: &[(&str, &str)]| {
        let path = format!("/apps/my-test-id/channels{suffix}");
        let target = signed_target_with(&app.conf, "GET", &path, None, params);
        let (status, body) = app.api("GET", &target, b"");
        assert_eq!(200, status, "{body}");
        let other = crate::server::tests::support::get(addr, &target);
        assert_eq!(200, other.status);
        assert_eq!(body.as_bytes(), other.body);
        serde_json::from_str::<Value>(&body).unwrap()
    };
    let counts = [("info", "subscription_count")];
    assert_eq!(json!({"channels":{}}), get("", &[]));
    assert_eq!(json!({"occupied":false,"subscription_count":0}), get("/orders", &counts));

    let (mut a, aid) = app.connect();
    let (mut b, bid) = app.connect();
    let member = Some(r#"{"user_id":"42"}"#);
    assert!(app.subscribe(&mut a, &aid, "orders", None).contains("subscription_succeeded"));
    assert!(app.subscribe(&mut a, &aid, "presence-room", member).contains("subscription_succeeded"));
    app.wait_for_users("presence-room", &["42"]);
    assert!(app.subscribe(&mut b, &bid, "presence-room", member).contains("subscription_succeeded"));
    assert_eq!(json!({"channels":{"orders":{},"presence-room":{}}}), get("", &[]));
    assert_eq!(
        json!({"channels":{"orders":{"subscription_count":1}}}),
        get("", &[("filter_by_prefix", "ord"), ("info", "subscription_count")])
    );
    assert_eq!(json!({"occupied":true,"subscription_count":1}), get("/orders", &counts));
    let info = ("info", "subscription_count,user_count");
    assert_eq!(
        json!({"channels":{"presence-room":{"subscription_count":2,"user_count":1}}}),
        get("", &[("filter_by_prefix", "presence-"), info])
    );
    assert_eq!(json!({"occupied":true,"subscription_count":2,"user_count":1}), get("/presence-room", &[info]));

    let event = json!({"name":"e","channels":["orders","presence-room"],"info":info.1});
    assert_json(
        publish(&api.api, "events", event),
        json!({"channels":{
            "orders":{"subscription_count":1},"presence-room":{"subscription_count":2,"user_count":1}
        }}),
    );
    assert_json(
        publish(
            &api.api,
            "batch_events",
            json!({"batch":[
                {"name":"e","channel":"presence-room","info":info.1},{"name":"e","channel":"orders","info":info.1}
            ]}),
        ),
        json!({"batch":[{"subscription_count":2,"user_count":1},{"subscription_count":1}]}),
    );

    send(&mut a, r#"{"event":"pusher:unsubscribe","data":{"channel":"orders"}}"#);
    let leave = r#"{"event":"pusher:unsubscribe","data":{"channel":"presence-room"}}"#;
    send(&mut a, leave);
    send(&mut b, leave);
    app.wait_for_users("presence-room", &[]);
    assert_eq!(json!({"occupied":false,"subscription_count":0,"user_count":0}), get("/presence-room", &[info]));
    assert_eq!(json!({"channels":{}}), get("", &counts));
}

mod cache_tests;
mod cluster_tests;
mod user_tests;
mod webhook_tests;

#[test]
fn presence_confirmation_reuses_only_canonical_json_strings() {
    let id = channel_to_identifier("presence-<room>");
    let user = json!({"html":"<>&", "lines":"\r\n\u{2028}\u{2029}", "nested":["\\", "\"", "日本語"]});
    let presence = PresenceConfirmation {
        presence: PusherPresenceInfo { count: 1, ids: vec!["a\"b"], hash: BTreeMap::from([("a\"b", Some(&user))]) },
    };
    let transmission = with_presence(common::confirmation_message(&id), &presence);
    let reply = Reply {
        identifier: id,
        kind: common::CONFIRMED_TYPE.into(),
        message: Some(gojson::to_string(&presence).into()),
        ..Default::default()
    };
    assert_eq!(transmission, gojson::to_string(&reply));
    let expected = Encoder::new().encode_message(&reply).unwrap().unwrap();
    assert_eq!(presence_frame(&transmission).unwrap().unwrap(), expected);
    // A non-canonical escape in a backend transmission must be re-encoded.
    let alternate = transmission.replace("nested", r"\u006eested");
    assert!(presence_frame(&alternate).is_none());
    assert_eq!(Encoder::new().encode_raw_transmission(&alternate).unwrap().unwrap(), expected);
}

#[test]
#[ignore = "manual timing"]
fn hot_path_pusher() {
    let (conf, api, _) = rest_api(|_| {});
    let batch = vec![json!({"name":"event", "channel":"room", "data":"x".repeat(1024)}); 10];
    let body = serde_json::to_vec(&json!({"batch":batch})).unwrap();
    crate::hot_paths::measure("Pusher batch decode 10 x 1 KiB", 2000, || {
        api.decode_batch_events(std::hint::black_box(&body)).ok().unwrap()
    });
    for i in 0..100 {
        let id = i.to_string();
        api.broker.presence_add("presence-room", &id, &id, json!({"bio":"x".repeat(256)})).unwrap();
    }
    let ctrl = Controller::new(Some(api.broker.clone()), conf);
    let id = channel_to_identifier("presence-room");
    let mut env = SessionEnv::default();
    env.merge_channel_state(&id, &StringMap::from([(VERIFIED_STATE_FIELD.into(), "1".into())]));
    let enc = Encoder::new();
    crate::hot_paths::measure("Pusher presence subscribe + encode 100 members", 300, || {
        let res = ctrl.subscribe("1.1", Some(&env), "", &id).result.unwrap();
        assert_eq!(res.status, Status::Success);
        enc.encode_raw_transmission(&res.transmissions[0]).unwrap().unwrap()
    });
}
