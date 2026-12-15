//! Who receives a whisper. A whisper goes to the subscriptions that take
//! whispers on its stream (their whisper stream, `$w` in the channel state,
//! names it: a `$pubsub` subscription with whispers on, a public stream, an
//! application channel that enables whispers on the stream, a Pusher private
//! or presence channel), never to the sender, and to no other subscriber of
//! the stream: not to a Turbo Streams subscription of the same name, nor to an
//! application channel that streams from it without whispers.
//!
//! Nodes publish over a pub/sub double that encodes every publication as the
//! servers write it to Redis, keeps it, and hands it to every node (the
//! publisher's too), decoded as the Redis subscriber decodes it.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use cabby_core::broker::{Broadcaster, Broker, Legacy};
use cabby_core::common::{
    CommandResult, ConnectResult, Controller, ControllerError, Message, MessageData, Outcome, PubSubMessage,
    RemoteCommandMessage, SessionEnv, Status, StreamMessage, StringMap, WHISPER_STREAM_STATE,
    pub_sub_message_from_json,
};
use cabby_core::router::RouterController;
use cabby_core::streams::{self, StreamsController};
use cabby_core::utils::MessageVerifier;
use serde_json::{Value, json};

use super::test_support::{Rec, RecConn};
use super::{Config, Node, Session};

const SECRET: &str = "s3cr3t";
const STREAM: &str = "room";
const WHISPERED: &str = "message:psst";
const MARKER: &str = "message:marker";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Pub/sub shared by the nodes: what one node publishes reaches every node.
#[derive(Default)]
struct Wire {
    nodes: Mutex<Vec<Weak<Node>>>,
    published: Mutex<Vec<Vec<u8>>>,
}

impl Wire {
    fn deliver(&self, payload: Vec<u8>) {
        lock(&self.published).push(payload.clone());
        let nodes: Vec<Arc<Node>> = lock(&self.nodes).iter().filter_map(Weak::upgrade).collect();
        for node in nodes {
            match pub_sub_message_from_json(&payload).expect("a publication") {
                PubSubMessage::Stream(m) => node.broadcast(&m),
                PubSubMessage::RemoteCommand(c) => node.execute_remote_command(&c),
                PubSubMessage::Batch(_) => unreachable!("nodes publish no batches"),
            }
        }
    }

    /// What was published, decoded.
    fn published(&self) -> Vec<PubSubMessage> {
        lock(&self.published).iter().map(|p| pub_sub_message_from_json(p).expect("a publication")).collect()
    }
}

impl Broadcaster for Wire {
    /// As the Redis subscriber publishes on the stream's channel.
    fn broadcast(&self, msg: &StreamMessage) {
        cabby_core::pubsub::stream_publication(msg, |_, json| self.deliver(json));
    }
    fn broadcast_command(&self, msg: &RemoteCommandMessage) {
        self.deliver(cabby_core::gojson::to_vec(msg));
    }
    fn subscribe(&self, _stream: &str) {}
    fn unsubscribe(&self, _stream: &str) {}
}

/// `{"channel":"AppChannel","whispers":true|false}` streams from [`STREAM`];
/// with `whispers` its answer enables whispers on it (`$w`), as an
/// application channel does with `whispers_to`. With `"rejected":true` it
/// rejects the subscription after that, with the same answer otherwise.
struct AppChannel;

impl Controller for AppChannel {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn authenticate(&self, _sid: &str, _env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        Outcome { result: None, error: Some(ControllerError::new("not used")) }
    }
    fn subscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, channel: &str) -> Outcome<CommandResult> {
        let options = serde_json::from_str::<Value>(channel).unwrap_or_default();
        let istate = (options["whispers"] == true)
            .then(|| StringMap::from([(WHISPER_STREAM_STATE.to_owned(), STREAM.to_owned())]));
        let rejected = options["rejected"] == true;
        let kind = if rejected { "reject_subscription" } else { "confirm_subscription" };
        Outcome {
            result: Some(CommandResult {
                status: if rejected { Status::Failure } else { Status::Success },
                streams: vec![STREAM.to_owned()],
                transmissions: vec![json!({"type": kind, "identifier": channel}).to_string()],
                istate,
                ..Default::default()
            }),
            error: None,
        }
    }
    fn unsubscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, _channel: &str) -> Outcome<CommandResult> {
        Outcome { result: Some(CommandResult { status: Status::Success, ..Default::default() }), error: None }
    }
    fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: Some(ControllerError::new("not used")) }
    }
    fn disconnect(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &[String]) -> Result<(), ControllerError> {
        Ok(())
    }
}

/// `$pubsub` with whispers on signed streams (`--streams_whisper`), Turbo
/// Streams with the same key, and [`AppChannel`] for everything else.
fn controller() -> Arc<dyn Controller> {
    let mut conf = streams::Config::new();
    conf.secret = SECRET.to_owned();
    conf.whisper = true;
    let mut router = RouterController::new(Arc::new(AppChannel));
    router.route(&conf.pubsub_channel, Arc::new(StreamsController::for_config(&conf))).expect("route");
    router.route("Turbo::StreamsChannel", Arc::new(StreamsController::turbo(SECRET))).expect("route");
    Arc::new(router)
}

fn signed_stream() -> String {
    MessageVerifier::new(SECRET).generate(&json!(STREAM)).expect("signed name")
}

fn pubsub() -> String {
    json!({"channel": "$pubsub", "signed_stream_name": signed_stream()}).to_string()
}

fn turbo() -> String {
    json!({"channel": "Turbo::StreamsChannel", "signed_stream_name": signed_stream()}).to_string()
}

fn app(whispers: bool) -> String {
    json!({"channel": "AppChannel", "whispers": whispers}).to_string()
}

struct Cluster {
    wire: Arc<Wire>,
    nodes: Vec<Arc<Node>>,
}

impl Cluster {
    fn new(servers: usize) -> Self {
        Self::with_configs(&vec![Config::new(); servers])
    }

    /// One server per config.
    fn with_configs(configs: &[Config]) -> Self {
        let wire = Arc::new(Wire::default());
        let nodes: Vec<Arc<Node>> = configs
            .iter()
            .map(|config| {
                let node = Node::new(config.clone(), vec![super::NodeOption::Controller(controller())]);
                node.set_broker(Arc::new(Legacy::new(wire.clone())) as Arc<dyn Broker>);
                lock(&wire.nodes).push(Arc::downgrade(&node));
                node
            })
            .collect();
        Self { wire, nodes }
    }

    /// A session of server `server` subscribed with `identifier`.
    fn client(&self, server: usize, sid: &str, identifier: &str) -> Client {
        let node = self.nodes[server].clone();
        let rec = Arc::new(Rec::default());
        let session = Session::new(&node, Arc::new(RecConn(rec.clone())), "/cable", None, sid, Vec::new());
        node.authenticated(&session, sid);
        let msg = Message { command: "subscribe".into(), identifier: identifier.to_owned(), ..Default::default() };
        node.subscribe(&session, &msg).expect("subscribe");
        rec.wait_frames(1);
        assert_eq!(vec![format!("confirm_subscription:{identifier}")], rec.frames(), "{sid} is subscribed");
        Client { node, session, rec, identifier: identifier.to_owned() }
    }

    /// Broadcasts the marker to [`STREAM`] from server 0: it reaches every
    /// subscriber after what was published before it.
    fn marker(&self) {
        let msg = StreamMessage { stream: STREAM.to_owned(), data: json!("marker").to_string(), ..Default::default() };
        self.nodes[0].broker().handle_broadcast(&msg).expect("broadcast");
    }
}

struct Client {
    node: Arc<Node>,
    session: Arc<Session>,
    rec: Arc<Rec>,
    identifier: String,
}

impl Client {
    fn whisper(&self, text: &str) {
        let msg = Message {
            command: "whisper".into(),
            identifier: self.identifier.clone(),
            data: Some(MessageData::Json(json!(text))),
            ..Default::default()
        };
        self.node.whisper(&self.session, &msg).expect("whisper");
    }

    /// The messages received up to the marker (left out).
    fn messages_before_marker(&self) -> Vec<String> {
        loop {
            let frames = self.rec.frames();
            let messages: Vec<String> = frames.iter().filter(|f| f.starts_with("message:")).cloned().collect();
            if let Some(end) = messages.iter().position(|m| m == MARKER) {
                return messages[..end].to_vec();
            }
            self.rec.wait_frames(frames.len() + 1);
        }
    }
}

/// What each client got before the marker, by name.
fn received(clients: &[(&str, &Client)]) -> Vec<(String, Vec<String>)> {
    clients.iter().map(|(name, c)| ((*name).to_owned(), c.messages_before_marker())).collect()
}

fn expected(rows: &[(&str, &[&str])]) -> Vec<(String, Vec<String>)> {
    rows.iter().map(|(name, m)| ((*name).to_owned(), m.iter().map(|s| (*s).to_owned()).collect())).collect()
}

/// The `$pubsub` peer of a Turbo Streams subscriber (same signed name, so
/// the same stream) whispers: its other `$pubsub` peer and an application
/// channel with whispers on the stream receive the whisper; the Turbo
/// subscriber, an application channel streaming from the stream without
/// whispers and the sender do not.
#[test]
fn a_whisper_reaches_only_the_subscriptions_that_take_whispers() {
    let cluster = Cluster::new(1);
    let sender = cluster.client(0, "sender", &pubsub());
    let peer = cluster.client(0, "peer", &pubsub());
    let turbo = cluster.client(0, "turbo", &turbo());
    let with = cluster.client(0, "app-with-whispers", &app(true));
    let without = cluster.client(0, "app-without-whispers", &app(false));

    sender.whisper("psst");
    cluster.marker();

    assert_eq!(
        expected(&[
            ("sender", &[]),
            ("peer", &[WHISPERED]),
            ("turbo", &[]),
            ("app-with-whispers", &[WHISPERED]),
            ("app-without-whispers", &[]),
        ]),
        received(&[
            ("sender", &sender),
            ("peer", &peer),
            ("turbo", &turbo),
            ("app-with-whispers", &with),
            ("app-without-whispers", &without),
        ])
    );
}

/// The same across two servers: the subscribers of the server that did not
/// take the whisper get what those of the sender's server get.
#[test]
fn a_whisper_reaches_only_the_subscriptions_that_take_whispers_on_every_server() {
    let cluster = Cluster::new(2);
    let sender = cluster.client(0, "sender", &pubsub());
    let local_turbo = cluster.client(0, "local-turbo", &turbo());
    let peer = cluster.client(1, "peer", &pubsub());
    let turbo = cluster.client(1, "turbo", &turbo());
    let with = cluster.client(1, "app-with-whispers", &app(true));
    let without = cluster.client(1, "app-without-whispers", &app(false));

    sender.whisper("psst");
    cluster.marker();

    assert_eq!(
        expected(&[
            ("sender", &[]),
            ("local-turbo", &[]),
            ("peer", &[WHISPERED]),
            ("turbo", &[]),
            ("app-with-whispers", &[WHISPERED]),
            ("app-without-whispers", &[]),
        ]),
        received(&[
            ("sender", &sender),
            ("local-turbo", &local_turbo),
            ("peer", &peer),
            ("turbo", &turbo),
            ("app-with-whispers", &with),
            ("app-without-whispers", &without),
        ])
    );
}

/// Two `$pubsub` subscribers on different servers whisper to each other.
#[test]
fn pubsub_peers_on_two_servers_whisper_to_each_other() {
    let cluster = Cluster::new(2);
    let a = cluster.client(0, "a", &pubsub());
    let b = cluster.client(1, "b", &pubsub());

    a.whisper("psst");
    b.whisper("psst");
    cluster.marker();

    assert_eq!(expected(&[("a", &[WHISPERED]), ("b", &[WHISPERED])]), received(&[("a", &a), ("b", &b)]));
}

/// Between servers a whisper is the remote command `whisper` with the stream
/// message as its payload, published on the stream's channel (in order with
/// the stream's other messages): a server that does not know the command
/// (Cabby 0.5 handles `disconnect` only) delivers it to nobody, so it never
/// reaches that server's other subscribers as a broadcast.
#[test]
fn a_whisper_travels_between_servers_as_a_command_older_servers_ignore() {
    let cluster = Cluster::new(1);
    let sender = cluster.client(0, "sender", &pubsub());

    sender.whisper("psst");

    let published = cluster.wire.published();
    let [PubSubMessage::RemoteCommand(cmd)] = published.as_slice() else {
        panic!("one remote command, got {published:?}");
    };
    assert_eq!("whisper", cmd.command);
    let payload: Value = serde_json::from_str(&cmd.payload).expect("a JSON payload");
    assert_eq!(
        json!({"stream": STREAM, "data": "\"psst\"", "meta": {"exclude_socket": "sender", "transient": true, "whisper": true}}),
        payload
    );
}

/// A Cabby 0.5 server publishes a whisper as a broadcast to its stream, with
/// `exclude_socket` and `transient` and nothing that tells it from such a
/// broadcast by the application: every subscriber of the stream gets it, the
/// excluded session aside. While such a server is in the cluster its
/// whispers reach every subscriber, on every server.
#[test]
fn a_whisper_published_as_a_broadcast_reaches_every_subscriber() {
    let cluster = Cluster::new(1);
    let turbo = cluster.client(0, "turbo", &turbo());
    let peer = cluster.client(0, "peer", &pubsub());
    let old_form =
        json!({"stream": STREAM, "data": "\"psst\"", "meta": {"exclude_socket": "sender", "transient": true}});

    cluster.wire.deliver(old_form.to_string().into_bytes());
    cluster.marker();

    assert_eq!(
        expected(&[("turbo", &[WHISPERED]), ("peer", &[WHISPERED])]),
        received(&[("turbo", &turbo), ("peer", &peer)])
    );
}

/// With `whisper_compat_0_5` a server publishes a whisper in the form Cabby
/// 0.5 servers deliver: a broadcast to its stream with `exclude_socket` and
/// `transient`, which a 0.5 server hands to every subscriber of the stream
/// but the sender (it ignores the `whisper` key of the metadata, as any key it
/// does not know). That key marks it as a whisper for newer servers, the
/// sender's included, which deliver it once, and only to the subscriptions
/// that take whispers: not to Turbo Streams subscribers.
#[test]
fn with_whisper_compat_0_5_newer_servers_deliver_a_whisper_only_to_subscriptions_that_take_whispers() {
    let compat = Config { whisper_compat_0_5: true, ..Config::new() };
    let cluster = Cluster::with_configs(&[compat, Config::new()]);
    let sender = cluster.client(0, "sender", &pubsub());
    let local_peer = cluster.client(0, "local-peer", &pubsub());
    let local_turbo = cluster.client(0, "local-turbo", &turbo());
    let peer = cluster.client(1, "peer", &pubsub());
    let turbo = cluster.client(1, "turbo", &turbo());
    let with = cluster.client(1, "app-with-whispers", &app(true));
    let without = cluster.client(1, "app-without-whispers", &app(false));

    sender.whisper("psst");
    cluster.marker();

    assert_eq!(
        expected(&[
            ("sender", &[]),
            ("local-peer", &[WHISPERED]),
            ("local-turbo", &[]),
            ("peer", &[WHISPERED]),
            ("turbo", &[]),
            ("app-with-whispers", &[WHISPERED]),
            ("app-without-whispers", &[]),
        ]),
        received(&[
            ("sender", &sender),
            ("local-peer", &local_peer),
            ("local-turbo", &local_turbo),
            ("peer", &peer),
            ("turbo", &turbo),
            ("app-with-whispers", &with),
            ("app-without-whispers", &without),
        ])
    );
    let whisper = lock(&cluster.wire.published).first().cloned().expect("the whisper is published");
    assert_eq!(
        json!({"stream": STREAM, "data": "\"psst\"", "meta": {"exclude_socket": "sender", "transient": true, "whisper": true}}),
        serde_json::from_slice::<Value>(&whisper).expect("JSON"),
        "the whisper is published once, in the form Cabby 0.5 servers deliver, marked"
    );
}

/// A whisper needs the subscription, as the channel's other commands do: on a
/// channel whose subscription was not confirmed it reaches nobody.
#[test]
fn a_whisper_needs_the_subscription() {
    let cluster = Cluster::new(1);
    let peer = cluster.client(0, "peer", &app(true));

    let node = cluster.nodes[0].clone();
    let rec = Arc::new(Rec::default());
    let outsider = Session::new(&node, Arc::new(RecConn(rec.clone())), "/cable", None, "outsider", Vec::new());
    node.authenticated(&outsider, "outsider");
    let identifier = json!({"channel": "AppChannel", "whispers": true, "rejected": true}).to_string();
    let subscribe = Message { command: "subscribe".into(), identifier: identifier.clone(), ..Default::default() };
    node.subscribe(&outsider, &subscribe).expect("subscribe");
    rec.wait_frames(1);
    assert_eq!(vec![format!("reject_subscription:{identifier}")], rec.frames());

    let whisper = Message {
        command: "whisper".into(),
        identifier,
        data: Some(MessageData::Json(json!("psst"))),
        ..Default::default()
    };
    let refused = node.whisper(&outsider, &whisper).expect_err("a whisper without the subscription");
    assert!(refused.0.starts_with("unknown subscription"), "{refused:?}");
    cluster.marker();
    assert_eq!(Vec::<String>::new(), peer.messages_before_marker());
}

/// Pins D-231: `--no_streams_whisper` turns off whispers on both public and
/// signed `$pubsub` subscriptions (they can neither send nor receive whispers)
/// while leaving application-channel whispers on the same stream working.
#[test]
fn deviation_d231_no_streams_whisper_blocks_pubsub_but_keeps_app_whispers() {
    let mut conf = streams::Config::new();
    conf.secret = SECRET.to_owned();
    conf.public = true;
    conf.whisper = true;
    conf.no_whisper = true;
    let mut router = RouterController::new(Arc::new(AppChannel));
    router.route(&conf.pubsub_channel, Arc::new(StreamsController::for_config(&conf))).expect("route");

    let wire = Arc::new(Wire::default());
    let node = Node::new(Config::new(), vec![super::NodeOption::Controller(Arc::new(router))]);
    node.set_broker(Arc::new(Legacy::new(wire.clone())));
    node.start().expect("node start");
    lock(&wire.nodes).push(Arc::downgrade(&node));

    let subscribe = |sid: &str, identifier: String| {
        let rec = Arc::new(Rec::default());
        let session = Session::new(&node, Arc::new(RecConn(rec.clone())), "/cable", None, sid, Vec::new());
        node.authenticated(&session, sid);
        let msg = Message { command: "subscribe".into(), identifier: identifier.clone(), ..Default::default() };
        node.subscribe(&session, &msg).expect("subscribe");
        rec.wait_frames(1);
        assert_eq!(vec![format!("confirm_subscription:{identifier}")], rec.frames());
        (session, rec, identifier)
    };

    let public_id = json!({"channel": "$pubsub", "stream_name": STREAM}).to_string();
    let (pub_sender, pub_rec, pub_id) = subscribe("pub-sender", public_id);
    let (signed_sender, signed_rec, signed_id) = subscribe("signed-sender", pubsub());
    let (app_sender, app_sender_rec, app_id) = subscribe("app-sender", app(true));
    let (_app_peer, app_peer_rec, _) = subscribe("app-peer", app(true));

    for (session, id) in [(&pub_sender, &pub_id), (&signed_sender, &signed_id)] {
        let whisper = Message {
            command: "whisper".into(),
            identifier: id.clone(),
            data: Some(MessageData::Json(json!("blocked"))),
            ..Default::default()
        };
        node.whisper(session, &whisper).expect("disabled pubsub whisper is ignored");
    }
    assert!(wire.published().is_empty(), "disabled pubsub whispers must publish nothing");

    let app_whisper = Message {
        command: "whisper".into(),
        identifier: app_id,
        data: Some(MessageData::Json(json!("psst"))),
        ..Default::default()
    };
    node.whisper(&app_sender, &app_whisper).expect("app channel whisper still works");
    wire.broadcast(&StreamMessage { stream: STREAM.to_owned(), data: "\"marker\"".to_owned(), ..Default::default() });

    for (name, rec, expected) in [
        ("pub", &pub_rec, vec![MARKER.to_owned()]),
        ("signed", &signed_rec, vec![MARKER.to_owned()]),
        ("app-sender", &app_sender_rec, vec![MARKER.to_owned()]),
        ("app-peer", &app_peer_rec, vec![WHISPERED.to_owned(), MARKER.to_owned()]),
    ] {
        rec.wait_frames(1 + expected.len());
        let got: Vec<String> = rec.frames().into_iter().skip(1).collect();
        assert_eq!(expected, got, "{name}");
    }
    node.shutdown(&crate::rpc::Context::default()).expect("shutdown");
}
