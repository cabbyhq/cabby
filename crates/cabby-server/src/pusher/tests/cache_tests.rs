//! D-252: cache channels served on the Pusher WebSocket endpoint.
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, RwLock, Weak, mpsc};
use std::time::{Instant, SystemTime};

use cabby_core::broker::{BrokerError, NoopObserver, SqliteBroker, SqliteOptions};
use cabby_core::common::PresenceInfo;

use super::*;

const MEMBER: &str = r#"{"user_id":"10"}"#;
const REJECTED: &str = r#"{"event":"pusher:error","data":{"message":"rejected","code":4009}}"#;

/// The system clock, moved on by hand.
#[derive(Default)]
struct Ahead(AtomicU64);

impl core_broker::Clock for Ahead {
    fn now(&self) -> SystemTime {
        SystemTime::now() + Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

type Hook = Mutex<Option<Box<dyn FnOnce(&Node) + Send>>>;

/// What a test does at the steps of a subscribe command, in their order, and
/// to the broker below it.
#[derive(Default)]
struct Steps {
    loopback: Loopback,
    /// While the subscription is installed, before its session is in the hub.
    installing: Hook,
    /// The subscription is active; the last event is about to be read.
    reading: Hook,
    /// The last event is read; the subscription is not confirmed yet.
    read: Hook,
    /// While its member joins: the last event is sent.
    joining: Hook,
    /// The broker said which incarnation of the stream it holds; the caller
    /// does not have the answer yet.
    told: Hook,
    /// Reading the last event, or which stream the broker holds, fails.
    unreadable: AtomicBool,
    /// Asking the broker which stream it holds panics.
    panics: AtomicBool,
    /// The stream starts again each time the broker is asked for it.
    restless: AtomicBool,
    /// While it is locked for writing, the broker does not say which stream it
    /// holds; `asking` counts who waits or has waited for it.
    silent: RwLock<()>,
    asking: AtomicUsize,
    /// Broadcasts are kept here on their way to the hub.
    delayed: Mutex<Option<Vec<StreamMessage>>>,
    /// The broker below the steps, and its clock.
    broker: OnceLock<Weak<dyn Broker>>,
    clock: Arc<Ahead>,
}

impl Steps {
    /// Lets the broker drop the idle stream of `channel`: the next event is at
    /// offset 1 again.
    fn drop_stream(&self, channel: &str) {
        let broker = self.broker.get().unwrap().upgrade().unwrap();
        assert_ne!(Ok(Some(0)), broker.stream_incarnation(channel));
        self.clock.0.fetch_add(core_broker::Config::new().history_ttl.unsigned_abs() * 10 + 2, Ordering::SeqCst);
        // Its expiry pass runs every second.
        broker.start().unwrap();
        let start = Instant::now();
        while broker.stream_incarnation(channel) != Ok(Some(0)) {
            assert!(start.elapsed() < IO_DEADLINE, "the stream is dropped");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn at(hook: &Hook, act: impl FnOnce(&Node) + Send + 'static) {
        *hook.lock().unwrap() = Some(Box::new(act));
    }

    fn run(&self, hook: &Hook) {
        let act = hook.lock().unwrap().take();
        if let Some(act) = act {
            act(&self.loopback.node().unwrap());
        }
    }
}

impl Broadcaster for Steps {
    fn broadcast(&self, msg: &StreamMessage) {
        if let Some(delayed) = &mut *self.delayed.lock().unwrap() {
            return delayed.push(msg.clone());
        }
        self.loopback.broadcast(msg);
        if msg.meta.as_ref().is_some_and(|m| m.broadcast_type == common::PRESENCE_TYPE) {
            self.run(&self.joining);
        }
    }

    fn broadcast_command(&self, msg: &RemoteCommandMessage) {
        self.loopback.broadcast_command(msg);
    }

    fn subscribe(&self, _: &str) {
        self.run(&self.installing);
    }

    fn unsubscribe(&self, _: &str) {}
}

/// A broker with the [`Steps`] around the read of the last event.
struct Stepped {
    broker: Arc<dyn Broker>,
    steps: Arc<Steps>,
}

macro_rules! forward {
    ($(fn $name:ident($($arg:ident: $type:ty),*) -> $output:ty;)*) => {
        $(fn $name(&self, $($arg: $type),*) -> $output {
            self.broker.$name($($arg),*)
        })*
    };
}

impl Broker for Stepped {
    forward! {
        fn start() -> Result<(), BrokerError>;
        fn shutdown() -> Result<(), BrokerError>;
        fn announce() -> String;
        fn handle_broadcast(msg: &StreamMessage) -> Result<(), BrokerError>;
        fn handle_command(msg: &RemoteCommandMessage) -> Result<(), BrokerError>;
        fn subscribe(stream: &str) -> String;
        fn unsubscribe(stream: &str) -> String;
        fn history_from(stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError>;
        fn history_since(stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError>;
        fn commit_session(sid: &str, session: &dyn core_broker::Cacheable) -> Result<(), BrokerError>;
        fn restore_session(sid: &str) -> Result<Option<Vec<u8>>, BrokerError>;
        fn take_session(sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError>;
        fn touch_session(sid: &str) -> Result<(), BrokerError>;
        fn delete_session(sid: &str) -> Result<(), BrokerError>;
        fn supports_presence() -> bool;
        fn presence_add(stream: &str, sid: &str, pid: &str, info: Value) -> Result<Option<PresenceEvent>, BrokerError>;
        fn presence_replace(stream: &str, sid: &str, pid: &str, info: Value) -> Result<Option<PresenceEvent>, BrokerError>;
        fn presence_remove(stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError>;
        fn presence_info(stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError>;
        fn touch_presence(sid: &str) -> Result<(), BrokerError>;
        fn peak(stream: &str) -> Result<Option<StreamMessage>, BrokerError>;
    }

    fn latest_message(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        if self.steps.unreadable.load(Ordering::SeqCst) {
            return Err(BrokerError { message: "the broker is away".into() });
        }
        self.steps.run(&self.steps.reading);
        let latest = self.broker.latest_message(stream);
        self.steps.run(&self.steps.read);
        latest
    }

    fn stream_incarnation(&self, stream: &str) -> Result<Option<i128>, BrokerError> {
        if self.steps.unreadable.load(Ordering::SeqCst) {
            return Err(BrokerError { message: "the broker is away".into() });
        }
        let asked = self.steps.asking.fetch_add(1, Ordering::SeqCst);
        drop(self.steps.silent.read());
        assert!(!self.steps.panics.load(Ordering::SeqCst), "the broker panics");
        if self.steps.restless.load(Ordering::SeqCst) {
            return Ok(Some(asked as i128 + 1));
        }
        let incarnation = self.broker.stream_incarnation(stream);
        self.steps.run(&self.steps.told);
        incarnation
    }
}

/// The endpoint with cache channels on, over a memory broker with the steps
/// `steps`.
fn app_on(configure: impl FnOnce(&mut Config), steps: Arc<Steps>) -> App {
    app_over(configure, steps, |steps, presenter| {
        let clock = steps.clock.clone();
        Arc::new(core_broker::Memory::new(Some(steps), Some(presenter), &core_broker::Config::new(), clock))
    })
}

/// [`app_on`] over the broker that `broker` makes.
fn app_over(
    configure: impl FnOnce(&mut Config),
    steps: Arc<Steps>,
    broker: impl FnOnce(Arc<Steps>, Arc<dyn core_broker::Presenter>) -> Arc<dyn Broker>,
) -> App {
    let configure = |conf: &mut Config| {
        conf.cache_channels = true;
        configure(conf);
    };
    app_with_broker(&ws::Config::new(), None, crate::node::Config::new(), 15, configure, |node| {
        steps.loopback.add(node);
        let broker = broker(steps.clone(), node.weak_presenter());
        steps.broker.set(Arc::downgrade(&broker)).ok();
        Arc::new(Stepped { broker, steps })
    })
}

pub(super) fn app(configure: impl FnOnce(&mut Config)) -> App {
    app_on(configure, Arc::default())
}

pub(super) fn miss(channel: &str) -> String {
    format!(r#"{{"event":"pusher:cache_miss","channel":"{channel}"}}"#)
}

fn event(channel: &str, name: &str) -> String {
    format!(r#"{{"event":"{name}","data":"{{}}","channel":"{channel}"}}"#)
}

fn member_of(channel: &str) -> Option<&'static str> {
    channel.starts_with("presence-").then_some(MEMBER)
}

/// Subscribes, and returns the frame after the confirmation.
fn answer(app: &App, ws: &mut Client, sid: &str, channel: &str) -> String {
    let confirmed = app.subscribe(ws, sid, channel, member_of(channel));
    assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{channel}: {confirmed}");
    if channel.starts_with("presence-") {
        assert!(confirmed.contains(r#"\"ids\":[\"10\"]"#), "{channel}: {confirmed}");
    }
    recv(ws)
}

fn wait_for(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < IO_DEADLINE, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Waits until `n` live messages of the only session are held.
fn wait_held(node: &Node, n: usize) {
    let session = node.hub().sessions().pop().unwrap();
    wait_for("the live messages reach the session", || session.held_live() >= n);
}

/// Subscribes `ws` to `channels`, each with the replay of its second event,
/// "last". Returns their first ones, "late" with 300 bytes of data, to be delivered.
fn replayed_with_late_events(
    app: &App,
    steps: &Steps,
    (ws, sid): (&mut Client, &str),
    channels: &[&str],
) -> Vec<StreamMessage> {
    let late = channels.iter().map(|channel| {
        *steps.delayed.lock().unwrap() = Some(Vec::new());
        let data = broadcast_data("late", &"x".repeat(300));
        app.node
            .handle_stream_message(StreamMessage { stream: (*channel).into(), data, ..Default::default() })
            .unwrap();
        app.trigger(channel, "last");
        assert_eq!(event(channel, "last"), answer(app, ws, sid, channel));
        steps.delayed.lock().unwrap().take().unwrap().swap_remove(0)
    });
    late.collect()
}

/// The event `name` as the REST API publishes it.
fn publish_to(node: &Node, channel: &str, name: &str) {
    let msg = StreamMessage { stream: channel.into(), data: broadcast_data(name, "{}"), ..Default::default() };
    node.handle_stream_message(msg).unwrap();
}

/// D-252: every kind of cache channel answers a new subscriber, after the
/// confirmation, with the last event only, or with `pusher:cache_miss`.
#[test]
fn deviation_d252_subscribers_get_the_last_event_or_a_miss() {
    let app = app(|_| {});
    for prefix in CACHE_CHANNEL_PREFIXES {
        let channel = format!("{prefix}orders");
        let (mut a, aid) = app.connect();
        assert_eq!(miss(&channel), answer(&app, &mut a, &aid, &channel));
        for name in ["first", "second"] {
            app.trigger(&channel, name);
            assert_eq!(event(&channel, name), recv(&mut a), "live");
        }

        let (mut b, bid) = app.connect();
        assert_eq!(event(&channel, "second"), answer(&app, &mut b, &bid, &channel));
        // Nothing else was sent, and live events go on.
        app.trigger(&channel, "third");
        assert_eq!(event(&channel, "third"), recv(&mut b));
        assert_eq!(event(&channel, "third"), recv(&mut a));
    }
}

/// D-252: as in pusher-js, `cache-private-` and `cache-presence-` names are
/// public cache channels: no signature, no members.
#[test]
fn deviation_d252_cache_private_names_are_public() {
    let app = app(|_| {});
    let (mut ws, _) = app.connect();
    for channel in ["cache-private-x", "cache-presence-x"] {
        send(&mut ws, &json!({"event": "pusher:subscribe", "data": {"channel": channel}}).to_string());
        assert_eq!(
            format!(r#"{{"event":"pusher_internal:subscription_succeeded","data":"{{}}","channel":"{channel}"}}"#),
            recv(&mut ws)
        );
        assert_eq!(miss(channel), recv(&mut ws));
    }
}

/// D-252: private and presence cache channels need the signature of their
/// uncached kind; without it nothing of the channel is sent.
#[test]
fn deviation_d252_cache_channels_check_signatures() {
    let app = app(|_| {});
    for channel in ["private-cache-x", "private-encrypted-cache-x", "presence-cache-x"] {
        app.trigger(channel, "secret");
        let (mut ws, sid) = app.connect();
        let verifier = Verifier::new(&app.conf.app_key, &app.conf.secret);
        let signed = |text: String| format!("{}:{}", app.conf.app_key, verifier.sign(&text));
        for (auth, data) in [
            (None, member_of(channel)),
            (Some("bad".to_owned()), member_of(channel)),
            (Some(signed(format!("1.1:{channel}"))), None),
            (Some(signed(format!("{sid}:other"))), None),
            // For a presence channel, a signature that leaves out the member;
            // for the others, one over a member they do not have.
            match member_of(channel) {
                Some(member) => (Some(signed(format!("{sid}:{channel}"))), Some(member)),
                None => (Some(signed(format!("{sid}:{channel}:{MEMBER}"))), Some(MEMBER)),
            },
        ] {
            let mut subscribe = json!({"channel": channel});
            if let Some(auth) = &auth {
                subscribe["auth"] = json!(auth);
            }
            if let Some(data) = data {
                subscribe["channel_data"] = json!(data);
            }
            send(&mut ws, &json!({"event": "pusher:subscribe", "data": subscribe}).to_string());
            assert_eq!(REJECTED, recv(&mut ws), "{channel} {auth:?} {data:?}");
        }
        // Nothing followed, and the socket can still subscribe.
        assert_eq!(event(channel, "secret"), answer(&app, &mut ws, &sid, channel));
    }
}

/// D-252: the public channel prefix (D-168) covers public cache channels only.
#[test]
fn deviation_d252_the_public_channel_prefix_covers_cache_channels() {
    let app = app(|conf| conf.public_channel_prefix = "cache-public-".into());
    app.trigger("cache-orders", "hidden");
    let (mut ws, sid) = app.connect();
    assert_eq!(REJECTED, app.subscribe(&mut ws, &sid, "cache-orders", None));
    for channel in ["cache-public-orders", "private-cache-orders", "presence-cache-room"] {
        assert_eq!(miss(channel), answer(&app, &mut ws, &sid, channel));
    }
}

/// D-252: an event older than `history_ttl` is not replayed.
#[test]
fn deviation_d252_an_expired_event_is_a_miss() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    let ttl = core_broker::Config::new().history_ttl.unsigned_abs();
    app.trigger("cache-x", "old");
    let (mut ws, sid) = app.connect();
    assert_eq!(event("cache-x", "old"), answer(&app, &mut ws, &sid, "cache-x"));
    steps.clock.0.store(ttl + 2, Ordering::SeqCst);
    let (mut ws, sid) = app.connect();
    assert_eq!(miss("cache-x"), answer(&app, &mut ws, &sid, "cache-x"));
}

/// D-252: what is replayed is the last message of the history when that is
/// an event: client events are not kept, and a broadcast in another form
/// leaves no event to replay.
#[test]
fn deviation_d252_client_events_and_other_broadcasts_are_not_replayed() {
    let app = app(|_| {});
    let channel = "private-cache-x";
    let (mut a, aid) = app.connect();
    let (mut b, bid) = app.connect();
    assert_eq!(miss(channel), answer(&app, &mut a, &aid, channel));
    assert_eq!(miss(channel), answer(&app, &mut b, &bid, channel));
    app.trigger(channel, "kept");
    assert_eq!(event(channel, "kept"), recv(&mut b));
    send(&mut a, &json!({"event": "client-typing", "channel": channel, "data": "x"}).to_string());
    assert!(recv(&mut b).contains("client-typing"));
    let (mut c, cid) = app.connect();
    assert_eq!(event(channel, "kept"), answer(&app, &mut c, &cid, channel));

    let other = StreamMessage { stream: channel.into(), data: r#"{"body":"hi"}"#.into(), ..Default::default() };
    app.node.handle_stream_message(other).unwrap();
    let (mut d, did) = app.connect();
    assert_eq!(miss(channel), answer(&app, &mut d, &did, channel));
}

/// D-252: `socket_id` keeps an event from that socket when it is published.
/// The last event is the channel's state: a later subscription of the same
/// socket gets it.
#[test]
fn deviation_d252_an_excluded_socket_gets_the_event_when_it_subscribes_again() {
    let app = app(|_| {});
    let (mut ws, sid) = app.connect();
    assert_eq!(miss("cache-x"), answer(&app, &mut ws, &sid, "cache-x"));
    let body = json!({"name": "mine", "channel": "cache-x", "data": "{}", "socket_id": sid}).to_string();
    let target = signed_target(&app.conf, "POST", "/apps/my-test-id/events", Some(body.as_bytes()));
    assert_eq!(200, app.api("POST", &target, body.as_bytes()).0);
    app.trigger("cache-x", "marker");
    assert_eq!(event("cache-x", "marker"), recv(&mut ws), "not sent live");

    assert_eq!(200, app.api("POST", &target, body.as_bytes()).0);
    send(&mut ws, r#"{"event":"pusher:unsubscribe","data":{"channel":"cache-x"}}"#);
    assert_eq!(event("cache-x", "mine"), answer(&app, &mut ws, &sid, "cache-x"));
}

/// D-252: a second subscribe to a channel the socket has is ignored, as for
/// other channels: the last event is not sent again.
#[test]
fn deviation_d252_a_duplicate_subscribe_replays_nothing() {
    let app = app(|_| {});
    app.trigger("cache-x", "e");
    let (mut ws, sid) = app.connect();
    assert_eq!(event("cache-x", "e"), answer(&app, &mut ws, &sid, "cache-x"));
    app.send_subscribe(&mut ws, &sid, "cache-x", None);
    app.trigger("cache-x", "marker");
    assert_eq!(event("cache-x", "marker"), recv(&mut ws));
}

/// D-252: an event published while the subscription is installed is not
/// missed: the last event is read afterwards.
#[test]
fn deviation_d252_an_event_published_while_subscribing_is_not_missed() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    app.trigger("cache-x", "old");
    Steps::at(&steps.installing, |node| publish_to(node, "cache-x", "new"));
    let (mut ws, sid) = app.connect();
    assert_eq!(event("cache-x", "new"), answer(&app, &mut ws, &sid, "cache-x"));
}

/// D-252: events published once the subscription is active and before the
/// last event is read are covered by it, though they were delivered live: only
/// the newest is sent, after the confirmation.
#[test]
fn deviation_d252_live_events_up_to_the_last_one_are_not_sent_again() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    Steps::at(&steps.reading, |node| {
        for name in ["one", "two"] {
            publish_to(node, "cache-x", name);
        }
        wait_held(node, 2);
    });
    let (mut ws, sid) = app.connect();
    assert_eq!(event("cache-x", "two"), answer(&app, &mut ws, &sid, "cache-x"));
    app.trigger("cache-x", "three");
    assert_eq!(event("cache-x", "three"), recv(&mut ws));
}

/// D-252: every event published after the last event was read, and so every
/// one published once the client has the confirmation, is delivered after it,
/// in order: none is taken for one the replay covers.
#[test]
fn deviation_d252_events_after_the_read_are_all_delivered() {
    for channel in CACHE_CHANNEL_PREFIXES.map(|prefix| format!("{prefix}x")) {
        for cached in [true, false] {
            let steps = Arc::<Steps>::default();
            let app = app_on(|_| {}, steps.clone());
            if cached {
                app.trigger(&channel, "last");
            }
            let on = channel.clone();
            Steps::at(&steps.read, move |node| {
                for name in ["one", "two"] {
                    publish_to(node, &on, name);
                }
                wait_held(node, 2);
            });
            let on = channel.clone();
            let presence = channel.starts_with("presence-");
            let (published, joined) = mpsc::channel();
            Steps::at(&steps.joining, move |node| {
                publish_to(node, &on, "three");
                published.send(()).unwrap();
            });

            let (mut ws, sid) = app.connect();
            let confirmed = app.subscribe(&mut ws, &sid, &channel, member_of(&channel));
            assert!(confirmed.contains("pusher_internal:subscription_succeeded"), "{confirmed}");
            // The member joins after the confirmation: "four" comes after "three".
            if presence {
                joined.recv_timeout(IO_DEADLINE).expect("the member joins");
            }
            for name in ["four", "five"] {
                app.trigger(&channel, name);
            }
            let first = if cached { event(&channel, "last") } else { miss(&channel) };
            assert_eq!(first, recv(&mut ws));
            for name in ["one", "two", "three", "four", "five"] {
                if name != "three" || presence {
                    assert_eq!(event(&channel, name), recv(&mut ws), "{channel}, cached: {cached}");
                }
            }
        }
    }
}

/// D-252: live events the replay covers that reach the hub only after it was
/// sent (queued, or late from pub/sub) are not delivered after it, in
/// whichever order they come; newer ones and those of a new epoch are. The
/// next subscription of the socket has its own replay.
#[test]
fn deviation_d252_late_live_events_do_not_follow_the_replay() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    let channel = "cache-x";
    *steps.delayed.lock().unwrap() = Some(Vec::new());
    for name in ["one", "two", "three"] {
        app.trigger(channel, name);
    }
    let late = steps.delayed.lock().unwrap().take().unwrap();
    assert_eq!([1, 2, 3], *late.iter().map(|msg| msg.offset).collect::<Vec<_>>());

    let (mut ws, sid) = app.connect();
    assert_eq!(event(channel, "three"), answer(&app, &mut ws, &sid, channel));
    let deliver_late = || {
        for i in [1, 2, 0] {
            app.node.broadcast(&late[i]);
        }
    };
    deliver_late();
    app.trigger(channel, "four");
    assert_eq!(event(channel, "four"), recv(&mut ws));
    deliver_late();
    app.node.broadcast(&StreamMessage {
        epoch: "new".into(),
        data: broadcast_data("restarted", "{}"),
        ..late[0].clone()
    });
    assert_eq!(event(channel, "restarted"), recv(&mut ws), "offset 1 of another epoch");

    send(&mut ws, r#"{"event":"pusher:unsubscribe","data":{"channel":"cache-x"}}"#);
    assert_eq!(event(channel, "four"), answer(&app, &mut ws, &sid, channel));
    deliver_late();
    app.trigger(channel, "five");
    assert_eq!(event(channel, "five"), recv(&mut ws));
}

/// D-252: the memory and SQLite brokers drop an idle stream, and the next
/// event starts it again at offset 1 in the same epoch. A subscriber that
/// stayed gets every event of the new stream, though the replay it got was at
/// a higher offset.
#[test]
fn deviation_d252_a_subscriber_gets_every_event_of_a_stream_that_started_again() {
    let channel = "cache-x";
    let dir = std::env::temp_dir().join(format!("cabby-cache-channels-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for sqlite in [false, true] {
        let steps = Arc::<Steps>::default();
        let app = if sqlite {
            app_over(
                |_| {},
                steps.clone(),
                |steps, presenter| {
                    let (config, options) = (core_broker::Config::new(), SqliteOptions::new(dir.join("broker.db")));
                    let clock = steps.clock.clone();
                    let observer = Arc::new(NoopObserver);
                    Arc::new(
                        SqliteBroker::open(Some(steps), Some(presenter), &config, &options, clock, observer).unwrap(),
                    )
                },
            )
        } else {
            app_on(|_| {}, steps.clone())
        };
        for name in ["one", "two", "three"] {
            app.trigger(channel, name);
        }
        let (mut ws, sid) = app.connect();
        assert_eq!(event(channel, "three"), answer(&app, &mut ws, &sid, channel));
        let epoch = || app.node.broker().peak(channel).unwrap().unwrap().epoch;
        let before = epoch();
        for round in ["a", "b"] {
            steps.drop_stream(channel);
            for n in 1..=4 {
                app.trigger(channel, &format!("{round}{n}"));
            }
            for n in 1..=4 {
                assert_eq!(event(channel, &format!("{round}{n}")), recv(&mut ws), "SQLite: {sqlite}");
            }
        }
        assert_eq!(before, epoch(), "the same epoch");
        app.node.broker().shutdown().unwrap();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// What [`Steps`] runs to start the stream `cache-x` again with `events`.
fn restart(steps: &Arc<Steps>, events: &'static [&'static str]) -> impl FnOnce(&Node) + Send + 'static {
    let steps = Arc::downgrade(steps);
    move |node| {
        steps.upgrade().unwrap().drop_stream("cache-x");
        for event in events {
            publish_to(node, "cache-x", event);
        }
        wait_held(node, events.len());
    }
}

/// D-252: a stream that starts again while its last event is read, before or
/// after the read itself: the subscriber gets the last event of the new
/// stream, and neither the earlier ones after it nor any event twice.
#[test]
fn deviation_d252_a_stream_that_starts_again_during_the_read_is_read_again() {
    let channel = "cache-x";
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    app.trigger(channel, "old");
    for (step, last) in [(&steps.told, "second"), (&steps.read, "fourth")] {
        let events: &[&str] = if last == "second" { &["first", "second"] } else { &["third", "fourth"] };
        Steps::at(step, restart(&steps, events));
        let (mut ws, sid) = app.connect();
        assert_eq!(event(channel, last), answer(&app, &mut ws, &sid, channel));
        app.trigger(channel, "after");
        assert_eq!(event(channel, "after"), recv(&mut ws), "after {last}");
        app.node.hub().sessions().pop().unwrap().disconnect("done", 1000);
        wait_for("the session leaves", || app.node.hub().sessions().is_empty());
    }
}

/// D-252: events of the earlier stream that were held when the stream started
/// again are older than the last event of the new one, though their offsets
/// are higher: they do not follow it.
#[test]
fn deviation_d252_held_events_of_the_earlier_stream_do_not_follow_the_replay() {
    let channel = "cache-x";
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    app.trigger(channel, "old-first");
    let again = Arc::downgrade(&steps);
    Steps::at(&steps.told, move |node| {
        publish_to(node, channel, "old-last");
        wait_held(node, 1);
        again.upgrade().unwrap().drop_stream(channel);
        publish_to(node, channel, "new-last");
        wait_held(node, 2);
    });
    // Published once the second read is done: it follows the replay.
    let then = Arc::downgrade(&steps);
    Steps::at(&steps.read, move |_| {
        Steps::at(&then.upgrade().unwrap().read, |node| {
            publish_to(node, "cache-x", "after");
            wait_held(node, 3);
        });
    });
    let (mut ws, sid) = app.connect();
    assert_eq!(event(channel, "new-last"), answer(&app, &mut ws, &sid, channel));
    assert_eq!(event(channel, "after"), recv(&mut ws));
    app.trigger(channel, "live");
    assert_eq!(event(channel, "live"), recv(&mut ws));
}

/// D-252: a stream that starts again during every read counts as one that
/// cannot be read: a miss, then every live event.
#[test]
fn deviation_d252_a_stream_that_never_stays_is_a_miss() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    app.trigger("cache-x", "old");
    steps.restless.store(true, Ordering::SeqCst);
    Steps::at(&steps.reading, |node| {
        publish_to(node, "cache-x", "live");
        wait_held(node, 1);
    });
    let (mut ws, sid) = app.connect();
    assert_eq!(miss("cache-x"), answer(&app, &mut ws, &sid, "cache-x"));
    assert_eq!(event("cache-x", "live"), recv(&mut ws));
    assert_eq!(4, steps.asking.load(Ordering::SeqCst), "the reads are bounded");
}

/// D-252: a stream that starts again right after the read, or while the
/// broker is asked about a late event, loses no event either; the late one is
/// not delivered when the broker still had its stream.
#[test]
fn deviation_d252_a_stream_that_starts_again_meanwhile_loses_no_event() {
    let channel = "cache-x";
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    *steps.delayed.lock().unwrap() = Some(Vec::new());
    for name in ["one", "two"] {
        app.trigger(channel, name);
    }
    let late = steps.delayed.lock().unwrap().take().unwrap();

    let (first, then) = (restart(&steps, &["first"]), Arc::downgrade(&steps));
    // Once the broker has confirmed the stream of the event it read.
    Steps::at(&steps.read, move |_| Steps::at(&then.upgrade().unwrap().told, first));
    let (mut ws, sid) = app.connect();
    assert_eq!(event(channel, "two"), answer(&app, &mut ws, &sid, channel));
    assert_eq!(event(channel, "first"), recv(&mut ws), "after the read");

    app.trigger(channel, "second");
    assert_eq!(event(channel, "second"), recv(&mut ws));
    send(&mut ws, r#"{"event":"pusher:unsubscribe","data":{"channel":"cache-x"}}"#);
    assert_eq!(event(channel, "second"), answer(&app, &mut ws, &sid, channel));
    let again = restart(&steps, &["again"]);
    Steps::at(&steps.told, move |node| {
        // Beside the late event.
        again(node);
        wait_held(node, 2);
    });
    app.node.broadcast(&late[0]);
    assert_eq!(event(channel, "again"), recv(&mut ws), "during the check");
    app.trigger(channel, "last");
    assert_eq!(event(channel, "last"), recv(&mut ws));
}

/// D-252: what is held while the broker is asked counts toward the session's
/// pending size limit, for all its channels together.
#[test]
fn deviation_d252_held_events_of_every_channel_share_the_pending_limit() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    let (mut ws, sid) = app.connect();
    let late = replayed_with_late_events(&app, &steps, (&mut ws, &sid), &["cache-a", "cache-b"]);
    let session = app.node.hub().sessions().pop().unwrap();
    // Each is over 300 bytes: one leaves room, two do not.
    session.set_max_pending_size(500);
    let silent = steps.silent.write().unwrap();
    for (n, msg) in late.iter().enumerate() {
        app.node.broadcast(msg);
        wait_held(&app.node, n + 1);
    }
    assert!(!session.is_closed());
    app.node.broadcast(&late[0]);
    wait_for("the session is disconnected as too slow", || session.is_closed());
    wait_for("what was held is dropped", || session.held_live() == 0);
    assert_eq!(1, app.counter(crate::node::METRICS_DISCONNECTED_SLOW_CLIENTS));
    drop(silent);
}

/// D-252: a session that is disconnected drops what it holds at once, though
/// the broker has not answered yet.
#[test]
fn deviation_d252_a_disconnected_session_holds_nothing() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    let (mut ws, sid) = app.connect();
    let late = replayed_with_late_events(&app, &steps, (&mut ws, &sid), &["cache-a"]);
    let session = app.node.hub().sessions().pop().unwrap();
    let silent = steps.silent.write().unwrap();
    let asked = steps.asking.load(Ordering::SeqCst);
    app.node.broadcast(&late[0]);
    wait_for("the broker is asked", || steps.asking.load(Ordering::SeqCst) > asked);
    assert_eq!(1, session.held_live());
    session.disconnect("done", 1000);
    assert_eq!(0, session.held_live());
    drop(silent);
}

/// D-252: a broker that panics when it is asked could not be asked: what was
/// held is delivered, and the subscription goes on.
#[test]
fn deviation_d252_a_broker_that_panics_ends_the_hold() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    let (mut ws, sid) = app.connect();
    let late = replayed_with_late_events(&app, &steps, (&mut ws, &sid), &["cache-a"]);
    steps.panics.store(true, Ordering::SeqCst);
    let asked = steps.asking.load(Ordering::SeqCst);
    for _ in 0..2 {
        // The second one finds no mark: the broker is not asked again.
        app.node.broadcast(&late[0]);
        assert!(recv(&mut ws).contains(r#""event":"late""#));
    }
    app.trigger("cache-a", "next");
    assert_eq!(event("cache-a", "next"), recv(&mut ws));
    assert_eq!(asked + 1, steps.asking.load(Ordering::SeqCst));
}

/// D-252: when the broker cannot tell whether the stream started again, a
/// live event at an offset the replay covers is delivered, and those after it.
#[test]
fn deviation_d252_an_event_that_cannot_be_checked_is_delivered() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    for name in ["one", "two"] {
        app.trigger("cache-x", name);
    }
    let (mut ws, sid) = app.connect();
    assert_eq!(event("cache-x", "two"), answer(&app, &mut ws, &sid, "cache-x"));
    steps.unreadable.store(true, Ordering::SeqCst);
    let maybe =
        StreamMessage { data: broadcast_data("maybe", "{}"), ..app.node.broker().peak("cache-x").unwrap().unwrap() };
    app.node.broadcast(&StreamMessage { stream: "cache-x".into(), offset: 1, ..maybe });
    app.trigger("cache-x", "three");
    for name in ["maybe", "three"] {
        assert_eq!(event("cache-x", name), recv(&mut ws));
    }
}

/// D-252: held events that no replay covers follow the miss: here a later
/// broadcast that is not an event leaves nothing to replay.
#[test]
fn deviation_d252_held_events_follow_a_miss() {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    Steps::at(&steps.reading, |node| {
        publish_to(node, "cache-x", "one");
        wait_held(node, 1);
        let other = StreamMessage { stream: "cache-x".into(), data: "{}".into(), ..Default::default() };
        node.handle_stream_message(other).unwrap();
    });
    let (mut ws, sid) = app.connect();
    assert_eq!(miss("cache-x"), answer(&app, &mut ws, &sid, "cache-x"));
    assert_eq!(event("cache-x", "one"), recv(&mut ws));
}

/// D-252: with independent per-node histories (memory, SQLite), a held event
/// from another server's epoch is preserved after the local replay.
#[test]
fn deviation_d252_local_replay_keeps_held_event_from_another_epoch() {
    let channel = "cache-x";
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    app.trigger(channel, "local-older");

    // Inject during the pre-read `stream_incarnation` call so the remote event
    // is already held before `Latest::read` snapshots `held()`.
    Steps::at(&steps.told, |node| {
        let remote = StreamMessage {
            stream: channel.into(),
            data: broadcast_data("remote-newer", "{}"),
            epoch: "remote-epoch".into(),
            offset: 1,
            ..Default::default()
        };
        node.broadcast(&remote);
        wait_held(node, 1);
    });

    let (mut ws, sid) = app.connect();
    assert_eq!(event(channel, "local-older"), answer(&app, &mut ws, &sid, channel));
    assert_eq!(event(channel, "remote-newer"), recv(&mut ws));
}

/// D-252: if the session closes while the cache read runs (e.g. its live hold
/// overflows), the subscription confirmation is not queued behind the close.
#[test]
fn deviation_d252_no_confirmation_is_queued_after_close_during_cache_read() {
    use crate::node::test_support::{Gate, OpenOnDrop, Stalled};

    let channel = "cache-x";
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    app.trigger(channel, "last");

    let gate = Arc::<Gate>::default();
    let open = OpenOnDrop(vec![gate.clone()]);
    let opts = vec![SessionOption::Encoder(Arc::new(Encoder::new())), SessionOption::MaxPendingSize(200)];
    let session = Session::new(&app.node, Stalled::new(gate), "", None, "sock-1", opts);
    app.node.authenticated(&session, r#"{"sid":"sock-1"}"#);
    session.mark_pusher();
    // Pre-stall the writer on the gate so neither disconnect frame can dequeue before we inspect the queue.
    session.send_frame(SentFrame::text(b"{}".to_vec()));
    wait_for("the writer dequeues the stall frame", || session.queued_writes() == 0);

    let session_in_hook = Arc::clone(&session);
    Steps::at(&steps.reading, move |node| {
        let big = StreamMessage {
            stream: channel.into(),
            data: broadcast_data("overflow", &format!(r#"{{"pad":"{}"}}"#, "x".repeat(250))),
            epoch: "remote-epoch".into(),
            offset: 1,
            ..Default::default()
        };
        // First message brings held bytes over the 200-byte limit; second overflows it.
        for offset in 1..=2 {
            node.broadcast(&StreamMessage { offset, ..big.clone() });
        }
        wait_for("the session closes and queues both disconnect frames", || {
            session_in_hook.is_closed() && session_in_hook.queued_writes() == 2
        });
    });

    let msg = Message { command: "subscribe".into(), identifier: channel_to_identifier(channel), ..Default::default() };
    app.node.subscribe(&session, &msg).unwrap();
    // Writer is still stalled: only the disconnect error and Close frame may be queued.
    assert_eq!(2, session.queued_writes());
    assert_eq!(0, session.held_live());
    drop(open);
    wait_for("the write queue drains to close", || session.queued_writes() == 0);
    assert_eq!(1, app.counter(crate::node::METRICS_DISCONNECTED_SLOW_CLIENTS));
}

/// An endpoint whose broker panics after its next read of a last event, of
/// `channel`, during which "live" is published.
pub(super) fn panicking_app(channel: &'static str) -> App {
    let steps = Arc::<Steps>::default();
    let app = app_on(|_| {}, steps.clone());
    app.trigger(channel, "last");
    let panics = Arc::downgrade(&steps);
    Steps::at(&steps.read, move |node| {
        publish_to(node, channel, "live");
        wait_held(node, 1);
        panics.upgrade().unwrap().panics.store(true, Ordering::SeqCst);
    });
    app
}

/// An endpoint whose broker fails to read a last event until the flag is unset.
pub(super) fn unreadable_app() -> (App, impl Fn()) {
    let steps = Arc::<Steps>::default();
    steps.unreadable.store(true, Ordering::SeqCst);
    (app_on(|_| {}, steps.clone()), move || steps.unreadable.store(false, Ordering::SeqCst))
}

#[test]
fn deviation_d251_d252_signed_in_user_joins_presence_cache_without_channel_data() {
    let app = app(|_| {});
    app.trigger("presence-cache-room", "last");

    let (mut ws, sid) = app.signed_in(r#"{"id":"42","user_info":{"name":"Ada"}}"#);

    let confirmed: Value = serde_json::from_str(&app.subscribe(&mut ws, &sid, "presence-cache-room", None)).unwrap();
    assert_eq!("pusher_internal:subscription_succeeded", confirmed["event"]);
    assert_eq!("presence-cache-room", confirmed["channel"]);
    let presence: Value = serde_json::from_str(confirmed["data"].as_str().unwrap()).unwrap();
    assert_eq!(json!(["42"]), presence["presence"]["ids"]);
    assert_eq!(json!({"name": "Ada"}), presence["presence"]["hash"]["42"]);
    assert_eq!(event("presence-cache-room", "last"), recv(&mut ws));

    let empty_confirmed: Value =
        serde_json::from_str(&app.subscribe(&mut ws, &sid, "presence-cache-empty", None)).unwrap();
    assert_eq!("pusher_internal:subscription_succeeded", empty_confirmed["event"]);
    let empty_presence: Value = serde_json::from_str(empty_confirmed["data"].as_str().unwrap()).unwrap();
    assert_eq!(json!(["42"]), empty_presence["presence"]["ids"]);
    assert_eq!(miss("presence-cache-empty"), recv(&mut ws));
}
