//! Doubles shared by the node's pub/sub tests (D-105, D-106): a controller
//! that streams from the channel identifier, a recording connection, and a
//! pub/sub subscriber whose subscriptions become active when the test says so.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use cabby_core::broker::{Broadcaster, Broker, Config as BrokerConfig, Legacy, Memory, SystemClock as BrokerClock};
use cabby_core::common::{
    CommandResult, ConnectResult, Controller, ControllerError, HistoryRequest, Message, Outcome, RemoteCommandMessage,
    SessionEnv, Status, StreamMessage,
};
use cabby_core::pubsub::{Activations, Handler};

use super::{
    Config, Connection, ConnectionError, DisconnectReason, METRICS_DISCONNECTS, METRICS_REJECTED_CLIENTS, Node,
    NodeOption, Session, SessionOption,
};
use crate::metrics::Metrics;

/// How long a test waits for something it requires.
const DEADLINE: Duration = Duration::from_secs(5);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Waits (yielding) until `cond` holds; panics after [`DEADLINE`].
pub(crate) fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + DEADLINE;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting: {what}");
        std::thread::yield_now();
    }
}

/// Subscribing to the identifier `<stream>` streams from `<stream>` and
/// transmits the confirmation; Disconnect calls are counted.
#[derive(Default)]
struct StreamController {
    disconnects: AtomicUsize,
}

impl Controller for StreamController {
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
        let confirm = serde_json::json!({"type": "confirm_subscription", "identifier": channel}).to_string();
        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                streams: vec![channel.to_owned()],
                transmissions: vec![confirm],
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
        self.disconnects.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// A connection recording what the session writes.
#[derive(Default)]
pub(super) struct Rec {
    frames: Mutex<Vec<serde_json::Value>>,
    written: Condvar,
}

impl Rec {
    /// What was written, pings left out: `confirm_subscription:<id>`,
    /// `confirm_history:<id>`, `message:<message>@<offset>` (`@<offset>` only
    /// with an offset), other frames as JSON.
    pub fn frames(&self) -> Vec<String> {
        lock(&self.frames)
            .iter()
            .filter(|v| v["type"] != "ping")
            .map(|v| match (v["type"].as_str(), v.get("message")) {
                (Some(kind), None) => format!("{kind}:{}", v["identifier"].as_str().unwrap_or_default()),
                (None, Some(m)) => {
                    let text = m.as_str().map_or_else(|| m.to_string(), str::to_owned);
                    match v["offset"].as_u64() {
                        Some(offset) => format!("message:{text}@{offset}"),
                        None => format!("message:{text}"),
                    }
                }
                _ => v.to_string(),
            })
            .collect()
    }

    /// The messages written (`message:` frames).
    pub fn messages(&self) -> Vec<String> {
        self.frames().into_iter().filter(|f| f.starts_with("message:")).collect()
    }

    /// Waits until at least `n` frames (pings left out) were written.
    pub fn wait_frames(&self, n: usize) {
        let deadline = Instant::now() + DEADLINE;
        while self.frames().len() < n {
            let now = Instant::now();
            assert!(now < deadline, "timed out waiting for {n} frames, got {:?}", self.frames());
            let g = lock(&self.frames);
            let _ = self.written.wait_timeout(g, deadline - now).unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// A connection whose writes go to the [`Rec`].
pub(super) struct RecConn(pub Arc<Rec>);

impl Connection for RecConn {
    fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        let v = serde_json::from_slice(msg).unwrap_or_else(|_| serde_json::json!(String::from_utf8_lossy(msg)));
        lock(&self.0.frames).push(v);
        self.0.written.notify_all();
        Ok(())
    }
    fn write_binary(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, _code: i32, _reason: &str) {}
}

#[derive(Default)]
struct PubSubState {
    calls: HashMap<String, usize>,
    active: HashSet<String>,
}

/// A multi-node pub/sub as the node sees it: the first subscription to a
/// stream is reported pending (as the Redis subscriber does) until the test
/// activates it; a message published meanwhile does not come back.
pub(super) struct PubSub {
    node: Weak<Node>,
    activations: Option<Arc<Activations>>,
    state: Mutex<PubSubState>,
    changed: Condvar,
}

impl PubSub {
    /// Makes `stream`'s subscription active.
    pub fn activate(&self, stream: &str) {
        self.deliver(stream);
        if let Some(a) = &self.activations {
            a.settled(stream);
        }
    }

    /// Delivers `stream`'s messages, but does not report the subscription
    /// active yet: holds the command that subscribed between installing the
    /// subscription and going on.
    pub fn deliver(&self, stream: &str) {
        lock(&self.state).active.insert(stream.to_owned());
    }

    pub fn subscribe_calls(&self, stream: &str) -> usize {
        lock(&self.state).calls.get(stream).copied().unwrap_or(0)
    }

    /// Waits until the node subscribed to `stream`.
    pub fn wait_requested(&self, stream: &str) {
        let deadline = Instant::now() + DEADLINE;
        let mut st = lock(&self.state);
        while !st.calls.contains_key(stream) {
            let now = Instant::now();
            assert!(now < deadline, "the node did not subscribe to {stream}");
            st = self.changed.wait_timeout(st, deadline - now).unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    /// Publishes `text` to `stream` through the node's broker (which stores
    /// it, with a broker, and hands it to this pub/sub).
    pub fn publish(&self, stream: &str, text: &str) {
        let node = self.node.upgrade().expect("node");
        let msg = StreamMessage {
            stream: stream.to_owned(),
            data: serde_json::json!(text).to_string(),
            ..Default::default()
        };
        node.broker().handle_broadcast(&msg).expect("broadcast");
    }
}

impl Broadcaster for PubSub {
    fn broadcast(&self, msg: &StreamMessage) {
        if !lock(&self.state).active.contains(&msg.stream) {
            return;
        }
        if let Some(node) = self.node.upgrade() {
            Handler::broadcast(node.as_ref(), msg);
        }
    }
    fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
    fn subscribe(&self, stream: &str) {
        let mut st = lock(&self.state);
        *st.calls.entry(stream.to_owned()).or_default() += 1;
        if !st.active.contains(stream)
            && let Some(a) = &self.activations
        {
            a.requested(stream);
        }
        self.changed.notify_all();
    }
    fn unsubscribe(&self, stream: &str) {
        lock(&self.state).active.remove(stream);
        if let Some(a) = &self.activations {
            a.settled(stream);
        }
    }
}

pub(super) struct Fixture {
    pub node: Arc<Node>,
    pub pubsub: Arc<PubSub>,
    /// The node's metrics.
    pub metrics: Arc<Metrics>,
    conns: Mutex<HashMap<String, Arc<Rec>>>,
    /// The default controller, when the fixture has it.
    streams: Option<Arc<StreamController>>,
}

impl Fixture {
    /// A node without history (legacy broker) over the pub/sub double.
    pub fn new() -> Self {
        Self::build(Config::new(), false)
    }

    /// A node with the memory broker (history) over the pub/sub double.
    pub fn with_history() -> Self {
        Self::build(Config::new(), true)
    }

    /// [`Fixture::new`] with `config`.
    pub fn with_config(config: Config) -> Self {
        Self::build(config, false)
    }

    /// [`Fixture::new`] with `controller`.
    pub fn with_controller(controller: Arc<dyn Controller>) -> Self {
        Self::build_with(Config::new(), false, controller)
    }

    /// [`Fixture::new`] with `config` and `controller`.
    pub fn with_config_and_controller(config: Config, controller: Arc<dyn Controller>) -> Self {
        Self::build_with(config, false, controller)
    }

    fn build(config: Config, history: bool) -> Self {
        let streams = Arc::new(StreamController::default());
        Self { streams: Some(streams.clone()), ..Self::build_with(config, history, streams) }
    }

    fn build_with(config: Config, history: bool, controller: Arc<dyn Controller>) -> Self {
        let metrics = Arc::new(Metrics::new(Vec::new(), 0));
        let node =
            Node::new(config, vec![NodeOption::Controller(controller), NodeOption::Instrumenter(metrics.clone())]);
        let pubsub = Arc::new(PubSub {
            node: Arc::downgrade(&node),
            activations: Handler::activations(node.as_ref()),
            state: Mutex::default(),
            changed: Condvar::new(),
        });
        let broker: Arc<dyn Broker> = if history {
            Arc::new(Memory::new(Some(pubsub.clone()), None, &BrokerConfig::new(), Arc::new(BrokerClock)))
        } else {
            Arc::new(Legacy::new(pubsub.clone()))
        };
        node.set_broker(broker);
        Self { node, pubsub, metrics, conns: Mutex::default(), streams: None }
    }

    /// The Disconnect calls the default controller got.
    pub fn disconnect_calls(&self) -> usize {
        self.streams.as_ref().expect("the default controller").disconnects.load(Ordering::SeqCst)
    }

    /// The value of the node's counter `name`.
    pub fn counter(&self, name: &str) -> u64 {
        self.metrics.counter(name).map_or_else(|| panic!("no counter {name}"), |c| c.value())
    }

    pub fn activations(&self) -> Arc<Activations> {
        Handler::activations(self.node.as_ref()).expect("the node tracks activations")
    }

    /// An authenticated session `sid`.
    pub fn session(&self, sid: &str) -> Arc<Session> {
        let s = self.client(sid, Vec::new());
        self.node.authenticated(&s, sid);
        s
    }

    /// A session `sid` over a recording connection ([`Fixture::conn`]), with
    /// `opts`, not authenticated yet.
    pub fn client(&self, sid: &str, opts: Vec<SessionOption>) -> Arc<Session> {
        let rec = Arc::new(Rec::default());
        lock(&self.conns).insert(sid.to_owned(), rec.clone());
        self.client_over(sid, Arc::new(RecConn(rec)), opts)
    }

    /// A session `sid` over `conn`, with `opts`, not authenticated yet.
    pub fn client_over(&self, sid: &str, conn: Arc<dyn Connection>, opts: Vec<SessionOption>) -> Arc<Session> {
        Session::new(&self.node, conn, "/cable", None, sid, opts)
    }

    /// An authenticated session `sid` over `conn`, with `opts`.
    pub fn session_over(&self, sid: &str, conn: Arc<dyn Connection>, opts: Vec<SessionOption>) -> Arc<Session> {
        let s = self.client_over(sid, conn, opts);
        self.node.authenticated(&s, sid);
        s
    }

    pub fn conn(&self, sid: &str) -> Arc<Rec> {
        lock(&self.conns).get(sid).cloned().expect("a session")
    }

    /// Runs the subscribe command for `stream` (with `history`, if any) on
    /// another thread.
    pub fn spawn_subscribe(&self, s: &Arc<Session>, stream: &str, history: Option<HistoryRequest>) -> JoinHandle<()> {
        let (node, s) = (self.node.clone(), s.clone());
        let msg = Message {
            command: "subscribe".into(),
            identifier: stream.to_owned(),
            history: history.unwrap_or_default(),
            ..Default::default()
        };
        std::thread::spawn(move || {
            node.subscribe(&s, &msg).expect("subscribe");
        })
    }
}

/// A gate that stays shut until opened.
#[derive(Default)]
pub(crate) struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    pub fn pass(&self) {
        let mut open = lock(&self.open);
        while !*open {
            open = self.changed.wait(open).unwrap_or_else(PoisonError::into_inner);
        }
    }

    pub fn open(&self) {
        *lock(&self.open) = true;
        self.changed.notify_all();
    }
}

/// Opens its gates when dropped, so a failing test leaves no thread waiting on them.
pub(crate) struct OpenOnDrop(pub Vec<Arc<Gate>>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.iter().for_each(|g| g.open());
    }
}

/// A client that takes nothing until its gate opens, then records what it
/// gets (its session's queue fills up meanwhile); or one whose writes fail.
pub(crate) struct Stalled {
    gate: Arc<Gate>,
    error: Option<&'static str>,
    pub written: Mutex<Vec<serde_json::Value>>,
    pub closed: Mutex<Option<i32>>,
}

impl Stalled {
    pub fn new(gate: Arc<Gate>) -> Arc<Self> {
        Arc::new(Self { gate, error: None, written: Mutex::default(), closed: Mutex::default() })
    }

    /// One whose writes fail with `error` at once.
    pub fn failing(error: &'static str) -> Arc<Self> {
        Arc::new(Self { gate: Arc::default(), error: Some(error), written: Mutex::default(), closed: Mutex::default() })
    }
}

impl Connection for Stalled {
    fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        if let Some(e) = self.error {
            return Err(ConnectionError(e.to_owned()));
        }
        self.gate.pass();
        lock(&self.written).push(serde_json::from_slice(msg).unwrap_or_default());
        Ok(())
    }
    fn write_binary(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, code: i32, _reason: &str) {
        *lock(&self.closed) = Some(code);
    }
}

/// Every series of `disconnects_total`, then `rejected_clients_total` (D-199).
pub(crate) fn counts(m: &Metrics) -> (Vec<(&'static str, u64)>, u64) {
    let disconnects = m.labeled_counter(METRICS_DISCONNECTS).expect("disconnects_total is registered");
    let series = disconnects.series().map(|(value, c)| (value, c.value())).collect();
    (series, m.counter(METRICS_REJECTED_CLIENTS).expect("rejected_clients_total is registered").value())
}

/// One disconnect for `reason` and none for the others; one rejection when
/// `reason` is one.
pub(crate) fn want(reason: Option<DisconnectReason>) -> (Vec<(&'static str, u64)>, u64) {
    let series = DisconnectReason::ALL.iter().map(|r| (r.label(), u64::from(Some(*r) == reason))).collect();
    (series, u64::from(reason.is_some_and(DisconnectReason::is_rejection)))
}

/// Waits until the counts are `want(reason)`, then checks they stay so.
pub(crate) fn assert_counted(m: &Metrics, reason: Option<DisconnectReason>) {
    wait_until(&format!("a disconnect for {reason:?}"), || counts(m) == want(reason));
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(want(reason), counts(m), "counted once, for {reason:?} only");
}

/// Authentication answers with `status` and `transmissions` (or fails with an
/// RPC error when `status` is `None`).
pub(crate) struct Auth {
    status: Option<Status>,
    transmissions: Vec<String>,
}

impl Auth {
    pub fn new(status: Option<Status>) -> Arc<Self> {
        Self::transmitting(status, Vec::new())
    }

    pub fn transmitting(status: Option<Status>, transmissions: Vec<String>) -> Arc<Self> {
        Arc::new(Self { status, transmissions })
    }
}

impl Controller for Auth {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn authenticate(&self, _sid: &str, _env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        match self.status {
            Some(status) => Outcome {
                result: Some(ConnectResult { status, transmissions: self.transmissions.clone(), ..Default::default() }),
                error: None,
            },
            None => Outcome { result: None, error: Some(ControllerError::new("connection refused")) },
        }
    }
    fn subscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: Some(ControllerError::new("not used")) }
    }
    fn unsubscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: Some(ControllerError::new("not used")) }
    }
    fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str, _: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: Some(ControllerError::new("not used")) }
    }
    fn disconnect(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &[String]) -> Result<(), ControllerError> {
        Ok(())
    }
}

/// Allow background tasks to finish releasing their handles.
pub(crate) fn assert_node_dropped(weak: &Weak<Node>, within: Duration) {
    let deadline = Instant::now() + within;
    while weak.upgrade().is_some() {
        assert!(Instant::now() < deadline, "node still has {} strong references", weak.strong_count());
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A separate database for each test, including its lock and journal.
pub(crate) struct TestDatabase(std::path::PathBuf);

impl TestDatabase {
    pub(crate) fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("cabby-shutdown-{}", Session::generate_id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    pub(crate) fn path(&self) -> std::path::PathBuf {
        self.0.join("cabby.db")
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Leave work for each session queue while the real runner is serving.
pub(crate) fn prepare_shutdown(node: &Arc<Node>) {
    let client = |sid| {
        let session = Session::new(node, Arc::new(RecConn(Arc::default())), "/cable", None, sid, vec![]);
        node.authenticated(&session, sid);
        session
    };
    let cached = client("cached");
    cached.set_resume_interval(Duration::from_secs(30));
    node.queue_session_touch(&cached);
    node.leave_for_shutdown(client("drained"));
    for sid in ["departed-a", "departed-b", "departed-c"] {
        let session = client(sid);
        session.mark_disconnectable(true);
        session.disconnect("", 1000);
    }
    wait_until("queued disconnects", || node.disconnector().size() > 0);
    node.remote_disconnect(&cabby_core::common::RemoteDisconnectMessage {
        identifier: "cached".into(),
        reconnect: false,
    });
}
