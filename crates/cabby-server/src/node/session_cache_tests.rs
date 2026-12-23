//! What reaches the session cache and what is restored from it (D-083).
//!
//! A node with a recording memory broker, an application that authenticates
//! requests carrying an `x-user` header and rejects the others (as enforced JWT
//! does), and sessions on connections that report their frames.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::broker::{
    Broker, BrokerError, Cacheable, Config as BrokerConfig, Memory, PresenceInfoOptions, SystemClock as BrokerClock,
    TouchFailures,
};
use cabby_core::common::{
    CommandResult, ConnectResult, ControllerError, DisconnectMessage, Message, Outcome, PRESENCE_STREAM_STATE,
    PresenceEvent, PresenceInfo, RemoteCommandMessage, RemoteDisconnectMessage, SessionEnv, Status, StreamMessage,
    StringMap, UNAUTHORIZED_REASON, disconnection_message,
};
use cabby_core::encoders::SentFrame;
use serde_json::Value;

use super::*;

const SESSIONS_TTL: Duration = Duration::from_secs(300);
const WAIT: Duration = Duration::from_secs(5);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

type Callback = Box<dyn FnOnce() + Send>;

/// Time moves only when a test advances it; due timers fire then, on the
/// advancing thread.
struct ManualClock {
    start: Instant,
    state: Mutex<ClockState>,
}

#[derive(Default)]
struct ClockState {
    offset: Duration,
    timers: Vec<(Instant, Arc<AtomicBool>, Callback)>,
}

struct ManualTimer(Arc<AtomicBool>);

impl Timer for ManualTimer {
    fn stop(&self) -> bool {
        !self.0.swap(true, Ordering::SeqCst)
    }
}

impl ManualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self { start: Instant::now(), state: Mutex::new(ClockState::default()) })
    }

    fn advance(&self, d: Duration) {
        let due = {
            let mut st = lock(&self.state);
            st.offset += d;
            let now = self.start + st.offset;
            let (due, pending) = std::mem::take(&mut st.timers).into_iter().partition(|(at, _, _)| *at <= now);
            st.timers = pending;
            due
        };
        for (_, done, f) in due {
            if !done.swap(true, Ordering::SeqCst) {
                f();
            }
        }
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.start + lock(&self.state).offset
    }
    fn after(&self, delay: Duration, f: Callback) -> Box<dyn Timer> {
        let done = Arc::new(AtomicBool::new(false));
        let at = self.now() + delay;
        lock(&self.state).timers.push((at, done.clone(), f));
        Box::new(ManualTimer(done))
    }
    fn ticker(&self, period: Duration) -> Arc<dyn Ticker> {
        SystemClock.ticker(period)
    }
    fn unix_micros(&self) -> i64 {
        UNIX_START_MICROS + i64::try_from(lock(&self.state).offset.as_micros()).expect("a short test")
    }
}

/// The wall-clock time of a [`ManualClock`] that has not been advanced.
const UNIX_START_MICROS: i64 = 1_800_000_000_000_000;

/// The memory broker, recording every session cache write (`commit <sid>`,
/// `touch <sid>`). Stalled, its session cache calls wait as a broker that
/// does not answer does (through `blocking::wait`, as the network brokers
/// wait for a reply).
pub(super) struct RecordingBroker {
    credentials: Mutex<HashMap<String, String>>,
    nodes: Mutex<Vec<std::sync::Weak<Node>>>,
    commands: Mutex<Vec<RemoteCommandMessage>>,
    broadcasts: Mutex<Vec<StreamMessage>>,
    memory: Memory,
    writes: Mutex<Vec<String>>,
    /// Runs once when the next entry is taken, before it is returned.
    on_restore: Mutex<Option<Callback>>,
    /// Runs once when the next commit has been serialized, before it is
    /// stored: a commit on its way to the broker.
    on_commit: Mutex<Option<Callback>>,
    /// Runs once when the next broadcast is published, before it is.
    on_broadcast: Mutex<Option<Callback>>,
    /// The next commits fail, one per item: `true` for one whose answer is
    /// lost (stored all the same), `false` for one that is not stored.
    failing_commits: Mutex<VecDeque<bool>>,
    /// The sessions whose entries were read (`restore_session`), in order.
    reads: Mutex<Vec<String>>,
    /// Each presence restore, as `<previous sid> -> <sid>`.
    presence_moves: Mutex<Vec<String>>,
    /// Runs once when the next presence restore has been made, before it
    /// returns: a client that leaves while its presence moves.
    on_presence_restore: Mutex<Option<Callback>>,
    /// The sessions of each batch of touches (the node's sender thread).
    batches: Mutex<Vec<Vec<String>>>,
    /// The next batch of touches panics (before it is recorded).
    panic_next_batch: AtomicBool,
    /// Batches of touches fail (after they are recorded).
    fail_touches: AtomicBool,
    /// Whether calls wait, and how many are waiting.
    stall: Mutex<(bool, usize)>,
    stall_changed: Condvar,
    /// Stands for a store every server shares (Redis, NATS, Postgres), not
    /// one of this server's own (memory, SQLite).
    shared: bool,
    /// The node's subscriptions to each stream, less its unsubscriptions.
    stream_refs: Mutex<HashMap<String, i64>>,
    /// The remote disconnects kept (D-084): the latest time of each
    /// identifiers.
    revocations: Mutex<HashMap<String, i64>>,
    /// Reads of `revocations`.
    revocation_reads: AtomicUsize,
    /// Revocations can be neither written nor read.
    fail_revocations: AtomicBool,
    /// How many of the next revocation writes fail.
    failing_revocation_writes: AtomicUsize,
    /// Revocation writes that succeeded.
    revocation_writes: AtomicUsize,
}

impl RecordingBroker {
    fn published(&self, command: &str) -> bool {
        lock(&self.commands).iter().any(|c| c.command == command)
    }

    pub(super) fn new() -> Arc<Self> {
        Self::with_sharing(false)
    }

    fn with_sharing(shared: bool) -> Arc<Self> {
        Arc::new(Self {
            memory: Memory::new(None, None, &BrokerConfig::new(), Arc::new(BrokerClock)),
            writes: Mutex::new(Vec::new()),
            broadcasts: Mutex::new(Vec::new()),
            on_restore: Mutex::new(None),
            on_commit: Mutex::new(None),
            on_broadcast: Mutex::new(None),
            failing_commits: Mutex::new(VecDeque::new()),
            reads: Mutex::new(Vec::new()),
            presence_moves: Mutex::new(Vec::new()),
            on_presence_restore: Mutex::new(None),
            batches: Mutex::new(Vec::new()),
            panic_next_batch: AtomicBool::new(false),
            fail_touches: AtomicBool::new(false),
            stall: Mutex::new((false, 0)),
            stall_changed: Condvar::new(),
            shared,
            credentials: Mutex::default(),
            nodes: Mutex::default(),
            commands: Mutex::default(),
            stream_refs: Mutex::new(HashMap::new()),
            revocations: Mutex::new(HashMap::new()),
            revocation_reads: AtomicUsize::new(0),
            fail_revocations: AtomicBool::new(false),
            failing_revocation_writes: AtomicUsize::new(0),
            revocation_writes: AtomicUsize::new(0),
        })
    }

    /// The time of the remote disconnect of `identifiers` kept, if any.
    fn kept_revocation(&self, identifiers: &str) -> Option<i64> {
        lock(&self.revocations).get(identifiers).copied()
    }

    fn revocation_failure(&self) -> Result<(), BrokerError> {
        match self.fail_revocations.load(Ordering::SeqCst) {
            true => Err(BrokerError { message: "no answer".into() }),
            false => Ok(()),
        }
    }

    /// Session cache calls wait until [`RecordingBroker::resume`].
    pub(super) fn stall(&self) {
        lock(&self.stall).0 = true;
    }

    pub(super) fn resume(&self) {
        lock(&self.stall).0 = false;
        self.stall_changed.notify_all();
    }

    /// Whether a batch of touches (the sender thread's) included `sid`.
    fn batch_touched(&self, sid: &str) -> bool {
        lock(&self.batches).iter().flatten().any(|s| s == sid)
    }

    /// Waits until `n` calls are waiting.
    pub(super) fn wait_stalled(&self, n: usize) {
        let st = lock(&self.stall);
        let (st, _) = self.stall_changed.wait_timeout_while(st, WAIT, |(_, waiting)| *waiting < n).unwrap();
        assert!(st.1 >= n, "{} calls wait for the broker, expected {n}", st.1);
    }

    /// A session cache call: waits while stalled (only then through
    /// `blocking::wait`, which gives a command pool seat up).
    fn call(&self) {
        if !lock(&self.stall).0 {
            return;
        }
        cabby_core::utils::blocking::wait(|| {
            let mut st = lock(&self.stall);
            st.1 += 1;
            self.stall_changed.notify_all();
            while st.0 {
                st = self.stall_changed.wait(st).unwrap_or_else(PoisonError::into_inner);
            }
            st.1 -= 1;
        });
    }

    /// The next commits fail (see [`RecordingBroker::failing_commits`]).
    fn fail_commits(&self, stored: &[bool]) {
        lock(&self.failing_commits).extend(stored);
    }

    /// The node's subscriptions to `stream` it has not let go of.
    fn stream_refs(&self, stream: &str) -> i64 {
        lock(&self.stream_refs).get(stream).copied().unwrap_or_default()
    }

    fn reads_of(&self, sid: &str) -> usize {
        lock(&self.reads).iter().filter(|s| *s == sid).count()
    }

    fn writes_for(&self, sid: &str) -> Vec<String> {
        lock(&self.writes).iter().filter(|w| w.ends_with(&format!(" {sid}"))).cloned().collect()
    }

    fn commits_for(&self, sid: &str) -> usize {
        self.writes_for(sid).iter().filter(|w| w.starts_with("commit ")).count()
    }

    /// Waits until `write` (`touch <sid>`, ...) was recorded: touches are
    /// sent by the node's sender thread.
    fn wait_for_write(&self, write: &str) {
        let deadline = Instant::now() + WAIT;
        while !lock(&self.writes).iter().any(|w| w == write) {
            assert!(Instant::now() < deadline, "no {write}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

impl Broker for RecordingBroker {
    fn start(&self) -> Result<(), BrokerError> {
        self.memory.start()
    }
    fn shutdown(&self) -> Result<(), BrokerError> {
        self.memory.shutdown()
    }
    fn announce(&self) -> String {
        self.memory.announce()
    }
    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        lock(&self.broadcasts).push(msg.clone());
        let on_broadcast = lock(&self.on_broadcast).take();
        if let Some(f) = on_broadcast {
            f();
        }
        self.memory.handle_broadcast(msg)
    }
    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        lock(&self.commands).push(msg.clone());
        for node in lock(&self.nodes).iter().filter_map(|n| n.upgrade()) {
            node.execute_remote_command(msg);
        }
        Ok(())
    }
    fn subscribe(&self, stream: &str) -> String {
        *lock(&self.stream_refs).entry(stream.to_owned()).or_default() += 1;
        self.memory.subscribe(stream)
    }
    fn unsubscribe(&self, stream: &str) -> String {
        *lock(&self.stream_refs).entry(stream.to_owned()).or_default() -= 1;
        self.memory.unsubscribe(stream)
    }
    fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        self.memory.history_from(stream, epoch, offset)
    }
    fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        self.memory.history_since(stream, ts)
    }
    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
        self.call();
        let data = session.to_cache_entry()?;
        let on_commit = lock(&self.on_commit).take();
        if let Some(f) = on_commit {
            f();
        }
        let failure = lock(&self.failing_commits).pop_front();
        if failure != Some(false) {
            lock(&self.writes).push(format!("commit {sid}"));
            self.memory.commit_session(sid, &data)?;
        }
        match failure {
            Some(_) => Err(BrokerError { message: "failed to save session: no answer".into() }),
            None => Ok(()),
        }
    }
    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        self.call();
        lock(&self.reads).push(sid.to_owned());
        self.memory.restore_session(sid)
    }
    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        lock(&self.reads).push(sid.to_owned());
        self.call();
        let entry = self.memory.take_session(sid, take);
        if let Some(f) = lock(&self.on_restore).take() {
            f();
        }
        entry
    }
    fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
        self.call();
        lock(&self.writes).push(format!("touch {sid}"));
        self.memory.touch_session(sid)
    }
    fn touch_sessions(&self, sids: &[String]) -> Result<Vec<String>, TouchFailures> {
        self.call();
        assert!(!self.panic_next_batch.swap(false, Ordering::SeqCst), "a broker call panicked");
        lock(&self.batches).push(sids.to_vec());
        lock(&self.writes).extend(sids.iter().map(|sid| format!("touch {sid}")));
        if self.fail_touches.load(Ordering::SeqCst) {
            return Err(TouchFailures::all(sids.len(), BrokerError { message: "no answer".into() }));
        }
        self.memory.touch_sessions(sids)
    }
    fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
        lock(&self.writes).push(format!("delete {sid}"));
        self.memory.delete_session(sid)
    }
    fn supports_presence(&self) -> bool {
        self.memory.supports_presence()
    }
    fn presence_add(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.memory.presence_add(stream, sid, pid, info)
    }
    fn presence_remove(&self, stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        self.memory.presence_remove(stream, sid)
    }
    fn presence_replace(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.memory.presence_replace(stream, sid, pid, info)
    }
    fn presence_info(&self, stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        self.memory.presence_info(stream, opts)
    }
    fn touch_presence(&self, sid: &str) -> Result<(), BrokerError> {
        self.memory.touch_presence(sid)
    }
    fn restore_presence(&self, prev_sid: &str, sid: &str, streams: &[String]) -> Result<(), BrokerError> {
        let moved = self.memory.restore_presence(prev_sid, sid, streams);
        lock(&self.presence_moves).push(format!("{prev_sid} -> {sid}"));
        let on_presence_restore = lock(&self.on_presence_restore).take();
        if let Some(f) = on_presence_restore {
            f();
        }
        moved
    }
    fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        self.memory.peak(stream)
    }
    fn shares_history(&self) -> bool {
        self.shared
    }
    fn record_revocation(&self, identifiers: &str, at: i64) -> Result<(), BrokerError> {
        self.call();
        self.revocation_failure()?;
        if self.failing_revocation_writes.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
            return Err(BrokerError { message: "database is locked".into() });
        }
        self.revocation_writes.fetch_add(1, Ordering::SeqCst);
        let mut kept = lock(&self.revocations);
        let latest = kept.entry(identifiers.to_owned()).or_insert(at);
        *latest = (*latest).max(at);
        Ok(())
    }
    fn revoked_at(&self, identifiers: &str) -> Result<Option<i64>, BrokerError> {
        self.revocation_reads.fetch_add(1, Ordering::SeqCst);
        self.revocation_failure()?;
        Ok(self.kept_revocation(identifiers))
    }
}

/// Authenticates requests with an `x-user` header as `{"user":"<name>"}` and
/// rejects the others; confirms every subscription with the stream
/// `stream:<channel>`.
#[derive(Default)]
struct App {
    authentications: AtomicUsize,
    /// What the replies to Connect calls broadcast.
    connect_broadcasts: Mutex<Vec<StreamMessage>>,
}

impl App {
    fn authentications(&self) -> usize {
        self.authentications.load(Ordering::SeqCst)
    }
}

impl Controller for App {
    fn start(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn authenticate(&self, sid: &str, env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        self.authentications.fetch_add(1, Ordering::SeqCst);
        let user = env.and_then(|e| e.headers.as_ref()).and_then(|h| h.get("x-user")).cloned();
        let result = match user {
            Some(user) => ConnectResult {
                status: Status::Success,
                identifier: format!(r#"{{"user":"{user}"}}"#),
                transmissions: vec![format!(r#"{{"type":"welcome","sid":"{sid}"}}"#)],
                broadcasts: lock(&self.connect_broadcasts).clone(),
                ..Default::default()
            },
            None => ConnectResult {
                status: Status::Failure,
                transmissions: vec![disconnection_message(UNAUTHORIZED_REASON, false)],
                disconnect_interest: -1,
                ..Default::default()
            },
        };
        Outcome { result: Some(result), error: None }
    }
    fn subscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, channel: &str) -> Outcome<CommandResult> {
        Outcome {
            result: Some(CommandResult {
                status: Status::Success,
                streams: vec![format!("stream:{channel}")],
                transmissions: vec![format!(r#"{{"identifier":"{channel}","type":"confirm_subscription"}}"#)],
                ..Default::default()
            }),
            error: None,
        }
    }
    fn unsubscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, _channel: &str) -> Outcome<CommandResult> {
        Outcome { result: Some(CommandResult { status: Status::Success, ..Default::default() }), error: None }
    }
    fn perform(
        &self,
        _sid: &str,
        _env: Option<&SessionEnv>,
        _ids: &str,
        _channel: &str,
        _data: &str,
    ) -> Outcome<CommandResult> {
        Outcome { result: Some(CommandResult { status: Status::Success, ..Default::default() }), error: None }
    }
    fn disconnect(
        &self,
        _sid: &str,
        _env: Option<&SessionEnv>,
        _ids: &str,
        _subscriptions: &[String],
    ) -> Result<(), ControllerError> {
        Ok(())
    }
}

/// Reports written frames and the close.
struct Wire {
    frames: Mutex<Sender<String>>,
}

impl Connection for Wire {
    fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        let _ = lock(&self.frames).send(String::from_utf8_lossy(msg).into_owned());
        Ok(())
    }
    fn write_binary(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
        self.write(msg, deadline)
    }
    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, code: i32, _reason: &str) {
        let _ = lock(&self.frames).send(format!("close {code}"));
    }
}

/// Tells when the node hands a session to the disconnect queue: the end of
/// its teardown (after the cache touch).
struct Teardowns(Mutex<Sender<String>>);

impl Disconnector for Teardowns {
    fn run(&self) -> Result<(), NodeError> {
        Ok(())
    }
    fn shutdown(&self, _ctx: &crate::rpc::Context) -> Result<(), NodeError> {
        Ok(())
    }
    fn enqueue(&self, session: Arc<Session>) -> Result<(), NodeError> {
        let _ = lock(&self.0).send(session.get_id());
        Ok(())
    }
    fn size(&self) -> usize {
        0
    }
}

/// The node as a session's executor, telling when the session's detach from
/// the node is over: its Disconnect call, if it makes one, is enqueued by
/// then, on whichever thread detached it.
struct Detaching {
    node: Arc<Node>,
    detached: Mutex<Sender<()>>,
}

impl Executor for Detaching {
    fn handle_command(&self, session: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        Executor::handle_command(self.node.as_ref(), session, msg)
    }
    fn disconnect(&self, session: &Arc<Session>) -> Result<(), NodeError> {
        let res = Executor::disconnect(self.node.as_ref(), session);
        let _ = lock(&self.detached).send(());
        res
    }
    fn clock(&self) -> Option<Arc<dyn Clock>> {
        Executor::clock(self.node.as_ref())
    }
}

struct Rig {
    node: Arc<Node>,
    broker: Arc<RecordingBroker>,
    app: Arc<App>,
    clock: Arc<ManualClock>,
    teardowns: Receiver<String>,
    metrics: Arc<crate::metrics::Metrics>,
}

struct Client {
    session: Arc<Session>,
    frames: Receiver<String>,
}

impl Client {
    /// The next frame (fails after [`WAIT`]).
    fn next(&self) -> String {
        self.frames.recv_timeout(WAIT).expect("a frame")
    }

    /// Frames until the connection closes.
    fn until_close(&self) -> Vec<String> {
        let mut frames = Vec::new();
        loop {
            let frame = self.next();
            if frame.starts_with("close ") {
                return frames;
            }
            frames.push(frame);
        }
    }
}

fn rig() -> Rig {
    rig_on(RecordingBroker::new())
}

/// A node on `broker`, which other nodes may share.
fn rig_on(broker: Arc<RecordingBroker>) -> Rig {
    rig_with(broker, Vec::new())
}

/// [`rig_on`], with more node options.
fn rig_with(broker: Arc<RecordingBroker>, opts: Vec<NodeOption>) -> Rig {
    let clock = ManualClock::new();
    let app = Arc::new(App::default());
    // No pings: the clients' frames are the node's replies only.
    let config = Config { ping_interval: 0, ..Config::new() };
    let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
    let mut node_opts = vec![
        NodeOption::Controller(app.clone()),
        NodeOption::Clock(clock.clone() as Arc<dyn Clock>),
        NodeOption::Instrumenter(metrics.clone()),
    ];
    node_opts.extend(opts);
    let node = Node::new(config, node_opts);
    node.set_broker(broker.clone());
    lock(&broker.nodes).push(Arc::downgrade(&node));
    node.set_sessions_ttl(SESSIONS_TTL);
    let (tx, teardowns) = channel();
    node.set_disconnector(Arc::new(Teardowns(Mutex::new(tx))));
    Rig { node, broker, app, clock, teardowns, metrics }
}

impl Rig {
    fn credential(&self, id: &str) -> String {
        lock(&self.broker.credentials).get(id).cloned().unwrap_or_else(|| format!("{id}--absent"))
    }

    /// A session of the extended protocol (it uses the cache); `user` sends
    /// credentials, `prev_sid` asks to restore that session.
    fn client(&self, sid: &str, user: Option<&str>, prev_sid: Option<&str>) -> Client {
        let credential = prev_sid.map(|id| self.credential(id));
        self.client_with(sid, user, cached_opts(credential.as_deref()))
    }

    /// A session of the plain protocol (it does not use the cache).
    fn plain_client(&self, sid: &str, user: &str) -> Client {
        self.client_with(sid, Some(user), Vec::new())
    }

    fn client_with(&self, sid: &str, user: Option<&str>, opts: Vec<SessionOption>) -> Client {
        let (tx, frames) = channel();
        let mut headers = HashMap::new();
        if let Some(user) = user {
            headers.insert("x-user".to_owned(), user.to_owned());
        }
        let session =
            Session::new(&self.node, Arc::new(Wire { frames: Mutex::new(tx) }), "/cable", Some(headers), sid, opts);
        lock(&self.broker.credentials).insert(sid.into(), session.signed_sid());
        Client { session, frames }
    }

    /// Connects and authenticates (or restores) a client; returns it with its first frame.
    fn connect(&self, sid: &str, user: Option<&str>, prev_sid: Option<&str>) -> (Client, String) {
        let client = self.client(sid, user, prev_sid);
        self.node.authenticate(&client.session, &[]).expect("authenticate");
        let mut first = client.next();
        if first.contains(r#""type":"welcome""#) {
            let signed = client.session.signed_sid();
            assert!(first.contains(&signed));
            first = first.replace(&signed, sid);
        }
        (client, first)
    }

    fn subscribe(&self, client: &Client, channel: &str) {
        let msg = Message { command: "subscribe".into(), identifier: channel.into(), ..Default::default() };
        self.node.subscribe(&client.session, &msg).expect("subscribe");
    }

    /// The client goes away (a network drop): the node tears the session down.
    fn drop_connection(&self, client: &Client) {
        client.session.disconnect("", CLOSE_ABNORMAL_CLOSURE);
        self.await_teardown(client);
    }

    fn await_teardown(&self, client: &Client) {
        assert_eq!(client.session.get_id(), self.teardowns.recv_timeout(WAIT).expect("a teardown"));
    }

    /// Tells when the detach of `session` from the node is over.
    fn watch_detach(&self, session: &Session) -> Receiver<()> {
        let (tx, detached) = channel();
        session.set_executor(Arc::new(Detaching { node: self.node.clone(), detached: Mutex::new(tx) }));
        detached
    }

    /// [`Rig::assert_unwelcomed`] once the detach `detached` tells of is over.
    fn assert_unwelcomed_after(&self, detached: &Receiver<()>) {
        detached.recv_timeout(WAIT).expect("the session is detached");
        self.assert_unwelcomed();
    }

    /// What a restore given back leaves, once its session is detached: no
    /// session in the hub, no subscription to the restored stream, and no
    /// Disconnect call (the client comes back with the previous id).
    fn assert_unwelcomed(&self) {
        assert_eq!(0, self.node.size(), "no session stays registered");
        assert_eq!(0, self.broker.stream_refs("stream:chat"), "the restored stream is let go");
        assert_eq!(None, self.teardowns.try_recv().ok(), "a Disconnect call for a client that comes back");
    }

    /// `[restored, failed]` restores (D-145).
    fn restore_counters(&self) -> [u64; 2] {
        [METRICS_RESTORED_SESSIONS, METRICS_FAILED_RESTORES]
            .map(|name| self.metrics.counter(name).map_or_else(|| panic!("no counter {name}"), |c| c.value()))
    }
}

/// The options of a session of the extended protocol (it uses the cache);
/// `prev_sid` asks to restore that session.
fn cached_opts(prev_sid: Option<&str>) -> Vec<SessionOption> {
    let mut opts =
        vec![SessionOption::KeepaliveIntervals { sessions_ttl: SESSIONS_TTL / 2, presence_ttl: Duration::ZERO }];
    if let Some(prev) = prev_sid {
        opts.push(SessionOption::PrevSid(prev.to_owned()));
    }
    opts
}

fn is_restored(welcome: &str) -> bool {
    serde_json::from_str::<Value>(welcome).ok().and_then(|v| v["restored"].as_bool()).unwrap_or(false)
}

/// A rejected connection writes nothing to the session cache, as in AnyCable
/// 1.6.23; a later connection is authenticated by the application.
#[test]
fn rejected_sessions_are_not_cached() {
    let rig = rig();

    let (rejected, first) = rig.connect("client-chosen-id", None, None);
    assert_eq!(disconnection_message(UNAUTHORIZED_REASON, false), first);
    rejected.until_close();
    assert_eq!(Vec::<String>::new(), rig.broker.writes_for("client-chosen-id"));

    let (again, first) = rig.connect("next", None, Some("client-chosen-id"));
    assert_eq!(2, rig.app.authentications(), "the application authenticates the reconnection");
    assert!(!is_restored(&first), "{first}");
    assert_eq!(disconnection_message(UNAUTHORIZED_REASON, false), first);
    again.until_close();
    assert!(again.session.get_identifiers().is_empty());
}

/// Pins D-083: a rejected session that stays open
/// (`DisconnectOnFailure(false)`) writes nothing to the session cache either,
/// whatever it does before it goes.
#[test]
fn deviation_d083_rejected_sessions_left_open_are_not_cached() {
    let rig = rig();

    let open = rig.client("kept-open", None, None);
    let res = rig.node.authenticate(&open.session, &[AuthOption::DisconnectOnFailure(false)]).expect("authenticate");
    assert_eq!(Status::Failure, res.expect("a result").status);
    assert_eq!(disconnection_message(UNAUTHORIZED_REASON, false), open.next());
    assert!(!open.session.is_closed());

    rig.clock.advance(SESSIONS_TTL);
    rig.subscribe(&open, "chat");
    let unsubscribe = Message { command: "unsubscribe".into(), identifier: "chat".into(), ..Default::default() };
    rig.node.unsubscribe(&open.session, &unsubscribe).expect("unsubscribe");
    rig.node.disconnect(&open.session).expect("disconnect");
    assert_eq!(Vec::<String>::new(), rig.broker.writes_for("kept-open"));

    let (_, first) = rig.connect("next", None, Some("kept-open"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(2, rig.app.authentications());
}

fn jwt_rig() -> Rig {
    use cabby_core::identity::{IdentifiableController, JwtConfig, JwtIdentifier};
    let rig = rig();
    let config = JwtConfig { param: "user".into(), ..JwtConfig::new("s") };
    rig.node
        .set_controller(Arc::new(IdentifiableController::new(rig.app.clone(), Arc::new(JwtIdentifier::new(&config)))));
    rig
}

pub(crate) fn jwt(claims: &str) -> String {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as b64};
    use hmac::{Hmac, KeyInit, Mac};
    let input = format!("{}.{}", b64.encode(r#"{"alg":"HS256"}"#), b64.encode(claims));
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(b"s").unwrap();
    mac.update(input.as_bytes());
    format!("{input}.{}", b64.encode(mac.finalize().into_bytes()))
}

#[test]
fn jwt_expiration_survives_restore_and_refuses_the_next_attempt_at_exp() {
    let rig = jwt_rig();
    let exp = 4_102_444_800;
    rig.clock.advance(Duration::from_secs((exp - UNIX_START_MICROS / 1_000_000 - 1) as u64));
    let token = jwt(&format!(r#"{{"ext":"alice","exp":{exp}}}"#));
    let (first, _) = rig.connect("first", Some(&token), None);
    rig.subscribe(&first, "chat");
    rig.clock.advance(Duration::from_micros(999_999));
    let (second, welcome) = rig.connect("second", None, Some("first"));
    assert!(is_restored(&welcome));
    assert_eq!("alice", second.session.get_identifiers());
    let old = rig.broker.memory.restore_session("second").unwrap().unwrap();
    assert_eq!(Some(exp), session::decode_cache_entry(&old).unwrap().expires_at);
    let writes = rig.broker.writes_for("second");
    rig.clock.advance(Duration::from_micros(1));
    let fresh = jwt(r#"{"ext":"bob"}"#);
    let (third, welcome) = rig.connect("third", Some(&fresh), Some("second"));
    assert!(!is_restored(&welcome));
    assert_eq!("bob", third.session.get_identifiers());
    assert!(third.session.subscriptions().channels().is_empty());
    assert_eq!(Some(old), rig.broker.memory.restore_session("second").unwrap());
    assert_eq!(writes, rig.broker.writes_for("second"));
    rig.clock.advance(Duration::from_secs(1));
    assert!(!is_restored(&rig.connect("late", Some(&fresh), Some("second")).1));
}

#[test]
fn jwt_without_exp_and_rpc_sessions_restore_without_an_expiration() {
    for (rig, user) in [(jwt_rig(), jwt(r#"{"ext":"alice"}"#)), (rig(), "alice".to_owned())] {
        let (first, _) = rig.connect("first", Some(&user), None);
        let cached = rig.broker.memory.restore_session("first").unwrap().unwrap();
        assert!(serde_json::from_slice::<Value>(&cached).unwrap().get("expires_at").is_none());
        let (second, welcome) = rig.connect("second", None, Some("first"));
        assert!(is_restored(&welcome));
        assert_eq!(first.session.get_identifiers(), second.session.get_identifiers());
    }
}

// Fixed payloads from the tagged CacheEntryOut layouts, independent of the current encoder.
const ENTRY_080: &[u8] = br#"{"ids":"alice","subs":{"chat":["room"]},"cstate":{},"istate":{},"disc":true,"authenticated_at":1800000000000000,"tok":"AAAQEAYEAUDAOCAJBIFQYDIOB4"}"#;
const SIGNED_080: &str = "old--AAAQEAYEAUDAOCAJBIFQYDIOB4";

#[test]
fn v053_disconnectable_is_applied_with_the_cached_session_state() {
    let rig = rig();
    let client = rig.client("new", None, None);
    let entry = br#"{"ids":"alice","subs":{"chat":["room"]},"cstate":{},"istate":{},"Disconnectable":true,"authenticated_at":1800000000000000}"#;
    client.session.restore_from_cache(entry).unwrap();
    assert_eq!("alice", client.session.get_identifiers());
    assert!(client.session.is_disconnectable());
    assert!(client.session.subscriptions().has_channel("chat"));
}

fn reconnect(rig: &Rig, credential: &str, user: Option<&str>) -> (Client, Value) {
    let client = rig.client_with("new", user, cached_opts(Some(credential)));
    rig.node.authenticate(&client.session, &[]).unwrap();
    let welcome: Value = serde_json::from_str(&client.next()).unwrap();
    assert_eq!("welcome", welcome["type"]);
    assert_eq!(client.session.signed_sid(), welcome["sid"]);
    (client, welcome)
}

#[test]
fn v072_live_is_ignored_and_the_entry_survives_fresh_authentication() {
    let entry = br#"{"ids":"alice","subs":{"chat":["room"]},"cstate":{},"istate":{},"disc":true,"authenticated_at":1800000000000000,"live":"earlier"}"#;
    let decoded = session::decode_cache_entry(entry).unwrap();
    assert_eq!("alice", decoded.ids);
    assert!(!decoded.verify_restore_token("earlier"));
    // A bare id never reaches the broker. Even presenting the old live
    // value as a token must leave the original entry untouched.
    for credential in ["old", "old--earlier"] {
        let rig = rig();
        rig.broker.memory.commit_session("old", &entry.to_vec()).unwrap();
        let (client, welcome) = reconnect(&rig, credential, Some("bob"));
        assert!(welcome.get("restored").is_none());
        assert_eq!(r#"{"user":"bob"}"#, client.session.get_identifiers());
        assert!(client.session.subscriptions().channels().is_empty());
        assert_eq!(1, rig.app.authentications());
        assert_eq!(usize::from(credential.contains("--")), rig.broker.reads_of("old"));
        assert_eq!(Some(entry.to_vec()), rig.broker.memory.restore_session("old").unwrap());
    }
}

#[test]
fn v080_only_the_matching_token_consumes_the_entry() {
    let rig = rig();
    rig.broker.memory.commit_session("old", &ENTRY_080.to_vec()).unwrap();
    for credential in ["old", "old--", "old--wrong"] {
        let client = rig.client_with("attempt", None, cached_opts(Some(credential)));
        assert!(!rig.node.try_restore_session(&client.session));
        assert_eq!(Some(ENTRY_080.to_vec()), rig.broker.memory.restore_session("old").unwrap());
    }
    let (client, welcome) = reconnect(&rig, SIGNED_080, None);
    assert_eq!(true, welcome["restored"]);
    assert_eq!(serde_json::json!(["chat"]), welcome["restored_ids"]);
    assert_eq!("alice", client.session.get_identifiers());
    assert_eq!(0, rig.app.authentications());
    assert_eq!(None, rig.broker.memory.restore_session("old").unwrap());
}

#[test]
fn v072_sqlite_revocation_blocks_a_restore_with_a_matching_token() {
    use cabby_core::broker::{NoopObserver, SqliteBroker, SqliteOptions, revocation_key};

    struct TempDir(std::path::PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let dir = TempDir(std::env::temp_dir().join(format!("cabby-upgrade-{}", cabby_core::utils::nanoid(12))));
    std::fs::create_dir(&dir.0).unwrap();
    let options = SqliteOptions::new(dir.0.join("cabby.db"));
    let db = rusqlite::Connection::open(&options.path).unwrap();
    db.execute_batch(include_str!("../../../cabby-core/tests/fixtures/sqlite/meta.sql")).unwrap();
    db.execute_batch(include_str!("../../../cabby-core/tests/fixtures/sqlite/schema_v1.sql")).unwrap();
    db.execute_batch(include_str!("../../../cabby-core/tests/fixtures/sqlite/additions.sql")).unwrap();
    db.execute_batch("INSERT INTO meta VALUES ('schema_version','1'), ('epoch','abcd'), ('clean_shutdown','1')")
        .unwrap();
    db.execute(
        "INSERT INTO revocations VALUES (?1, ?2, ?3)",
        rusqlite::params![revocation_key("alice"), UNIX_START_MICROS + 1, i64::MAX],
    )
    .unwrap();
    drop(db);

    let rig = rig();
    let broker = Arc::new(
        SqliteBroker::open(None, None, &BrokerConfig::new(), &options, Arc::new(BrokerClock), Arc::new(NoopObserver))
            .unwrap(),
    );
    assert_eq!(Some(UNIX_START_MICROS + 1), broker.revoked_at("alice").unwrap());
    rig.node.set_broker(broker.clone());
    broker.commit_session("old", &ENTRY_080.to_vec()).unwrap();
    let (client, welcome) = reconnect(&rig, SIGNED_080, Some("bob"));
    assert!(welcome.get("restored").is_none());
    assert_eq!(r#"{"user":"bob"}"#, client.session.get_identifiers());
    assert_eq!(None, broker.restore_session("old").unwrap(), "the credential was verified and consumed");
    broker.shutdown().unwrap();
}

/// Authenticated sessions commit and are restored without the application.
#[test]
fn authenticated_sessions_are_cached_and_restored() {
    let rig = rig();

    let (alice, first) = rig.connect("alice-1", Some("alice"), None);
    assert_eq!(r#"{"type":"welcome","sid":"alice-1"}"#, first);
    rig.subscribe(&alice, "chat");
    assert!(rig.broker.commits_for("alice-1") >= 1);
    rig.clock.advance(SESSIONS_TTL);
    rig.broker.wait_for_write("touch alice-1");
    rig.drop_connection(&alice);

    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(1, rig.app.authentications(), "restored without the application");
    assert_eq!(r#"{"user":"alice"}"#, restored.session.get_identifiers());
    assert!(rig.broker.commits_for("alice-2") >= 1, "the restored session is cached under its new id");
}

const ALICE: &str = r#"{"user":"alice"}"#;

fn remote_disconnect(rig: &Rig, identifier: &str) {
    rig.node.remote_disconnect(&RemoteDisconnectMessage { identifier: identifier.into(), reconnect: true });
}

/// Alice connects, subscribes to `chat` and is cached under `sid`.
fn alice_subscribed(rig: &Rig, sid: &str) -> Client {
    let (alice, _) = rig.connect(sid, Some("alice"), None);
    rig.subscribe(&alice, "chat");
    alice
}

#[test]
fn lowering_the_subscription_cap_refuses_an_oversized_restore_and_authenticates_afresh() {
    let previous = rig();
    let alice = alice_subscribed(&previous, "alice-1");
    previous.subscribe(&alice, "news");
    previous.drop_connection(&alice);

    let limits = Limits::from_config(&Config { max_subscriptions_per_session: 1, ..Config::new() });
    let current = rig_with(previous.broker.clone(), vec![NodeOption::Limits(limits)]);
    let (again, first) = current.connect("alice-2", Some("alice"), Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2"}"#, first);
    assert_eq!(1, current.app.authentications());
    assert_eq!(ALICE, again.session.get_identifiers());
    assert!(again.session.subscriptions().channels().is_empty());
    assert_eq!([0, 1], current.restore_counters());
}

/// Pins D-200: the subscriptions a restored session gets back cost no
/// token, and count toward its subscription cap.
#[test]
fn deviation_d200_restored_subscriptions_are_not_charged() {
    let limits = Limits {
        max_subscriptions: Some(1),
        commands: Some(Rate { interval: Duration::from_secs(3600), burst: 1 }),
        whispers: None,
    };
    let rig = rig_with(RecordingBroker::new(), vec![NodeOption::Limits(limits)]);
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(is_restored(&first), "{first}");
    assert!(!restored.session.has_limits(), "nothing charged");
    // The token is there; the cap is not.
    let msg = Message { command: "subscribe".into(), identifier: "news".into(), ..Default::default() };
    let res = rig.node.subscribe(&restored.session, &msg).expect("subscribe").expect("a result");
    assert_eq!(Status::Failure, res.status);
    assert_eq!(r#"{"type":"reject_subscription","identifier":"news"}"#, restored.next());
    assert_eq!(vec!["chat".to_owned()], restored.session.subscriptions().channels());
}

/// Pins D-200: a refusal that overruns the limits of a session closed
/// already (by another disconnect) only refuses: the session keeps the
/// disconnect it got.
#[test]
fn deviation_d200_an_overrun_of_a_closed_session_only_refuses() {
    let limits = Limits {
        max_subscriptions: None,
        commands: Some(Rate { interval: Duration::from_secs(3600), burst: 1 }),
        whispers: None,
    };
    let rig = rig_with(RecordingBroker::new(), vec![NodeOption::Limits(limits)]);
    let (alice, _) = rig.connect("alice-1", Some("alice"), None);
    let subscribe = |id: &str| Message { command: "subscribe".into(), identifier: id.into(), ..Default::default() };
    assert!(rig.node.try_subscribe(&alice.session, &subscribe("a")).is_ok(), "the token");
    let reason = DisconnectReason::ServerRestart.label();
    alice.session.disconnect_with_message(&DisconnectMessage::new(reason, true), reason);
    for id in ["b", "c", "d"] {
        assert_eq!(Some(Refusal::RateLimited), rig.node.try_subscribe(&alice.session, &subscribe(id)).err(), "{id}");
    }
}

/// Pins D-216 with D-200 and D-056: a ping costs nothing, also with a deep
/// value in a field it does not take (skipped without a deep-nesting
/// thread); a client message whose fields need a deeper decode than the
/// default decoder makes takes a command token before it is decoded on a
/// deep-nesting thread, which its command uses: a deep perform costs one
/// token, a deep ping one, and the ping's unused token does not pay for the
/// next command. Without a token a deep message is dropped before its
/// decode: no thread is started for it.
#[test]
fn deviation_d216_a_deep_message_takes_a_command_token_first() {
    const BURST: u32 = 3;
    let limits = Limits {
        max_subscriptions: None,
        commands: Some(Rate { interval: Duration::from_secs(3600), burst: BURST }),
        whispers: None,
    };
    let rig = rig_with(RecordingBroker::new(), vec![NodeOption::Limits(limits)]);
    let (alice, _) = rig.connect("alice-1", Some("alice"), None);
    let rate = limits.commands.expect("a command rate");
    let taken = || alice.session.limits().taken(Bucket::Command, rate, rig.clock.now());
    let deep_value = format!("{}{}", "[".repeat(5000), "]".repeat(5000));
    let nested = |field: &str| format!(r#"{{"command":"ping","{field}":{deep_value}}}"#);
    let threads = cabby_core::gojson::deep::threads_started_here;
    let read = |message: &str| {
        let _ = alice.session.read_message(message.as_bytes());
    };

    let started = threads();
    for ping in [r#"{"command":"ping"}"#.to_owned(), nested("x")].iter().cycle().take(100) {
        alice.session.read_message(ping.as_bytes()).expect("a ping");
    }
    assert_eq!((0, 0), (taken(), threads() - started), "pings are free");

    read(&format!(r#"{{"command":"message","identifier":"chat","data":{deep_value}}}"#));
    assert_eq!((1, 1), (taken(), threads() - started), "a deep perform costs one token");
    let deep = nested("data");
    read(&deep);
    assert_eq!((2, 2), (taken(), threads() - started), "a deep ping costs one token");
    read(r#"{"command":"message","identifier":"chat","data":"{}"}"#);
    assert_eq!(3, taken(), "a perform after a deep ping costs its own token");

    for _ in 0..200 {
        read(&deep);
    }
    assert_eq!((BURST, 2), (taken(), threads() - started), "deep messages without a token start no thread");
}

/// Pins D-145: a restored session counts as restored; a restore asked for
/// that does not happen (a session not in the cache, one disconnected
/// remotely) counts as failed, the client being authenticated instead; a
/// connection that asks for no restore counts nothing.
#[test]
fn deviation_d145_restores_are_counted() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    assert_eq!([0, 0], rig.restore_counters(), "no restore asked for");
    rig.drop_connection(&alice);

    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(is_restored(&first), "{first}");
    assert_eq!([1, 0], rig.restore_counters());

    let (_, first) = rig.connect("bob-1", Some("bob"), Some("expired"));
    assert_eq!(r#"{"type":"welcome","sid":"bob-1"}"#, first);
    assert_eq!([1, 1], rig.restore_counters(), "not in the cache");

    remote_disconnect(&rig, ALICE);
    restored.until_close();
    rig.await_teardown(&restored);
    let (_, first) = rig.connect("alice-3", Some("alice"), Some("alice-2"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3"}"#, first);
    assert_eq!([1, 2], rig.restore_counters(), "disconnected remotely");
}

/// Deviation D-084: after a remote disconnect, the disconnected session is
/// authenticated by the application instead of restored. Its cache entry is
/// rewritten marked unrecoverable, then deleted when it disconnects, as in
/// AnyCable 1.6.23; it is not touched.
#[test]
fn deviation_d084_a_remotely_disconnected_session_is_not_restored() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    let mut writes = rig.broker.writes_for("alice-1");

    remote_disconnect(&rig, ALICE);
    let frames = alice.until_close();
    assert!(frames.contains(&r#"{"type":"disconnect","reason":"remote","reconnect":true}"#.to_owned()), "{frames:?}");
    rig.await_teardown(&alice);
    writes.extend(["commit alice-1".to_owned(), "delete alice-1".to_owned()]);
    assert_eq!(writes, rig.broker.writes_for("alice-1"), "an unrecoverable commit and a delete, no touch");
    assert_eq!(None, rig.broker.restore_session("alice-1").unwrap(), "the entry is deleted");

    let (again, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(disconnection_message(UNAUTHORIZED_REASON, false), first);
    assert_eq!(2, rig.app.authentications(), "the application authenticates the reconnection");
    again.until_close();
    assert!(again.session.get_identifiers().is_empty());
    assert!(again.session.subscriptions().channels().is_empty());
}

/// Deviation D-084: a refused restore is an ordinary authentication: with
/// credentials, the client is welcome again, without the old session's
/// subscriptions.
#[test]
fn deviation_d084_a_refused_restore_falls_back_to_authentication() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    remote_disconnect(&rig, ALICE);
    alice.until_close();
    rig.await_teardown(&alice);

    let (again, first) = rig.connect("alice-2", Some("alice"), Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2"}"#, first);
    assert_eq!(2, rig.app.authentications());
    assert_eq!(ALICE, again.session.get_identifiers());
    assert!(again.session.subscriptions().channels().is_empty(), "nothing restored");
}

/// Pins D-194: an entry an earlier server wrote may hold a stream the pub/sub
/// now refuses: it is not restored, and the client connects afresh (the
/// application authenticates it) and subscribes again.
#[test]
fn deviation_d194_an_entry_holding_a_refused_stream_is_not_restored() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);
    crate::pubsub::refuse_stream(&rig.node, "stream:chat");

    let (again, first) = rig.connect("alice-2", Some("alice"), Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2"}"#, first);
    assert_eq!(2, rig.app.authentications(), "the application authenticates the reconnection");
    assert_eq!(ALICE, again.session.get_identifiers());
    assert!(again.session.subscriptions().channels().is_empty(), "nothing restored");
    assert_eq!(0, rig.broker.stream_refs("stream:chat"), "the refused stream is not subscribed to");
    assert_eq!([0, 1], rig.restore_counters());
}

/// Deviation D-084: a session that was already offline when the remote
/// disconnect arrived is not restored either.
#[test]
fn deviation_d084_an_offline_session_is_not_restored_after_a_remote_disconnect() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    remote_disconnect(&rig, ALICE);

    let (_, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(2, rig.app.authentications());
}

/// Deviation D-084 concerns the disconnected identifiers only: after a
/// network drop, and after a remote disconnect of someone else, sessions are
/// restored as before.
#[test]
fn deviation_d084_other_sessions_are_restored() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    remote_disconnect(&rig, r#"{"user":"bob"}"#);

    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(1, rig.app.authentications());
    assert_eq!(ALICE, restored.session.get_identifiers());
}

/// Deviation D-084: a session of the same identifiers authenticated after the
/// remote disconnect is cached and restored as usual; the earlier one still
/// is not.
#[test]
fn deviation_d084_a_session_authenticated_afterwards_is_restored() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);
    remote_disconnect(&rig, ALICE);

    rig.clock.advance(Duration::from_secs(2));
    let later = alice_subscribed(&rig, "alice-3");
    rig.drop_connection(&later);

    let (restored, first) = rig.connect("alice-4", None, Some("alice-3"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-4","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!(2, rig.app.authentications());

    // The restored session keeps its authentication time: it is cached and
    // restored again.
    rig.drop_connection(&restored);
    let (_, first) = rig.connect("alice-5", None, Some("alice-4"));
    assert!(is_restored(&first), "{first}");

    let (_, first) = rig.connect("alice-6", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(3, rig.app.authentications());
}

/// Deviation D-084: an entry that a broker still returns just after its TTL
/// (the memory broker until its next sweep) is refused too: the record lasts
/// longer than the sessions TTL.
#[test]
fn deviation_d084_an_entry_read_just_after_its_ttl_is_refused() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);
    remote_disconnect(&rig, ALICE);

    // The memory broker here never sweeps (it is not started): the entry stays
    // readable past its TTL.
    rig.clock.advance(SESSIONS_TTL + Duration::from_secs(1));
    let (_, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(2, rig.app.authentications());
}

/// Deviation D-084: the record of a remote disconnect expires the sessions TTL
/// plus a margin after it, when every entry written before it is gone (the
/// memory broker here keeps them, as it is not started). The broker's record
/// lasts as long (`revocation_ttl`): it is dropped here when it expires.
#[test]
fn deviation_d084_the_record_expires_after_the_sessions_ttl_and_a_margin() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);
    remote_disconnect(&rig, ALICE);
    test_support::wait_until("the broker's record", || rig.broker.kept_revocation(ALICE).is_some());

    let kept = SESSIONS_TTL + super::revocations::EXPIRY_MARGIN;
    rig.clock.advance(kept - Duration::from_secs(1));
    let (_, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");

    rig.clock.advance(Duration::from_secs(1));
    lock(&rig.broker.revocations).clear();
    let (_, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert!(is_restored(&first), "{first}");
}

/// Pins D-213: a remote disconnect that arrives once the application has
/// accepted a connection, while the node handles the reply (here, as it
/// publishes the reply's broadcast), closes the session after its welcome,
/// with one disconnect message, and the session gets its Disconnect call.
#[test]
fn deviation_d213_a_remote_disconnect_while_the_reply_is_handled_follows_the_welcome() {
    let rig = rig();
    *lock(&rig.app.connect_broadcasts) =
        vec![StreamMessage { stream: "news".into(), data: "{}".into(), ..Default::default() }];
    let alice = rig.client("alice-1", Some("alice"), None);
    let (node, session) = (Arc::downgrade(&rig.node), alice.session.clone());
    *lock(&rig.broker.on_broadcast) = Some(Box::new(move || {
        let node = node.upgrade().expect("the node");
        node.remote_disconnect(&RemoteDisconnectMessage { identifier: ALICE.into(), reconnect: true });
        // A session the hub has by now is disconnected, and let go, by one of
        // its workers.
        if node.size() > 0 {
            test_support::wait_until("the hub's disconnect", || session.is_closed() && node.size() == 0);
        }
    }));
    rig.node.authenticate(&alice.session, &[]).expect("authenticate");

    rig.await_teardown(&alice);
    let welcome = alice.session.sign_welcome(r#"{"type":"welcome","sid":"alice-1"}"#);
    assert_eq!(vec![welcome, disconnection_message("remote", true)], alice.until_close());
    assert!(alice.frames.try_iter().all(|f| f.starts_with("close ")), "one disconnect message");
}

/// Deviation D-084: a remote disconnect that the hub carries out on a
/// session closed already, but not yet let go, sends nothing, but still
/// marks its cache entry unrecoverable.
#[test]
fn deviation_d084_a_remote_disconnect_of_a_closed_session_marks_its_entry() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    alice.next();
    assert!(alice.session.close());
    let msg = cabby_core::common::EncodedMessage::Disconnect(DisconnectMessage::new("remote", true));
    let hub_session: &dyn cabby_core::hub::HubSession = alice.session.as_ref();
    hub_session.disconnect_with_message(&cabby_core::hub::EncodedMessage::new(msg), "remote");

    rig.await_teardown(&alice);
    assert!(alice.frames.try_iter().all(|f| f.starts_with("close ")), "no disconnect message");
    let (again, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    again.until_close();
}

/// Pins D-215: a cache write that raced with a remote disconnect makes
/// the node keep its record longer than the entry written; the node writes
/// the remote disconnect to the broker again then, so the broker's record
/// lasts as long, even when the write reached the broker past the margin.
#[test]
fn deviation_d215_a_racing_write_keeps_the_brokers_record_as_long() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    let (node, clock) = (Arc::downgrade(&rig.node), rig.clock.clone());
    *lock(&rig.broker.on_commit) = Some(Box::new(move || {
        node.upgrade()
            .expect("the node")
            .remote_disconnect(&RemoteDisconnectMessage { identifier: ALICE.into(), reconnect: true });
        clock.advance(super::revocations::EXPIRY_MARGIN + Duration::from_secs(1));
    }));
    let news = Message { command: "subscribe".into(), identifier: "news".into(), ..Default::default() };
    let _ = rig.node.subscribe(&alice.session, &news);

    test_support::wait_until("the broker's record, written again", || {
        rig.broker.revocation_writes.load(Ordering::SeqCst) == 2
    });
    assert_eq!(Some(UNIX_START_MICROS), rig.broker.kept_revocation(ALICE), "the time of the remote disconnect");
}

/// Pins D-215: a remote disconnect that the broker fails to keep is
/// written again once; when that fails too, it counts in
/// `failed_revocation_writes_total`.
#[test]
fn deviation_d215_a_failed_revocation_write_is_retried_once_and_counted() {
    let rig = rig();
    rig.broker.failing_revocation_writes.store(1, Ordering::SeqCst);
    remote_disconnect(&rig, ALICE);
    test_support::wait_until("the broker's record", || rig.broker.kept_revocation(ALICE).is_some());
    assert_eq!(0, rig.metrics.counter(METRICS_FAILED_REVOCATION_WRITES).expect("registered").value());

    let bob = r#"{"user":"bob"}"#;
    rig.broker.failing_revocation_writes.store(2, Ordering::SeqCst);
    remote_disconnect(&rig, bob);
    test_support::wait_until("the failure counted", || {
        rig.metrics.counter(METRICS_FAILED_REVOCATION_WRITES).is_some_and(|c| c.value() == 1)
    });
    assert_eq!(0, rig.broker.failing_revocation_writes.load(Ordering::SeqCst), "written twice");
    assert_eq!(None, rig.broker.kept_revocation(bob));
}

/// Deviation D-215 for a remote disconnect that an endpoint answers for: a
/// failed write to the broker is made once more before the answer, and one
/// that fails twice is counted, and answered 503 (D-084).
#[test]
fn deviation_d215_an_acknowledged_revocation_write_is_retried_once_and_counted() {
    let rig = rig();
    let failed = || rig.metrics.counter(METRICS_FAILED_REVOCATION_WRITES).expect("registered").value();
    rig.broker.failing_revocation_writes.store(1, Ordering::SeqCst);
    assert_eq!(Ok(()), rig.node.handle_acknowledged_broadcast(&disconnect_payload(ALICE)));
    assert_eq!(Some(0), rig.broker.kept_revocation(ALICE).map(|_| failed()), "kept, nothing counted");
    // The server's own write, as it handles the command, made too.
    test_support::wait_until("written again", || rig.broker.revocation_writes.load(Ordering::SeqCst) == 2);

    let bob = r#"{"user":"bob"}"#;
    rig.broker.failing_revocation_writes.store(2, Ordering::SeqCst);
    let answer = rig.node.handle_acknowledged_broadcast(&disconnect_payload(bob)).map_err(|e| e.status());
    assert_eq!((Err(503), 1), (answer, failed()));
}

/// Deviation D-084: a remote disconnect that arrives while a restore is
/// fetching the entry refuses that restore too.
#[test]
fn deviation_d084_a_remote_disconnect_during_a_restore_refuses_it() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let node = Arc::downgrade(&rig.node);
    *lock(&rig.broker.on_restore) = Some(Box::new(move || {
        let node = node.upgrade().expect("the node");
        node.remote_disconnect(&RemoteDisconnectMessage { identifier: ALICE.into(), reconnect: true });
    }));

    let (again, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(2, rig.app.authentications());
    again.until_close();
    assert_eq!(0, rig.node.size(), "nothing left in the hub");
}

/// Deviation D-084: once its identifiers are disconnected remotely, an
/// earlier session writes nothing to the cache, however late the write comes
/// (a command that finished after the disconnect, a keepalive); a session
/// authenticated afterwards writes as usual.
#[test]
fn deviation_d084_earlier_sessions_leave_their_entries_as_they_are() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    remote_disconnect(&rig, ALICE);
    alice.until_close();
    rig.await_teardown(&alice);

    rig.clock.advance(Duration::from_secs(2));
    rig.node.write_session_cache(&alice.session, || panic!("a late write of the disconnected session"));

    let later = alice_subscribed(&rig, "alice-2");
    let written = AtomicBool::new(false);
    rig.node.write_session_cache(&later.session, || written.store(true, Ordering::SeqCst));
    assert!(written.load(Ordering::SeqCst));
}

/// Authenticates `client` on `pool`.
fn authenticate_on(pool: &super::tasks::TestPool, rig: &Rig, client: &Client) {
    let (node, session) = (rig.node.clone(), client.session.clone());
    pool.execute(Box::new(move || {
        node.authenticate(&session, &[]).expect("authenticate");
    }));
}

/// D-036: commands waiting for the broker give their command pool seat up,
/// as commands waiting for an RPC call do. With more sessions committing to
/// a broker that does not answer than there are seats, a session that needs
/// no broker is welcomed at once; the others finish once the broker answers.
#[test]
fn deviation_d036_commits_waiting_for_the_broker_leave_their_seats_to_other_sessions() {
    let rig = rig();
    let pool = super::tasks::TestPool::new("test-broker-seats", 2);
    rig.broker.stall();
    let cached: Vec<Client> = (0..3).map(|i| rig.client(&format!("cached-{i}"), Some("alice"), None)).collect();
    for client in &cached {
        authenticate_on(&pool, &rig, client);
    }
    rig.broker.wait_stalled(2);

    let plain = rig.plain_client("plain", "bob");
    authenticate_on(&pool, &rig, &plain);
    let welcome = plain.frames.recv_timeout(Duration::from_secs(2));
    rig.broker.resume();

    assert_eq!(
        Ok(r#"{"type":"welcome","sid":"plain"}"#.to_owned()),
        welcome,
        "the plain session waited for the broker"
    );
    for (i, client) in cached.iter().enumerate() {
        assert_eq!(client.session.sign_welcome(&format!(r#"{{"type":"welcome","sid":"cached-{i}"}}"#)), client.next());
    }
    let deadline = Instant::now() + WAIT;
    while (0..3).any(|i| rig.broker.commits_for(&format!("cached-{i}")) == 0) {
        assert!(Instant::now() < deadline, "every session is committed once the broker answers");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(0, rig.broker.commits_for("plain"));
}

/// A session's commands still run one at a time and in order while one of
/// them waits for the broker (its commit): the next one starts once the
/// commit is written.
#[test]
fn a_sessions_next_command_waits_for_its_commit() {
    let rig = rig();
    let (alice, _) = rig.connect("alice-1", Some("alice"), None);
    rig.broker.stall();
    let reader = Arc::new(alice.session.reader(Box::new(|| {})));
    for channel in ["a", "b"] {
        let msg = format!(r#"{{"command":"subscribe","identifier":"{channel}"}}"#);
        reader.message(bytes::Bytes::from(msg), Box::new(()));
    }
    rig.broker.wait_stalled(1);
    assert_eq!(r#"{"identifier":"a","type":"confirm_subscription"}"#, alice.next());
    assert!(alice.frames.recv_timeout(Duration::from_millis(200)).is_err(), "b ran while a's commit waited");

    rig.broker.resume();
    assert_eq!(r#"{"identifier":"b","type":"confirm_subscription"}"#, alice.next());
    let deadline = Instant::now() + WAIT;
    while rig.broker.commits_for("alice-1") < 3 {
        assert!(Instant::now() < deadline, "committed after authentication and after each subscription");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A session cache touch that waits for the broker delays no other timer: the
/// other sessions' pings due at the same time are sent, and the touch is
/// written once the broker answers.
#[test]
fn a_touch_waiting_for_the_broker_delays_no_ping() {
    let rig = rig();
    let _alice = rig.connect("alice-1", Some("alice"), None);
    // Bob's first ping comes within [50 s, 150 s), with alice's touch.
    let bob = rig.client_with("bob-1", Some("bob"), vec![SessionOption::PingInterval(Duration::from_secs(100))]);
    rig.node.authenticate(&bob.session, &[]).expect("authenticate");
    assert_eq!(r#"{"type":"welcome","sid":"bob-1"}"#, bob.next());
    rig.broker.stall();

    let clock = rig.clock.clone();
    let advancing = std::thread::spawn(move || clock.advance(SESSIONS_TTL / 2));
    let ping = bob.frames.recv_timeout(Duration::from_secs(2));
    let deadline = Instant::now() + Duration::from_secs(2);
    while !advancing.is_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let timers_ran = advancing.is_finished();
    rig.broker.resume();
    advancing.join().expect("the timers ran");

    assert!(ping.as_deref().is_ok_and(|p| p.contains(r#""type":"ping""#)), "bob's ping: {ping:?}");
    assert!(timers_ran, "the timers waited for the touch");
    rig.broker.wait_for_write("touch alice-1");
}

/// A batch of touches whose broker call panics stops no later touch: the
/// session's next keepalive touch is sent.
#[test]
fn touches_go_on_after_a_broker_call_panics() {
    let rig = rig();
    let _alice = rig.connect("alice-1", Some("alice"), None);
    rig.broker.panic_next_batch.store(true, Ordering::SeqCst);
    rig.clock.advance(SESSIONS_TTL / 2);
    let deadline = Instant::now() + WAIT;
    while rig.broker.panic_next_batch.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "the first touch was not sent");
        std::thread::sleep(Duration::from_millis(2));
    }

    rig.clock.advance(SESSIONS_TTL / 2);
    rig.broker.wait_for_write("touch alice-1");
    assert_eq!(vec![vec!["alice-1".to_owned()]], *lock(&rig.broker.batches));
}

/// A batch of touches returns the broker's failures, which the sender logs.
#[test]
fn a_batch_of_touches_returns_the_failures() {
    let rig = rig();
    let (alice, _) = rig.connect("alice-1", Some("alice"), None);
    rig.broker.fail_touches.store(true, Ordering::SeqCst);

    let failures = rig.node.clone().touch_sessions(&[Arc::clone(&alice.session)]).expect_err("the touch fails");

    assert_eq!((1, "no answer"), (failures.failed, failures.first.message.as_str()));
}

/// Two cached sessions: alice, whose keepalive touch comes first, and bob,
/// whose touch comes 10 s later.
fn alice_then_bob(rig: &Rig) -> (Client, Client) {
    let (alice, _) = rig.connect("alice-1", Some("alice"), None);
    rig.clock.advance(Duration::from_secs(10));
    let (bob, _) = rig.connect("bob-1", Some("bob"), None);
    (alice, bob)
}

/// A keepalive touch queued for a session that disconnects before the
/// sender thread takes it is not sent: the sender is busy with an earlier
/// batch (the broker does not answer) while bob's touch waits behind it and
/// bob disconnects.
#[test]
fn a_queued_touch_of_a_session_that_disconnected_is_not_sent() {
    let rig = rig();
    let (_alice, bob) = alice_then_bob(&rig);
    rig.broker.stall();
    rig.clock.advance(SESSIONS_TTL / 2 - Duration::from_secs(10));
    rig.broker.wait_stalled(1);
    rig.clock.advance(Duration::from_secs(10));

    // Bob's disconnect writes his entry itself, which waits for the broker.
    let session = bob.session.clone();
    let leaving = std::thread::spawn(move || session.disconnect("", CLOSE_ABNORMAL_CLOSURE));
    let deadline = Instant::now() + WAIT;
    while !bob.session.is_closed() {
        assert!(Instant::now() < deadline, "bob closes");
        std::thread::yield_now();
    }
    rig.broker.resume();
    leaving.join().expect("bob disconnects");
    rig.await_teardown(&bob);

    rig.broker.wait_for_write("touch alice-1");
    assert!(rig.broker.batch_touched("alice-1"));
    assert!(!rig.broker.batch_touched("bob-1"), "bob's queued touch was sent: {:?}", lock(&rig.broker.batches));
    // The disconnect writes bob's entry again (released for a later restore) rather than touching it.
    assert!(!rig.broker.writes_for("bob-1").iter().any(|w| w.starts_with("touch ")), "no touch of bob's entry");
    assert!(rig.broker.writes_for("bob-1").contains(&"commit bob-1".to_owned()), "the disconnect's own write");
}

/// Deviation D-084: a keepalive touch queued before a remote disconnect of
/// the session's identifiers is not sent: the check runs when the batch is
/// sent.
#[test]
fn deviation_d084_a_touch_queued_before_a_remote_disconnect_is_not_sent() {
    let rig = rig();
    let (_alice, bob) = alice_then_bob(&rig);
    rig.broker.stall();
    rig.clock.advance(SESSIONS_TTL / 2 - Duration::from_secs(10));
    rig.broker.wait_stalled(1);
    rig.clock.advance(Duration::from_secs(10));

    remote_disconnect(&rig, r#"{"user":"bob"}"#);
    rig.broker.resume();
    bob.until_close();
    rig.await_teardown(&bob);

    rig.broker.wait_for_write("touch alice-1");
    assert!(!rig.broker.batch_touched("bob-1"), "{:?}", lock(&rig.broker.batches));
    assert!(!rig.broker.writes_for("bob-1").iter().any(|w| w.starts_with("touch ")), "no touch of bob's entry at all");
}

/// A session is restored from its id once: a later connection that presents
/// the same id gets an ordinary new session, also after the restored session
/// has gone.
#[test]
fn a_session_is_restored_once() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(is_restored(&first), "{first}");
    assert_eq!([1, 0], rig.restore_counters());
    rig.drop_connection(&restored);

    let (again, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(disconnection_message(UNAUTHORIZED_REASON, false), first);
    assert_eq!(2, rig.app.authentications(), "the application authenticates the connection");
    again.until_close();
    assert!(again.session.subscriptions().channels().is_empty());
    assert_eq!([1, 1], rig.restore_counters());

    let (_, first) = rig.connect("alice-4", None, Some("alice-2"));
    assert!(is_restored(&first), "the restored session's own id restores it: {first}");
    assert_eq!([2, 1], rig.restore_counters());
}

/// Two connections that present one id at the same moment: one restores the
/// session, the other gets an ordinary new session; each counts once.
#[test]
fn two_restores_of_one_session_at_the_same_moment_restore_it_once() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let clients = [rig.client("alice-2", None, Some("alice-1")), rig.client("alice-3", None, Some("alice-1"))];
    let barrier = std::sync::Barrier::new(clients.len());
    let firsts: Vec<String> = std::thread::scope(|scope| {
        let workers: Vec<_> = clients
            .iter()
            .map(|client| {
                let (node, barrier, session) = (&rig.node, &barrier, &client.session);
                scope.spawn(move || {
                    barrier.wait();
                    node.authenticate(session, &[]).expect("authenticate");
                })
            })
            .collect();
        workers.into_iter().for_each(|w| w.join().expect("a connection"));
        clients.iter().map(Client::next).collect()
    });
    assert_eq!(1, firsts.iter().filter(|f| is_restored(f)).count(), "{firsts:?}");
    assert_eq!(1, firsts.iter().filter(|f| **f == disconnection_message(UNAUTHORIZED_REASON, false)).count());
    assert_eq!(2, rig.app.authentications());
    assert_eq!([1, 1], rig.restore_counters());
}

/// With a store of the server's own (the SQLite broker's file), an entry
/// written while the session was connected to an earlier run of the server
/// (one that was killed, so its sessions never disconnected) is restored.
#[test]
fn an_entry_left_connected_by_an_earlier_run_of_the_server_is_restored() {
    let broker = RecordingBroker::new();
    let (earlier, now) = (rig_on(broker.clone()), rig_on(broker));
    let _alice = alice_subscribed(&earlier, "alice-1");

    let (restored, first) = now.connect("alice-2", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!([1, 0], now.restore_counters());
}

/// A disconnect after the move cannot overwrite the tombstone.
#[test]
fn a_session_disconnecting_meanwhile_is_restored() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    let leaving = alice.session.clone();
    // Runs after the move while the previous connection is still open.
    *lock(&rig.broker.on_restore) = Some(Box::new(move || leaving.disconnect("", CLOSE_ABNORMAL_CLOSURE)));

    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!([1, 0], rig.restore_counters());
}

/// A disconnect waits for the in-flight commit and writes the last state.
#[test]
fn a_disconnect_serializes_its_final_write_with_a_commit_in_flight() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    let (held, holding) = channel();
    let (release, released) = channel::<()>();
    *lock(&rig.broker.on_commit) = Some(Box::new(move || {
        held.send(()).expect("the test waits");
        released.recv_timeout(WAIT).expect("the test releases the commit");
    }));
    let commits = rig.broker.commits_for("alice-1");

    let (node, session) = (rig.node.clone(), alice.session.clone());
    let news = Message { command: "subscribe".into(), identifier: "news".into(), ..Default::default() };
    let subscribing = std::thread::spawn(move || node.subscribe(&session, &news).map(|_| ()));
    holding.recv_timeout(WAIT).expect("the subscription's commit is on its way");
    let session = alice.session.clone();
    let leaving = std::thread::spawn(move || session.disconnect("", CLOSE_ABNORMAL_CLOSURE));
    let deadline = Instant::now() + Duration::from_millis(200);
    while Instant::now() < deadline {
        assert_eq!(commits, rig.broker.commits_for("alice-1"), "the disconnect wrote before the command's commit");
        std::thread::sleep(Duration::from_millis(5));
    }
    release.send(()).expect("the commit waits");
    subscribing.join().expect("subscribed").expect("subscribe");
    leaving.join().expect("disconnected");
    rig.await_teardown(&alice);

    assert_eq!(commits + 2, rig.broker.commits_for("alice-1"));
    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(is_restored(&first), "{first}");
    let mut channels = restored.session.subscriptions().channels();
    channels.sort();
    assert_eq!(vec!["chat", "news"], channels);
}

/// Waits until `done` holds, for at most 5 s (here: the node writes again
/// on the command pool).
pub(crate) fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// A failed final write does not prevent a restore of the last snapshot.
#[test]
fn a_failed_disconnect_write_does_not_block_restore() {
    for stored in [false, true] {
        let rig = rig();
        let alice = alice_subscribed(&rig, "alice-1");
        rig.broker.fail_commits(&[stored]);
        rig.drop_connection(&alice);
        let (_, first) = rig.connect("alice-2", None, Some("alice-1"));
        assert!(is_restored(&first));
        rig.clock.advance(Duration::from_secs(1));
        assert_eq!(None, rig.broker.restore_session("alice-1").unwrap());
    }
}

/// Losing the new connection before its welcome still consumes the token.
#[test]
fn a_restore_whose_client_leaves_before_its_welcome_consumes_the_token() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let leaving = rig.client("alice-2", None, Some("alice-1"));
    let session = leaving.session.clone();
    // Runs once the entry is taken.
    *lock(&rig.broker.on_restore) = Some(Box::new(move || session.disconnect("", CLOSE_ABNORMAL_CLOSURE)));
    assert_eq!(None, rig.node.authenticate(&leaving.session, &[]).expect("authenticate"));
    assert_eq!(1, rig.app.authentications(), "alice's own only: the client has gone");

    let (_, first) = rig.connect("alice-3", Some("alice"), Some("alice-1"));
    assert!(!is_restored(&first));
    assert_eq!([0, 1], rig.restore_counters());
}

/// Alice connects and subscribes to `chat`, where she holds presence in
/// `stream:chat`, and her connection drops: her entry under `alice-1` keeps
/// that presence stream.
fn alice_present_and_gone(rig: &Rig) {
    let alice = alice_subscribed(rig, "alice-1");
    let state = StringMap::from([(PRESENCE_STREAM_STATE.to_owned(), "stream:chat".to_owned())]);
    alice.session.update_env(&mut |env| env.merge_channel_state("chat", &state));
    rig.drop_connection(&alice);
}

/// A disconnect during the presence move leaves neither credential usable.
#[test]
fn a_restore_whose_client_leaves_while_its_presence_moves_consumes_the_token() {
    let rig = rig();
    alice_present_and_gone(&rig);

    let leaving = rig.client("alice-2", None, Some("alice-1"));
    let session = leaving.session.clone();
    *lock(&rig.broker.on_presence_restore) = Some(Box::new(move || session.disconnect("", CLOSE_ABNORMAL_CLOSURE)));
    assert_eq!(None, rig.node.authenticate(&leaving.session, &[]).expect("authenticate"));
    assert_eq!([0, 0], rig.restore_counters(), "a client that left is not counted");
    assert_eq!(None, rig.broker.restore_session("alice-2").expect("a read"), "an entry under the unsent id");

    let (_, first) = rig.connect("alice-3", Some("alice"), Some("alice-1"));
    assert!(!is_restored(&first));
    assert_eq!([0, 1], rig.restore_counters());
}

/// A client whose connection closes while its restored session is
/// registered but not yet welcomed (here while its presence moves) comes
/// back with the same id: the session is detached as any session that goes,
/// but the application gets no Disconnect call for it, and its disconnect
/// writes no entry under the id the client never got. Before, the
/// application got a Disconnect call for a client that comes back.
#[test]
fn a_restore_whose_connection_closes_before_its_welcome_makes_no_disconnect_call() {
    let rig = rig();
    alice_present_and_gone(&rig);

    let leaving = rig.client("alice-2", None, Some("alice-1"));
    let session = leaving.session.clone();
    // As the end of the connection's reading does.
    *lock(&rig.broker.on_presence_restore) =
        Some(Box::new(move || session.disconnect_now("Read closed", CLOSE_NORMAL_CLOSURE)));
    assert_eq!(None, rig.node.authenticate(&leaving.session, &[]).expect("authenticate"));
    rig.assert_unwelcomed();
    assert_eq!(Vec::<String>::new(), rig.broker.writes_for("alice-2"), "an entry under the unsent id");

    let (_, first) = rig.connect("alice-3", Some("alice"), Some("alice-1"));
    assert!(!is_restored(&first));
    assert_eq!([0, 1], rig.restore_counters());
}

/// Deviation D-084: a restore whose client leaves before its welcome does
/// not give back the entry of identifiers disconnected remotely meanwhile.
/// The session, closed before its welcome, makes no Disconnect call either.
#[test]
fn deviation_d084_a_restore_left_after_a_remote_disconnect_does_not_give_the_entry_back() {
    let rig = rig();
    alice_present_and_gone(&rig);

    let leaving = rig.client("alice-2", None, Some("alice-1"));
    let detached = rig.watch_detach(&leaving.session);
    let (node, session) = (Arc::downgrade(&rig.node), leaving.session.clone());
    *lock(&rig.broker.on_presence_restore) = Some(Box::new(move || {
        node.upgrade()
            .expect("the node")
            .remote_disconnect(&RemoteDisconnectMessage { identifier: ALICE.into(), reconnect: true });
        session.disconnect("", CLOSE_ABNORMAL_CLOSURE);
    }));
    assert_eq!(None, rig.node.authenticate(&leaving.session, &[]).expect("authenticate"));
    assert_eq!(None, rig.broker.restore_session("alice-1").expect("a read"), "the entry was given back");
    rig.assert_unwelcomed_after(&detached);

    let (_, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(2, rig.app.authentications(), "the application authenticates the connection");
}

/// A client counts as welcomed once its welcome is queued on its connection,
/// the last point the server knows of: a connection that drops right after
/// (here while the restored session's entry is being written) has used the
/// old id, and the new one restores the session.
#[test]
fn a_restore_whose_client_leaves_after_its_welcome_is_queued_restores_under_the_new_id() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let leaving = rig.client("alice-2", None, Some("alice-1"));
    let session = leaving.session.clone();
    // The restored session's commit, which follows its welcome.
    *lock(&rig.broker.on_commit) = Some(Box::new(move || {
        let closing = session.clone();
        std::thread::spawn(move || closing.disconnect("", CLOSE_ABNORMAL_CLOSURE));
        eventually("the session closes", || session.is_closed());
    }));
    let res = rig.node.authenticate(&leaving.session, &[]).expect("authenticate");
    assert_eq!(Status::Success, res.expect("restored").status);
    assert_eq!(
        leaving.session.sign_welcome(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#),
        leaving.next()
    );
    rig.await_teardown(&leaving);
    assert_eq!([1, 0], rig.restore_counters());

    let (_, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert!(!is_restored(&first), "the old id was used: {first}");
    let (restored, first) = rig.connect("alice-4", None, Some("alice-2"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-4","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
}

/// A transport that queues frames without blocking, as the WebSocket
/// connection does, and holds a welcome on its way to the queue until the
/// test lets it through.
#[derive(Default)]
struct HeldWelcome {
    /// Whether a welcome is on its way, whether it may pass, whether it was queued.
    state: Mutex<(bool, bool, bool)>,
    changed: Condvar,
}

impl HeldWelcome {
    fn wait_for_welcome(&self) {
        let st = lock(&self.state);
        let (st, _) = self.changed.wait_timeout_while(st, WAIT, |(arrived, _, _)| !*arrived).unwrap();
        assert!(st.0, "no welcome");
    }

    fn let_through(&self) {
        lock(&self.state).1 = true;
        self.changed.notify_all();
    }

    fn queued(&self) -> bool {
        lock(&self.state).2
    }
}

impl Connection for HeldWelcome {
    fn write(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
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
    fn nonblocking(&self) -> bool {
        true
    }
    fn try_write_frame(&self, frame: &Arc<SentFrame>, _timeout: Duration) -> Result<bool, ConnectionError> {
        let welcome = serde_json::from_slice::<Value>(&frame.payload).is_ok_and(|v| v["type"] == "welcome");
        if welcome {
            let mut st = lock(&self.state);
            st.0 = true;
            self.changed.notify_all();
            while !st.1 {
                st = self.changed.wait(st).unwrap_or_else(PoisonError::into_inner);
            }
            st.2 = true;
        }
        Ok(true)
    }
}

/// A restored session whose client leaves while its welcome is on its way
/// to the connection: the disconnect's write of the entry waits until the
/// welcome is queued, so it comes after the welcome, never instead of one,
/// and the session is restored under the new id. Before, the welcome was
/// queued after the entry's lock was let go, and the disconnect wrote the
/// entry in between.
#[test]
fn a_disconnect_while_the_welcome_of_a_restore_is_queued_writes_the_entry_after_it() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let conn = Arc::new(HeldWelcome::default());
    let session =
        Session::new(&rig.node, conn.clone(), "/cable", None, "alice-2", cached_opts(Some(&rig.credential("alice-1"))));
    lock(&rig.broker.credentials).insert("alice-2".into(), session.signed_sid());
    let restore = {
        let (node, session) = (rig.node.clone(), session.clone());
        std::thread::spawn(move || node.authenticate(&session, &[]).map(|res| res.map(|res| res.status)))
    };
    conn.wait_for_welcome();
    let leaving = {
        let session = session.clone();
        std::thread::spawn(move || session.disconnect("", CLOSE_ABNORMAL_CLOSURE))
    };
    // The disconnect cannot finish while the welcome is on its way. (Before,
    // it did at once; the wait bounds that case.)
    let early = rig.teardowns.recv_timeout(Duration::from_millis(200)).ok();
    assert_eq!(None, early, "the disconnect wrote the entry before the welcome was queued");

    conn.let_through();
    assert_eq!(Ok(Some(Status::Success)), restore.join().expect("the restore"));
    leaving.join().expect("the disconnect");
    assert_eq!("alice-2", rig.teardowns.recv_timeout(WAIT).expect("a teardown"));
    assert!(conn.queued());
    assert_eq!([1, 0], rig.restore_counters());

    let (restored, first) = rig.connect("alice-3", None, Some("alice-2"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
}

/// A session that closes while its subscription is written to the cache
/// (before the presence its `subscribe` carries is joined) joins no presence:
/// no member is added for a session that is gone.
#[test]
fn a_session_that_closes_while_it_subscribes_joins_no_presence() {
    let rig = rig();
    let (alice, _) = rig.connect("alice-1", Some("alice"), None);
    let state = StringMap::from([(PRESENCE_STREAM_STATE.to_owned(), "stream:chat".to_owned())]);
    alice.session.update_env(&mut |env| env.merge_channel_state("chat", &state));
    let session = alice.session.clone();
    // The subscription's commit, which comes before the presence join.
    *lock(&rig.broker.on_commit) = Some(Box::new(move || {
        let closing = session.clone();
        std::thread::spawn(move || closing.disconnect("", CLOSE_ABNORMAL_CLOSURE));
        eventually("the session closes", || session.is_closed());
    }));

    let msg = Message {
        command: "subscribe".into(),
        identifier: "chat".into(),
        presence: Some(PresenceEvent { id: "alice".into(), ..Default::default() }),
        ..Default::default()
    };
    rig.node.subscribe(&alice.session, &msg).expect("subscribe");
    rig.await_teardown(&alice);
    assert_eq!(0, rig.broker.presence_info("stream:chat", None).expect("presence info").total);
}

/// A non-blocking transport that takes no frame (a client that reads
/// nothing): the session's frames wait in its queue.
struct Refusing;

impl Connection for Refusing {
    fn write(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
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
    fn nonblocking(&self) -> bool {
        true
    }
    fn try_write_frame(&self, _frame: &Arc<SentFrame>, _timeout: Duration) -> Result<bool, ConnectionError> {
        Ok(false)
    }
}

/// A full queue leaves no entry under the unsent ID. The next connection authenticates.
#[test]
fn a_restore_whose_welcome_the_queue_refuses_consumes_the_token() {
    let rig = rig();
    alice_present_and_gone(&rig);

    let mut opts = cached_opts(Some(&rig.credential("alice-1")));
    opts.push(SessionOption::MaxPendingSize(1));
    let slow = Session::new(&rig.node, Arc::new(Refusing), "/cable", None, "alice-2", opts);
    let detached = rig.watch_detach(&slow);
    let session = slow.clone();
    // Frames ahead of the welcome, while the presence moves: the transport
    // keeps the first, the second waits in the queue.
    *lock(&rig.broker.on_presence_restore) = Some(Box::new(move || {
        session.send_json_transmission(r#"{"type":"first"}"#);
        session.send_json_transmission(r#"{"type":"second"}"#);
    }));
    assert_eq!(None, rig.node.authenticate(&slow, &[]).expect("authenticate"));
    assert!(slow.is_closed());
    assert_eq!([0, 0], rig.restore_counters(), "a client that left is not counted");
    rig.assert_unwelcomed_after(&detached);

    let (_, first) = rig.connect("alice-3", Some("alice"), Some("alice-1"));
    assert!(!is_restored(&first));
    assert_eq!([0, 1], rig.restore_counters());
}

/// A connection whose writes fail (its client is gone); it tells whether it
/// was closed. Non-blocking, it refuses frames at once, as the WebSocket
/// connection does once it has failed.
#[derive(Default)]
struct Broken {
    closed: AtomicBool,
    nonblocking: bool,
}

impl Connection for Broken {
    fn write(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("write: broken pipe".into()))
    }
    fn write_binary(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
        self.write(msg, deadline)
    }
    fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
        Err(ConnectionError("write: broken pipe".into()))
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1006 (abnormal closure)".into()))
    }
    fn close(&self, _code: i32, _reason: &str) {
        self.closed.store(true, Ordering::SeqCst);
    }
    fn nonblocking(&self) -> bool {
        self.nonblocking
    }
}

/// A restore whose connection fails before the welcome (a frame queued while
/// the entry is taken cannot be written: the client is gone) leaves nothing
/// of the session on the server: the session is detached as any session
/// that goes (it leaves the hub, its streams are let go), but the
/// application gets no Disconnect call, and its client restores the session
/// with its previous id. Before 0.6.0, the session stayed registered, with
/// its streams, until the server stopped; 0.6.0 detached it with a
/// Disconnect call for a client that comes back.
#[test]
fn a_restore_whose_connection_fails_before_the_welcome_leaves_nothing_behind() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let conn = Arc::new(Broken::default());
    let session =
        Session::new(&rig.node, conn.clone(), "/cable", None, "alice-2", cached_opts(Some(&rig.credential("alice-1"))));
    lock(&rig.broker.credentials).insert("alice-2".into(), session.signed_sid());
    let (failing, closed) = (session.clone(), conn.clone());
    *lock(&rig.broker.on_restore) = Some(Box::new(move || {
        failing.send_json_transmission(r#"{"type":"early"}"#);
        eventually("the failed write closes the connection", || closed.closed.load(Ordering::SeqCst));
    }));
    assert_eq!(None, rig.node.authenticate(&session, &[]).expect("authenticate"));
    assert!(session.is_closed());
    rig.assert_unwelcomed();
    assert_eq!([0, 0], rig.restore_counters(), "a client that left is not counted");

    let (_, first) = rig.connect("alice-3", Some("alice"), Some("alice-1"));
    assert!(!is_restored(&first));
    assert_eq!([0, 1], rig.restore_counters());
}

/// A failed welcome consumes the old credential and leaves no new entry.
#[test]
fn a_restore_whose_welcome_the_connection_refuses_consumes_the_token() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let conn = Arc::new(Broken { nonblocking: true, ..Broken::default() });
    let session =
        Session::new(&rig.node, conn, "/cable", None, "alice-2", cached_opts(Some(&rig.credential("alice-1"))));
    // Detached by the restore or by the failed write's disconnect, whichever
    // comes first.
    let detached = rig.watch_detach(&session);
    assert_eq!(None, rig.node.authenticate(&session, &[]).expect("authenticate"));
    assert_eq!([0, 0], rig.restore_counters(), "a client that left is not counted");
    rig.assert_unwelcomed_after(&detached);

    let (_, first) = rig.connect("alice-3", Some("alice"), Some("alice-1"));
    assert!(!is_restored(&first));
    assert_eq!([0, 1], rig.restore_counters());
}

const SEC_MICROS: i64 = 1_000_000;

/// A remote disconnect of `identifiers` `secs` seconds after the clocks'
/// start, kept by the broker only (written by another server, or before a
/// restart).
fn kept_by_the_broker(rig: &Rig, identifiers: &str, secs: i64) {
    rig.broker.record_revocation(identifiers, UNIX_START_MICROS + secs * SEC_MICROS).unwrap();
}

/// Alice, authenticated `secs` seconds after the clocks' start, subscribed
/// and gone: her session `sid` is cached.
fn alice_gone_at(rig: &Rig, sid: &str, secs: u64) {
    rig.clock.advance(Duration::from_secs(secs));
    let alice = alice_subscribed(rig, sid);
    rig.drop_connection(&alice);
}

/// Pins D-084: node A holds a remote disconnect of Alice at t1, and the
/// broker a later one at t2 (another server's, written after A's). A session
/// of Alice authenticated between t1 and t2 is refused on A, whose own record
/// does not refuse it, and on B, which has no record of its own: the later
/// time decides. A session authenticated after t2 is restored on either.
#[test]
fn deviation_d084_a_later_remote_disconnect_kept_by_the_broker_refuses_the_restore() {
    let broker = RecordingBroker::new();
    let (a, b) = (rig_on(broker.clone()), rig_on(broker));
    remote_disconnect(&a, ALICE);
    alice_gone_at(&a, "alice-1", 3);
    alice_gone_at(&b, "alice-2", 3);
    kept_by_the_broker(&a, ALICE, 5);

    for (rig, prev_sid, sid) in [(&a, "alice-1", "alice-3"), (&b, "alice-2", "alice-4")] {
        let (again, first) = rig.connect(sid, Some("alice"), Some(prev_sid));
        assert_eq!(format!(r#"{{"type":"welcome","sid":"{sid}"}}"#), first, "authenticated again");
        assert!(again.session.subscriptions().channels().is_empty(), "nothing restored");
        assert_eq!([0, 1], rig.restore_counters());
    }

    // Past t2 and the clock margin.
    alice_gone_at(&a, "alice-5", 4);
    alice_gone_at(&b, "alice-6", 4);
    for (rig, prev_sid, sid) in [(&a, "alice-5", "alice-7"), (&b, "alice-6", "alice-8")] {
        let (_, first) = rig.connect(sid, None, Some(prev_sid));
        assert!(is_restored(&first), "{first}");
    }
}

/// Pins D-084: a restore that the node's own record refuses does not ask the
/// broker; one it does not refuse asks it once.
#[test]
fn deviation_d084_the_broker_is_asked_only_when_the_nodes_record_does_not_refuse() {
    let rig = rig();
    alice_gone_at(&rig, "alice-1", 0);
    remote_disconnect(&rig, ALICE);
    let (_, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(!is_restored(&first), "{first}");
    assert_eq!(0, rig.broker.revocation_reads.load(Ordering::SeqCst));

    alice_gone_at(&rig, "alice-3", 2);
    let (_, first) = rig.connect("alice-4", None, Some("alice-3"));
    assert!(is_restored(&first), "{first}");
    assert_eq!(1, rig.broker.revocation_reads.load(Ordering::SeqCst));
}

/// Pins D-084: a broker that cannot tell its remote disconnects refuses the
/// restore (fail closed): the client is authenticated instead, and the
/// failure counts with the reason `revocation_store`.
#[test]
fn deviation_d084_a_broker_that_cannot_tell_refuses_the_restore_and_counts_it() {
    let rig = rig();
    alice_gone_at(&rig, "alice-1", 0);
    rig.broker.fail_revocations.store(true, Ordering::SeqCst);

    let (again, first) = rig.connect("alice-2", Some("alice"), Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2"}"#, first);
    assert_eq!(ALICE, again.session.get_identifiers());
    assert!(again.session.subscriptions().channels().is_empty(), "nothing restored");
    assert_eq!(2, rig.app.authentications());
    assert_eq!([0, 1], rig.restore_counters());
    let reason = rig.metrics.counter(METRICS_FAILED_RESTORES_REVOCATION_STORE).expect("registered");
    assert_eq!(1, reason.value());
}

/// Pins D-084: an entry taken and then refused for a remote disconnect the
/// broker keeps is consumed: the client gets a new session, and the
/// previous id restores nothing later, even once the broker no longer
/// refuses it.
#[test]
fn deviation_d084_an_entry_the_broker_refuses_is_consumed() {
    let rig = rig();
    alice_gone_at(&rig, "alice-1", 0);
    kept_by_the_broker(&rig, ALICE, 0);
    let (_, first) = rig.connect("alice-2", Some("alice"), Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2"}"#, first);

    lock(&rig.broker.revocations).clear();
    let (_, first) = rig.connect("alice-3", Some("alice"), Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3"}"#, first, "nothing left to restore");
    assert_eq!([0, 2], rig.restore_counters());
}

/// Pins D-084: a remote disconnect that reaches the node through pub/sub is
/// written to the broker too (from the command pool), at the time it arrived.
#[test]
fn deviation_d084_a_remote_disconnect_is_written_to_the_broker() {
    let rig = rig();
    rig.clock.advance(Duration::from_secs(7));
    remote_disconnect(&rig, ALICE);
    let at = UNIX_START_MICROS + 7 * SEC_MICROS;
    test_support::wait_until("the broker's record", || rig.broker.kept_revocation(ALICE) == Some(at));
}

fn disconnect_payload(identifiers: &str) -> Vec<u8> {
    serde_json::json!({"command": "disconnect", "payload": {"identifier": identifiers, "reconnect": true}})
        .to_string()
        .into_bytes()
}

/// Pins D-084: a remote disconnect that an endpoint answers for (the HTTP
/// broadcast endpoint, the API) is kept by the broker before it is
/// delivered.
#[test]
fn deviation_d084_an_acknowledged_remote_disconnect_is_kept_before_it_is_delivered() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.clock.advance(Duration::from_secs(3));

    rig.node.handle_acknowledged_broadcast(&disconnect_payload(ALICE)).expect("delivered");
    assert!(rig.broker.kept_revocation(ALICE).is_some_and(|at| at >= UNIX_START_MICROS + 3 * SEC_MICROS));
    assert!(rig.broker.published("disconnect"));
    let frames = alice.until_close();
    assert!(frames.contains(&r#"{"type":"disconnect","reason":"remote","reconnect":true}"#.to_owned()), "{frames:?}");
}

/// D-084 covers remote disconnects that name identifiers: a payload that is
/// not a broadcast, a `disconnect` whose payload is not a remote
/// disconnect, and one that names no identifiers are answered with success
/// (the node logs and counts the first; each server logs the second), and
/// write nothing to the broker. A remote disconnect from pub/sub that names
/// no identifiers writes nothing either.
#[test]
fn deviation_d084_a_payload_that_is_not_a_remote_disconnect_keeps_nothing() {
    let rig = rig();
    let payloads: [&[u8]; 3] = [
        br#""not a broadcast""#,
        br#"{"command":"disconnect","payload":"garbage"}"#,
        br#"{"command":"disconnect","payload":{}}"#,
    ];
    for payload in payloads {
        assert_eq!(Ok(()), rig.node.handle_acknowledged_broadcast(payload), "{}", String::from_utf8_lossy(payload));
    }
    assert!(lock(&rig.broker.revocations).is_empty());

    remote_disconnect(&rig, "");
    remote_disconnect(&rig, ALICE);
    test_support::wait_until("the broker's writes", super::tasks::submitted_here::finished);
    let kept: Vec<String> = lock(&rig.broker.revocations).keys().cloned().collect();
    assert_eq!(vec![ALICE.to_owned()], kept);
}

/// Pins D-084: a remote disconnect that an endpoint answers for and the
/// broker cannot keep is delivered all the same (its sessions are
/// disconnected now, and the server records it), and the endpoint is told
/// ([`Undelivered::NotKept`], answered 503): it is not kept across
/// restarts. Other broadcasts are delivered as before.
#[test]
fn deviation_d084_a_remote_disconnect_the_broker_cannot_keep_is_delivered_and_answered_503() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.broker.fail_revocations.store(true, Ordering::SeqCst);

    let answer = rig.node.handle_acknowledged_broadcast(&disconnect_payload(ALICE));
    let Err(e @ cabby_core::broadcast::Undelivered::NotKept(_)) = answer else { panic!("{answer:?}") };
    assert_eq!(503, e.status());
    assert!(rig.broker.published("disconnect"), "delivered");
    let frames = alice.until_close();
    assert!(frames.contains(&r#"{"type":"disconnect","reason":"remote","reconnect":true}"#.to_owned()), "{frames:?}");
    let (_, first) = rig.connect("alice-2", Some("alice"), Some("alice-1"));
    assert!(!is_restored(&first), "the server's own record refuses: {first}");

    let stream = br#"{"stream":"stream:chat","data":"\"hi\""}"#;
    rig.node.handle_acknowledged_broadcast(stream).expect("a broadcast is delivered");
}

#[test]
fn credentials_are_checked_before_revocations_or_moves() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    let try_restore = |prev: &str| {
        let client = rig.client_with("new", None, cached_opts(Some(prev)));
        rig.node.try_restore_session(&client.session)
    };
    for bad in [
        "alice-1",
        "alice-1--",
        "--a",
        "a b--a",
        "a\n--a",
        "a*--a",
        ">--a",
        "a--b--c",
        &format!("{}--a", "a".repeat(129)),
    ] {
        assert!(!try_restore(bad));
    }
    assert!(lock(&rig.broker.reads).is_empty());
    assert!(!try_restore("alice-1--wrong"));
    assert_eq!(1, rig.broker.reads_of("alice-1"));
    rig.broker.memory.commit_session("legacy", &br#"{"ids":"legacy"}"#.to_vec()).unwrap();
    assert!(!try_restore("legacy--wrong"));
    assert_eq!(0, rig.broker.revocation_reads.load(Ordering::SeqCst));
    assert!(try_restore(&alice.session.signed_sid()));
    assert_eq!(1, rig.broker.revocation_reads.load(Ordering::SeqCst));
}

#[test]
fn a_batch_disconnects_only_moved_sessions() {
    let rig = rig();
    let other = rig_on(rig.broker.clone());
    let a = alice_subscribed(&rig, "a");
    let b = alice_subscribed(&rig, "b");
    let c = alice_subscribed(&rig, "c");
    for sid in ["a", "c"] {
        let (_, first) = other.connect(&format!("{sid}2"), None, Some(sid));
        assert!(is_restored(&first));
    }
    rig.node.clone().touch_sessions(&[a.session.clone(), b.session.clone(), c.session.clone()]).unwrap();
    for moved in [&a, &c] {
        assert!(moved.session.is_moved());
        assert_eq!(Some(&disconnection_message("session_moved", true)), moved.until_close().last());
    }
    assert!(!b.session.is_moved() && !b.session.is_closed());
}

#[test]
fn deviation_d084_remote_disconnect_after_move() {
    let rig = rig();
    let _a = alice_subscribed(&rig, "a");
    let (b, first) = rig.connect("b", None, Some("a"));
    assert!(is_restored(&first));
    remote_disconnect(&rig, ALICE);
    assert_eq!(Some(&disconnection_message("remote", true)), b.until_close().last());
    for id in ["a", "b"] {
        let (_, first) = rig.connect(&format!("{id}3"), Some("alice"), Some(id));
        assert!(!is_restored(&first));
    }
}

#[test]
fn exclusions_are_bare_before_the_broker_receives_them() {
    let rig = rig();
    let message = serde_json::json!({"stream":"chat","data":"1","meta":{"exclude_socket":"a--PRIVATE"}});
    for input in
        [message.clone(), serde_json::json!([message]), serde_json::json!({"command":"whisper","payload":message})]
    {
        rig.node.handle_broadcast(input.to_string().as_bytes()).unwrap();
    }
    let broadcasts = lock(&rig.broker.broadcasts);
    assert_eq!(2, broadcasts.len());
    for msg in broadcasts.iter() {
        assert_eq!("a", msg.meta.as_ref().unwrap().exclude_socket);
    }
    let commands = lock(&rig.broker.commands);
    let whisper = commands.iter().find(|c| c.command == "whisper").unwrap();
    assert!(!whisper.payload.contains("PRIVATE"));
    assert_eq!("a", whisper.to_whisper_message().unwrap().meta.unwrap().exclude_socket);
}

/// The connection identifiers of the Pusher user `42`.
const USER_42: &str = r#"{"$pusher_user":"42"}"#;
const PUSHER_REMOTE: [&str; 2] = [r#"{"type":"disconnect","reason":"remote","reconnect":false}"#, "close 4009"];
const PUSHER_AGAIN: [&str; 2] = [r#"{"type":"disconnect","reason":"remote","reconnect":true}"#, "close 1000"];

impl Rig {
    /// A Pusher client connected now, not signed in.
    fn pusher_client(&self, sid: &str) -> Client {
        let client = self.client_with(sid, None, Vec::new());
        client.session.mark_pusher();
        self.node.authenticated(&client.session, sid);
        client
    }

    /// Signs the client in as the user `42`; returns the frames it gets, up
    /// to the close if there is one.
    fn sign_in(&self, client: &Client) -> Vec<String> {
        use crate::pusher::users::UserSubscription;
        let msg = UserSubscription::message("42", Some("{}".into()), SentFrame::text(r#""signed in""#));
        Executor::handle_command(self.node.as_ref(), &client.session, &msg).unwrap();
        match client.next() {
            frame if frame == r#""signed in""# => vec![frame],
            frame => vec![frame, client.next()],
        }
    }

    fn sign_in_new(&self, sid: &str) -> (Client, Vec<String>) {
        let client = self.pusher_client(sid);
        let frames = self.sign_in(&client);
        (client, frames)
    }

    /// Ends the connections of the user `42`.
    fn terminate(&self) -> Result<(), cabby_core::broadcast::Undelivered> {
        let payload = serde_json::json!({ "identifier": USER_42, "reconnect": false });
        let command = serde_json::json!({ "command": "disconnect", "payload": payload });
        self.node.handle_acknowledged_broadcast(command.to_string().as_bytes())
    }
}

/// Two nodes that share a broker, five seconds after the clocks' start; no
/// command reaches either, as while pub/sub is unreachable.
fn cut_off() -> (Rig, Rig) {
    let broker = RecordingBroker::with_sharing(true);
    let (a, b) = (rig_on(broker.clone()), rig_on(broker.clone()));
    lock(&broker.nodes).clear();
    (a, b)
}

const SIGNED_IN: [&str; 1] = [r#""signed in""#];

/// A termination that pub/sub did not bring to a node is read from the
/// broker as a client signs in there. Within the clock margin after it, the
/// client connects again; the node that was asked needs no margin.
#[test]
fn deviation_d251_a_sign_in_asks_the_broker_for_a_termination_pubsub_lost() {
    let (a, b) = cut_off();
    let (here, there) = (a.pusher_client("here"), b.pusher_client("there"));
    for rig in [&a, &b] {
        rig.clock.advance(Duration::from_secs(5));
    }
    assert_eq!(Ok(()), a.terminate());
    assert_eq!(Some(UNIX_START_MICROS + 5 * SEC_MICROS), a.broker.kept_revocation(USER_42));

    assert_eq!(PUSHER_REMOTE, *a.sign_in(&here));
    assert_eq!(PUSHER_REMOTE, *b.sign_in(&there));
    assert_eq!(SIGNED_IN, *a.sign_in_new("here-again").1);
    b.clock.advance(Duration::from_millis(1000));
    assert_eq!(PUSHER_AGAIN, *b.sign_in_new("there-soon").1);
    b.clock.advance(Duration::from_millis(1));
    assert_eq!(SIGNED_IN, *b.sign_in_new("there-later").1);

    // Without an answer of the broker, the client connects again.
    a.broker.fail_revocations.store(true, Ordering::SeqCst);
    assert_eq!(PUSHER_AGAIN, *b.sign_in_new("unanswered").1);
}

/// A termination that reaches a node late ends the connections made before
/// it was asked for, and those only, and does not date it anew.
#[test]
fn deviation_d251_a_late_termination_spares_the_connections_made_since() {
    let (a, b) = cut_off();
    let before = b.sign_in_new("before").0;
    let waiting = b.pusher_client("waiting");
    for rig in [&a, &b] {
        rig.clock.advance(Duration::from_secs(5));
    }
    assert_eq!(Ok(()), a.terminate());
    b.clock.advance(Duration::from_millis(500));
    let unsure = b.pusher_client("unsure");
    b.clock.advance(Duration::from_secs(5));
    let (after, frames) = b.sign_in_new("after");
    assert_eq!(SIGNED_IN, *frames);
    let unknown = b.pusher_client("unknown");

    let command = lock(&a.broker.commands).last().unwrap().clone();
    for _ in 0..2 {
        b.node.execute_remote_command(&command);
        a.node.execute_remote_command(&command);
    }
    assert_eq!(PUSHER_REMOTE, [before.next(), before.next()].each_ref().map(String::as_str));
    assert_eq!(PUSHER_REMOTE, *b.sign_in(&waiting));
    assert_eq!(PUSHER_AGAIN, *b.sign_in(&unsure));
    assert_eq!(SIGNED_IN, *b.sign_in(&unknown));
    assert_eq!(SIGNED_IN, *b.sign_in_new("since").1);
    assert_eq!(None, after.frames.try_recv().ok());
    assert!(!after.session.is_closed());
    // The one of the node asked, and the late one.
    test_support::wait_until("the late write", || b.broker.revocation_writes.load(Ordering::SeqCst) == 2);
    assert_eq!(Some(UNIX_START_MICROS + 5 * SEC_MICROS), a.broker.kept_revocation(USER_42));
}

/// A termination that the broker cannot keep is not a success, and ends the
/// user's connections to this node all the same.
#[test]
fn deviation_d251_a_termination_the_broker_cannot_keep_ends_the_connections_here() {
    let (a, _b) = cut_off();
    let user = a.sign_in_new("user").0;
    a.broker.fail_revocations.store(true, Ordering::SeqCst);
    assert!(matches!(a.terminate(), Err(cabby_core::broadcast::Undelivered::NotKept(_))));
    assert_eq!(PUSHER_REMOTE, [user.next(), user.next()].each_ref().map(String::as_str));
}

/// The node asked closes the user's connections before it answers: they get
/// no event sent afterwards, though the hub has not come to the remote
/// disconnects it queued.
#[test]
fn deviation_d251_no_event_follows_a_termination_that_was_answered() {
    let (a, _b) = cut_off();
    a.node.hub().stall_remote_disconnects();
    let (user, frames) = a.sign_in_new("user");
    assert_eq!(SIGNED_IN, *frames);
    let publish = |n: u32| {
        let stream = crate::pusher::users::stream("42");
        a.node.broadcast(&StreamMessage { stream, data: n.to_string(), ..Default::default() });
    };
    publish(1);
    assert!(user.next().contains('1'));

    assert_eq!(Ok(()), a.terminate());
    assert!(user.session.is_closed());
    let later = a.sign_in_new("later").0;
    publish(2);
    assert!(later.next().contains('2'), "the event was delivered");
    assert_eq!(PUSHER_REMOTE, [user.next(), user.next()].each_ref().map(String::as_str));
    assert!(user.frames.try_iter().all(|frame| frame.starts_with("close ")), "the end of the transport only");
}

/// Within the clock margin after a termination that this node knows of, a
/// later one that only the broker knows of decides that the client may not
/// reconnect.
#[test]
fn deviation_d251_the_broker_may_know_of_a_later_termination() {
    let (a, b) = cut_off();
    a.terminate().unwrap();
    let command = lock(&a.broker.commands).last().unwrap().clone();
    b.clock.advance(Duration::from_millis(500));
    let (first, second) = (b.pusher_client("first"), b.pusher_client("second"));
    b.node.execute_remote_command(&command);
    assert_eq!(PUSHER_AGAIN, *b.sign_in(&first));
    a.clock.advance(Duration::from_secs(5));
    a.terminate().unwrap();
    assert_eq!(PUSHER_REMOTE, *b.sign_in(&second));
}

/// A user's connections end though an earlier termination reaches the node
/// before the hub carries out a newer one.
#[test]
fn deviation_d251_an_earlier_termination_does_not_undo_a_newer_one() {
    let (a, b) = cut_off();
    a.terminate().unwrap();
    let earlier = lock(&a.broker.commands).last().unwrap().clone();
    b.clock.advance(Duration::from_secs(5));
    let (user, waiting) = (b.sign_in_new("user").0, b.pusher_client("waiting"));
    a.clock.advance(Duration::from_secs(10));
    a.terminate().unwrap();
    let newer = lock(&a.broker.commands).last().unwrap().clone();
    b.node.execute_remote_command(&newer);
    b.node.execute_remote_command(&earlier);
    assert_eq!(PUSHER_REMOTE, [user.next(), user.next()].each_ref().map(String::as_str));
    assert_eq!(PUSHER_REMOTE, *b.sign_in(&waiting));
}

/// What the application broadcasts with its answer to a command is kept in
/// no history when it is for a user, with a restore token to leave out or
/// without.
#[test]
fn deviation_d251_the_broadcasts_of_an_answer_to_a_user_are_not_kept() {
    let rig = rig();
    let except = cabby_core::common::StreamMessageMetadata { exclude_socket: "a--TOKEN".into(), ..Default::default() };
    let broadcasts: Vec<_> = ["#server-to-user-42", &crate::pusher::users::stream("42"), "orders"]
        .into_iter()
        .flat_map(|stream| [None, Some(except.clone())].map(|meta| (stream.to_owned(), meta)))
        .map(|(stream, meta)| StreamMessage { stream, data: "{}".into(), meta, ..Default::default() })
        .collect();
    let expected: Vec<_> =
        broadcasts.iter().map(|m| (m.stream.clone(), m.stream != "orders", m.meta.is_some())).collect();
    *lock(&rig.app.connect_broadcasts) = broadcasts;
    let _client = rig.connect("a", Some("alice"), None);
    let sent: Vec<_> = lock(&rig.broker.broadcasts)
        .iter()
        .map(|m| {
            let meta = m.meta.clone().unwrap_or_default();
            (m.stream.clone(), meta.transient, meta.exclude_socket == "a")
        })
        .collect();
    assert_eq!(expected, sent);
}
