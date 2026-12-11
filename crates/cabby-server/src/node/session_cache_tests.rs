//! What reaches the session cache and what is restored from it (D-083).
//!
//! A node with a recording memory broker, an application that authenticates
//! requests carrying an `x-user` header and rejects the others (as enforced JWT
//! does), and sessions on connections that report their frames.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::thread::{JoinHandle, ThreadId};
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

use super::probe::{
    Awaiting, PROBE_ACK_TIMEOUT, PROBE_CHECK_COMMAND, PROBE_CHECK_WINDOW, PROBE_COMMAND, PROBE_MARGIN, PROBE_POLL,
    PROBE_REPLY_COMMAND, PROBE_TIMEOUT, PROBE_WAITING_COMMAND, Probe, ProbeAnswer, ProbeChecks, ProbeRequest,
    ProbeState, decode,
};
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

impl ManualClock {
    /// Timers armed and not fired or stopped.
    fn armed(&self) -> usize {
        lock(&self.state).timers.iter().filter(|(_, done, _)| !done.load(Ordering::SeqCst)).count()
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
struct RecordingBroker {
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
    /// Each take of an entry: its session and the thread that took it.
    takes: Mutex<Vec<(String, ThreadId)>>,
    /// The nodes on the broker, which get its remote commands (as through
    /// pub/sub).
    nodes: Mutex<Vec<Weak<Node>>>,
    /// The remote commands published, in order, each once the nodes have
    /// had it.
    commands: Mutex<Vec<RemoteCommandMessage>>,
    /// Remote commands of some kinds held back from the nodes (a slow
    /// pub/sub), and those kinds.
    held_commands: Held<RemoteCommandMessage>,
    held_kinds: Mutex<Vec<&'static str>>,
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
    fn new() -> Arc<Self> {
        Self::with_sharing(false)
    }

    fn with_sharing(shared: bool) -> Arc<Self> {
        Arc::new(Self {
            memory: Memory::new(None, None, &BrokerConfig::new(), Arc::new(BrokerClock)),
            writes: Mutex::new(Vec::new()),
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
            stream_refs: Mutex::new(HashMap::new()),
            takes: Mutex::new(Vec::new()),
            nodes: Mutex::new(Vec::new()),
            commands: Mutex::new(Vec::new()),
            held_commands: Held::default(),
            held_kinds: Mutex::new(Vec::new()),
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
    fn stall(&self) {
        lock(&self.stall).0 = true;
    }

    fn resume(&self) {
        lock(&self.stall).0 = false;
        self.stall_changed.notify_all();
    }

    /// Whether a batch of touches (the sender thread's) included `sid`.
    fn batch_touched(&self, sid: &str) -> bool {
        lock(&self.batches).iter().flatten().any(|s| s == sid)
    }

    /// Waits until `n` calls are waiting.
    fn wait_stalled(&self, n: usize) {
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

    /// Gives a remote command to the nodes on the broker.
    fn deliver(&self, msg: &RemoteCommandMessage) {
        let nodes: Vec<Arc<Node>> = lock(&self.nodes).iter().filter_map(Weak::upgrade).collect();
        nodes.iter().for_each(|node| node.execute_remote_command(msg));
    }

    /// Holds the remote commands `kind` (with those held already) back from
    /// the nodes until [`RecordingBroker::release_commands`].
    fn hold_commands(&self, kind: &'static str) {
        lock(&self.held_kinds).push(kind);
        self.held_commands.hold();
    }

    fn release_commands(&self) {
        lock(&self.held_kinds).clear();
        self.held_commands.release().iter().for_each(|msg| self.deliver(msg));
    }

    /// Whether a remote command `kind` was published (and delivered).
    fn published(&self, kind: &str) -> bool {
        lock(&self.commands).iter().any(|cmd| cmd.command == kind)
    }

    /// Waits until `threads` threads have each taken (or tried to take) the
    /// entry of `sid` twice: each restore has then asked for its probe,
    /// which follows its first try.
    fn wait_probing(&self, sid: &str, threads: usize) {
        test_support::wait_until("restores that probe", || {
            let takes = lock(&self.takes);
            let mut by_thread: HashMap<ThreadId, usize> = HashMap::new();
            for (_, thread) in takes.iter().filter(|(s, _)| s == sid) {
                *by_thread.entry(*thread).or_default() += 1;
            }
            by_thread.values().filter(|n| **n >= 2).count() >= threads
        });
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
        let on_broadcast = lock(&self.on_broadcast).take();
        if let Some(f) = on_broadcast {
            f();
        }
        self.memory.handle_broadcast(msg)
    }
    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        let pass = if lock(&self.held_kinds).contains(&msg.command.as_str()) {
            self.held_commands.pass(msg.clone())
        } else {
            Some(msg.clone())
        };
        if let Some(msg) = pass {
            self.deliver(&msg);
        }
        lock(&self.commands).push(msg.clone());
        self.memory.handle_command(msg)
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
        self.call();
        lock(&self.takes).push((sid.to_owned(), std::thread::current().id()));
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
    fn touch_sessions(&self, sids: &[String]) -> Result<(), TouchFailures> {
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

/// Reports written frames and the close. With a [`Socket`], it stands for a
/// WebSocket, whose client answers pings.
struct Wire {
    frames: Mutex<Sender<String>>,
    socket: Option<Arc<Socket>>,
}

/// The socket under a [`Wire`] that answers pings: it counts the pings
/// written, can hold the writes back (a slow batch) and with them its
/// verdicts on probes (given between writes), and stop reading (a message
/// still being handled).
#[derive(Default)]
struct Socket {
    pings: AtomicUsize,
    writes: Held<Box<dyn FnOnce() + Send>>,
    verdicts: Held<Box<dyn FnOnce(bool) + Send>>,
    paused: AtomicBool,
    /// Runs once the next probe's ping has been written (and counted).
    on_ping: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Socket {
    fn release_writes(&self) {
        self.writes.release().into_iter().for_each(|written| written());
    }

    /// Gives the verdicts held back: the socket was free, and got nothing.
    fn release_verdicts(&self) {
        self.verdicts.release().into_iter().for_each(|verdict| verdict(true));
    }

    fn pause_reading(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
    }
}

/// Callbacks a [`Socket`] holds back while told to.
struct Held<T> {
    holding: AtomicBool,
    held: Mutex<Vec<T>>,
}

impl<T> Default for Held<T> {
    fn default() -> Self {
        Self { holding: AtomicBool::new(false), held: Mutex::new(Vec::new()) }
    }
}

impl<T> Held<T> {
    /// Callbacks wait until [`Held::release`].
    fn hold(&self) {
        self.holding.store(true, Ordering::SeqCst);
    }

    /// `item`, to run now, unless it is held.
    fn pass(&self, item: T) -> Option<T> {
        if !self.holding.load(Ordering::SeqCst) {
            return Some(item);
        }
        lock(&self.held).push(item);
        None
    }

    /// Those held, to run; later ones run at once.
    fn release(&self) -> Vec<T> {
        self.holding.store(false, Ordering::SeqCst);
        std::mem::take(&mut *lock(&self.held))
    }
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
        if let Some(socket) = &self.socket {
            socket.pings.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, code: i32, _reason: &str) {
        let _ = lock(&self.frames).send(format!("close {code}"));
    }
    fn answers_pings(&self) -> bool {
        self.socket.is_some()
    }
    fn write_probe(&self, _timeout: Duration, written: Box<dyn FnOnce() + Send>) -> Result<(), ConnectionError> {
        // The time to answer starts before the ping is counted, so a test that
        // saw the ping can let it pass.
        let pass = |written| match &self.socket {
            Some(socket) => socket.writes.pass(written),
            None => Some(written),
        };
        if let Some(written) = pass(written) {
            written();
        }
        self.write_ping(Instant::now())?;
        if let Some(on_ping) = self.socket.as_ref().and_then(|socket| lock(&socket.on_ping).take()) {
            on_ping();
        }
        Ok(())
    }
    fn probe_verdict(&self, verdict: Box<dyn FnOnce(bool) + Send>) {
        let Some(socket) = &self.socket else { return verdict(true) };
        if let Some(verdict) = socket.verdicts.pass(verdict) {
            verdict(!socket.paused.load(Ordering::SeqCst));
        }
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
    /// The socket of a connection that answers pings.
    socket: Arc<Socket>,
}

impl Client {
    fn pings(&self) -> usize {
        self.socket.pings.load(Ordering::SeqCst)
    }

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
    /// A session of the extended protocol (it uses the cache); `user` sends
    /// credentials, `prev_sid` asks to restore that session.
    fn client(&self, sid: &str, user: Option<&str>, prev_sid: Option<&str>) -> Client {
        self.client_with(sid, user, cached_opts(prev_sid))
    }

    /// A session of the plain protocol (it does not use the cache).
    fn plain_client(&self, sid: &str, user: &str) -> Client {
        self.client_with(sid, Some(user), Vec::new())
    }

    fn client_with(&self, sid: &str, user: Option<&str>, opts: Vec<SessionOption>) -> Client {
        self.client_over(sid, user, opts, false)
    }

    /// A client whose connection answers pings when `answers_pings` (a
    /// WebSocket).
    fn client_over(&self, sid: &str, user: Option<&str>, opts: Vec<SessionOption>, answers_pings: bool) -> Client {
        let (tx, frames) = channel();
        let mut headers = HashMap::new();
        if let Some(user) = user {
            headers.insert("x-user".to_owned(), user.to_owned());
        }
        let socket = Arc::new(Socket::default());
        let wire = Wire { frames: Mutex::new(tx), socket: answers_pings.then(|| socket.clone()) };
        let session = Session::new(&self.node, Arc::new(wire), "/cable", Some(headers), sid, opts);
        Client { session, frames, socket }
    }

    /// Connects and authenticates (or restores) a client; returns it with its first frame.
    fn connect(&self, sid: &str, user: Option<&str>, prev_sid: Option<&str>) -> (Client, String) {
        let client = self.client(sid, user, prev_sid);
        self.node.authenticate(&client.session, &[]).expect("authenticate");
        let first = client.next();
        (client, first)
    }

    /// [`Rig::connect`] on another thread, for a restore that waits: joined,
    /// the handle gives the client and its first frame.
    fn connect_later(&self, sid: &str, user: Option<&str>, prev_sid: Option<&str>) -> JoinHandle<(Client, String)> {
        let client = self.client(sid, user, prev_sid);
        let node = self.node.clone();
        std::thread::spawn(move || {
            node.authenticate(&client.session, &[]).expect("authenticate");
            let first = client.next();
            (client, first)
        })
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

    /// [`Rig::assert_given_back`] once the detach `detached` tells of is over.
    fn assert_given_back_after(&self, detached: &Receiver<()>) {
        detached.recv_timeout(WAIT).expect("the session is detached");
        self.assert_given_back();
    }

    /// What a restore given back leaves, once its session is detached: no
    /// session in the hub, no subscription to the restored stream, and no
    /// Disconnect call (the client comes back with the previous id).
    fn assert_given_back(&self) {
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
/// 1.6.22; a later connection is authenticated by the application.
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
    alice_subscribed_over(rig, sid, false)
}

/// [`alice_subscribed`] over a connection that answers pings (a WebSocket),
/// with its frames so far read.
fn alice_on_websocket(rig: &Rig, sid: &str) -> Client {
    let alice = alice_subscribed_over(rig, sid, true);
    assert_eq!(r#"{"identifier":"chat","type":"confirm_subscription"}"#, alice.next());
    alice
}

fn alice_subscribed_over(rig: &Rig, sid: &str, answers_pings: bool) -> Client {
    let alice = rig.client_over(sid, Some("alice"), cached_opts(None), answers_pings);
    rig.node.authenticate(&alice.session, &[]).expect("authenticate");
    alice.next();
    rig.subscribe(&alice, "chat");
    alice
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
/// AnyCable 1.6.22; it is not touched.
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
    let welcome = r#"{"type":"welcome","sid":"alice-1"}"#.to_owned();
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
        assert_eq!(format!(r#"{{"type":"welcome","sid":"cached-{i}"}}"#), client.next());
    }
    let deadline = Instant::now() + WAIT;
    while (0..3).any(|i| rig.broker.commits_for(&format!("cached-{i}")) == 0) {
        assert!(Instant::now() < deadline, "every session is committed once the broker answers");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(0, rig.broker.commits_for("plain"));
}

/// D-036: a restore that finds the session still connected, and waits for
/// its disconnect before it tries again, gives its seat up meanwhile: with
/// one seat, another session's command runs while the restore waits.
#[test]
fn deviation_d036_a_restore_waiting_for_a_disconnect_leaves_its_seat_to_other_sessions() {
    let rig = rig();
    let _alice = alice_subscribed(&rig, "alice-1");
    let pool = super::tasks::TestPool::new("test-restore-seat", 1);

    // Finds alice connected on every try: waits 100 ms in all, then is
    // authenticated by the application.
    let other = rig.client("mallory-1", Some("mallory"), Some("alice-1"));
    authenticate_on(&pool, &rig, &other);
    let (ran, command) = channel();
    let app = rig.app.clone();
    pool.execute(Box::new(move || ran.send(app.authentications()).expect("the test waits")));

    let authentications = command.recv_timeout(WAIT).expect("the other command runs");
    assert_eq!(1, authentications, "the other command waited until the restore had given up");
    assert_eq!(r#"{"type":"welcome","sid":"mallory-1"}"#, other.next());
}

/// A session's commands still run one at a time and in order while one of
/// them waits for the broker (its commit): the next one starts once the
/// commit is written.
#[test]
fn a_sessions_next_command_waits_for_its_commit() {
    let rig = rig();
    let (alice, _) = rig.connect("alice-1", Some("alice"), None);
    rig.broker.stall();
    let reader = alice.session.reader(Box::new(|| {}));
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

    let failures = rig.node.touch_sessions(&[Arc::clone(&alice.session)]).expect_err("the touch fails");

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

/// A client with credentials of its own that asks to restore `prev_sid`
/// while that session is connected, and its first frame.
fn restore_while_connected(rig: &Rig, sid: &str, prev_sid: &str) -> (Client, String) {
    rig.connect(sid, Some("mallory"), Some(prev_sid))
}

/// A connection that presents the id of a session still connected gets an
/// ordinary new session: the application authenticates it (as itself), and
/// nothing of the connected session is restored. Once that session has gone,
/// its id restores it.
#[test]
fn a_session_is_not_restored_while_it_is_connected() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");

    let (other, first) = restore_while_connected(&rig, "mallory-1", "alice-1");
    assert_eq!(r#"{"type":"welcome","sid":"mallory-1"}"#, first);
    assert_eq!(2, rig.app.authentications(), "the application authenticates the connection");
    assert_eq!(r#"{"user":"mallory"}"#, other.session.get_identifiers());
    assert!(other.session.subscriptions().channels().is_empty(), "nothing restored");
    assert_eq!([0, 1], rig.restore_counters());
    assert!(!alice.session.is_closed());

    rig.drop_connection(&alice);
    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!([1, 1], rig.restore_counters());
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

/// With a store that every server shares, a session connected to another
/// server is not restored either: that server is asked to probe it (D-195),
/// its client answers, and that server says so at once. Once it has
/// disconnected there, it is restored.
#[test]
fn a_session_connected_to_another_server_is_not_restored() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker));
    let alice = alice_on_websocket(&one, "alice-1");

    let restoring = two.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    alice.session.handle_native_pong();
    let (_, first) = restoring.join().expect("authenticated");
    assert_eq!(r#"{"type":"welcome","sid":"mallory-1"}"#, first);
    assert_eq!([0, 1], two.restore_counters());
    one.clock.advance(PROBE_TIMEOUT);
    assert!(!alice.session.is_closed(), "the session that answered stays");

    one.drop_connection(&alice);
    let (restored, first) = two.connect("alice-2", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!([1, 1], two.restore_counters());
}

/// The next disconnect decision on a probe of a session: held back until
/// [`Decision::release`] (if asked to), and signalled once made.
struct Decision {
    held: Receiver<()>,
    release: Sender<()>,
    made: Receiver<()>,
}

impl Decision {
    fn hook(client: &Client, hold: bool) -> Self {
        let (held_tx, held) = channel();
        let (release, released) = channel::<()>();
        let (made_tx, made) = channel();
        client.session.hook_probe_commit(
            Box::new(move || {
                if hold {
                    held_tx.send(()).expect("the test waits");
                    released.recv_timeout(WAIT).expect("the test releases the decision");
                }
            }),
            Box::new(move || {
                let _ = made_tx.send(());
            }),
        );
        Self { held, release, made }
    }

    fn wait_held(&self) {
        self.held.recv_timeout(WAIT).expect("the decision is on its way");
    }

    fn release(&self) {
        self.release.send(()).expect("the decision waits");
    }

    fn wait_made(&self) {
        self.made.recv_timeout(WAIT).expect("the decision was made");
    }
}

const RESTORED_ALICE: &str = r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#;

/// Pins D-195: a restore that finds the session connected to this server
/// pings its connection; a connection left half-open (its client gone to
/// another network) does not answer, so once the probe's timeout has passed
/// the session is disconnected as for missing pongs, its entry is written
/// again, and the restore takes it: no time later than the timeout is
/// needed.
#[test]
fn deviation_d195_a_session_whose_connection_does_not_answer_is_restored() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");

    let restoring = rig.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    rig.clock.advance(PROBE_TIMEOUT);
    let (restored, first) = restoring.join().expect("restored");
    assert_eq!(RESTORED_ALICE, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!(1, rig.app.authentications(), "restored without the application");
    assert_eq!([1, 0], rig.restore_counters());
    assert_eq!(vec![r#"{"type":"disconnect","reason":"no_pong","reconnect":true}"#.to_owned()], alice.until_close());
    assert!(alice.session.is_closed());
    rig.await_teardown(&alice);
}

/// Pins D-199 with D-195: a session disconnected because its connection did
/// not answer the probe counts one `no_pong`.
#[test]
fn deviation_d199_no_pong_after_a_probe() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    let restoring = rig.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    rig.clock.advance(PROBE_TIMEOUT);
    restoring.join().expect("restored");
    test_support::assert_counted(&rig.metrics, Some(DisconnectReason::NoPong));
    rig.await_teardown(&alice);
}

/// Pins D-195 with D-194: a restore that cannot succeed (the entry holds a
/// stream the pub/sub now refuses) does not probe the session, still
/// connected: the restoring connection gets a new session at once, and the
/// session is neither pinged nor disconnected.
#[test]
fn deviation_d195_a_restore_of_a_refused_stream_does_not_probe() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    crate::pubsub::refuse_stream(&rig.node, "stream:chat");

    let restoring = rig.connect_later("alice-2", Some("alice"), Some("alice-1"));
    test_support::wait_until("a new session, without a probe", || restoring.is_finished());
    assert_eq!(r#"{"type":"welcome","sid":"alice-2"}"#, restoring.join().expect("connected").1);
    assert_eq!(0, alice.pings());
    assert!(!alice.session.is_closed());
}

/// Pins D-195: a session whose client answers the probe (here the pong of a
/// WebSocket ping, which its client does not see as a message) stays
/// connected and is not restored: the restoring connection gets a new
/// session at once. The session is not disturbed: it gets no frame, keeps
/// its entry and stays connected after the probe's timeout.
#[test]
fn deviation_d195_a_session_whose_connection_answers_stays_connected() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");

    let restoring = rig.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    alice.session.handle_native_pong();
    let (other, first) = restoring.join().expect("authenticated");
    assert_eq!(r#"{"type":"welcome","sid":"mallory-1"}"#, first);
    assert_eq!(r#"{"user":"mallory"}"#, other.session.get_identifiers());
    assert_eq!([0, 1], rig.restore_counters());

    rig.clock.advance(PROBE_TIMEOUT * 2);
    assert!(!alice.session.is_closed());
    assert_eq!(None, alice.frames.try_recv().ok(), "no frame for the session probed");
    assert!(marked_connected(&rig, "alice-1"));
    assert_eq!(1, alice.pings());
}

/// Pins D-195: one restore waits for the probe of a session; another at the
/// same moment gets a new session at once, without a ping. Once the session
/// stayed through a probe (any client message answers, a `pong` here), it is
/// not probed again for the sessions TTL.
#[test]
fn deviation_d195_probes_of_a_session_coalesce_and_hold_off() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");

    let waiting = rig.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    let (_, first) = restore_while_connected(&rig, "mallory-2", "alice-1");
    assert!(!is_restored(&first), "{first}");
    assert_eq!(1, alice.pings(), "one ping for both restores");
    let pong = Message { command: "pong".into(), ..Default::default() };
    Executor::handle_command(rig.node.as_ref(), &alice.session, &pong).expect("pong");
    assert!(!is_restored(&waiting.join().expect("authenticated").1));

    rig.clock.advance(SESSIONS_TTL - Duration::from_secs(1));
    let (_, first) = restore_while_connected(&rig, "mallory-3", "alice-1");
    assert!(!is_restored(&first), "{first}");
    assert_eq!(1, alice.pings(), "within the sessions TTL of the answer: no ping");

    rig.clock.advance(Duration::from_secs(1));
    let restoring = rig.connect_later("mallory-4", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the next probe's ping", || alice.pings() == 2);
    alice.session.handle_native_pong();
    assert!(!is_restored(&restoring.join().expect("authenticated").1));
    assert_eq!([0, 4], rig.restore_counters());
    assert!(!alice.session.is_closed());
}

/// Pins D-195: a connection that is not reading when the probe's time is up
/// (a message it handed over still being handled, as a slow command) could
/// not have read the answer: the session stays, the restore gets a new
/// session, and the session is not probed again for the sessions TTL.
#[test]
fn deviation_d195_a_connection_busy_with_a_command_keeps_its_session() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    alice.socket.pause_reading(true);

    let restoring = rig.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    rig.clock.advance(PROBE_TIMEOUT);
    assert!(!is_restored(&restoring.join().expect("authenticated").1));
    assert!(!alice.session.is_closed());
    assert!(marked_connected(&rig, "alice-1"));

    alice.socket.pause_reading(false);
    let (_, first) = restore_while_connected(&rig, "mallory-2", "alice-1");
    assert!(!is_restored(&first), "{first}");
    assert_eq!(1, alice.pings(), "held off");
}

/// Pins D-195: the client's time to answer starts once the ping has been
/// written to the socket: a ping that waited behind a slow write, though for
/// less than the restore's margin, gives the client its full second from
/// then; unanswered, the session is restored.
#[test]
fn deviation_d195_the_time_to_answer_starts_when_the_ping_is_written() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    alice.socket.writes.hold();

    let restoring = rig.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    let held = PROBE_MARGIN / 2;
    rig.clock.advance(held);
    alice.socket.release_writes();
    rig.clock.advance(PROBE_TIMEOUT - Duration::from_millis(1));
    assert!(!alice.session.is_closed(), "the client's second is not up");
    rig.clock.advance(Duration::from_millis(1));
    assert_eq!(vec![r#"{"type":"disconnect","reason":"no_pong","reconnect":true}"#.to_owned()], alice.until_close());
    assert_eq!(RESTORED_ALICE, restoring.join().expect("restored").1);
}

/// Pins D-195: a ping written later than the restore's margin (300 ms) after
/// the probe was asked for cannot tell in time: the session stays, the
/// waiting restore gets a new session at once, and the session is held off.
#[test]
fn deviation_d195_a_ping_written_late_keeps_the_session() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    alice.socket.writes.hold();

    let restoring = rig.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    rig.clock.advance(PROBE_MARGIN + Duration::from_millis(1));
    alice.socket.release_writes();
    assert!(!is_restored(&restoring.join().expect("authenticated").1));
    rig.clock.advance(PROBE_TIMEOUT * 2);
    assert!(!alice.session.is_closed());
    let (_, first) = restore_while_connected(&rig, "mallory-2", "alice-1");
    assert!(!is_restored(&first), "{first}");
    assert_eq!(1, alice.pings(), "held off");
}

/// Pins D-195: the server a session is connected to answers a probe request
/// `pending` for a session it probes or one leaving (closed, still in the hub
/// until its disconnect ends: its entry is written once it has gone), and
/// `alive` at once for one connected over a transport it cannot probe.
#[test]
fn deviation_d195_the_answer_to_a_probe_request() {
    let rig = rig();
    let attempts = AtomicU64::new(0);
    let answer = |sid: &str, identifiers: &str| {
        let before = lock(&rig.broker.commands).len();
        let request = ProbeRequest {
            sid: sid.into(),
            identifiers: identifiers.into(),
            run: rig.node.instance().to_owned(),
            from: "another-run".into(),
            attempt: attempts.fetch_add(1, Ordering::SeqCst) + 1,
        };
        rig.node.execute_remote_command(&request.command());
        test_support::wait_until("the answer", || lock(&rig.broker.commands).len() > before);
        let reply = lock(&rig.broker.commands)[before].clone();
        super::probe::decode::<super::probe::ProbeReply>(&reply).expect("a reply").answer
    };

    let alice = alice_on_websocket(&rig, "alice-1");
    assert_eq!(ProbeAnswer::Pending, answer("alice-1", ALICE));
    assert_eq!(1, alice.pings());

    let unprobed = alice_subscribed_over(&rig, "alice-2", false);
    assert_eq!(ProbeAnswer::Alive, answer("alice-2", ALICE));

    unprobed.session.close();
    assert_eq!(ProbeAnswer::Pending, answer("alice-2", ALICE));
}

/// Pins D-195: a verdict held back past the restore's deadline (a slow write
/// after a ping written in time) can no longer disconnect the session: the
/// restore, which has given a new session meanwhile, settled the probe as
/// the session staying. Nobody waited for that probe, so the session is not
/// held off: the next restore probes it again.
#[test]
fn deviation_d195_a_verdict_after_the_restore_gave_up_does_not_disconnect() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    alice.socket.verdicts.hold();

    let restoring = rig.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    let probe = alice.session.probe(PROBE_TIMEOUT, Duration::from_secs(60), None).expect("the pending probe");
    rig.clock.advance(PROBE_TIMEOUT);
    rig.clock.advance(PROBE_MARGIN);
    assert!(!is_restored(&restoring.join().expect("authenticated").1), "the restore gave up");
    assert_eq!(ProbeState::Stays, probe.state());

    let decision = Decision::hook(&alice, false);
    alice.socket.release_verdicts();
    decision.wait_made();
    assert!(!alice.session.is_closed());
    let again = alice.session.probe(PROBE_TIMEOUT, Duration::from_secs(60), None).expect("a new probe");
    assert!(!Arc::ptr_eq(&probe, &again), "not held off");
    assert_eq!(2, alice.pings());
}

/// Pins D-195: at exactly the restore's deadline the probe's verdict and the
/// restore's end meet; whichever settles the probe first decides, and the
/// other follows. The verdict first: the session is restored and its old
/// connection closed. The restore first: it gets a new session and the old
/// one stays open, the verdict that follows changing nothing.
#[test]
fn deviation_d195_at_the_restores_deadline_the_first_to_settle_decides() {
    for verdict_first in [true, false] {
        let rig = rig();
        let alice = alice_on_websocket(&rig, "alice-1");
        alice.socket.writes.hold();
        if !verdict_first {
            alice.socket.verdicts.hold();
        }

        let restoring = rig.connect_later("alice-2", None, Some("alice-1"));
        test_support::wait_until("the probe's ping", || alice.pings() == 1);
        let probe = alice.session.probe(PROBE_TIMEOUT, Duration::from_secs(60), None).expect("the pending probe");
        // Written at the margin (not late): its time is up at the restore's deadline.
        rig.clock.advance(PROBE_MARGIN);
        alice.socket.release_writes();
        let (in_take, taking) = channel();
        let (resume, resumed) = channel::<()>();
        if verdict_first {
            // The restore stays in its next try until the verdict is in.
            *lock(&rig.broker.on_restore) = Some(Box::new(move || {
                in_take.send(()).expect("the test waits");
                resumed.recv_timeout(WAIT).expect("the test resumes the restore");
            }));
            taking.recv_timeout(WAIT).expect("the restore tries again");
        }
        rig.clock.advance(PROBE_TIMEOUT);
        if verdict_first {
            test_support::wait_until("the verdict", || probe.state().is_settled());
            resume.send(()).expect("the restore waits");
            assert_eq!(RESTORED_ALICE, restoring.join().expect("restored").1);
            assert_eq!(ProbeState::Gone, probe.state());
            assert_eq!(
                vec![r#"{"type":"disconnect","reason":"no_pong","reconnect":true}"#.to_owned()],
                alice.until_close()
            );
        } else {
            let first = restoring.join().expect("authenticated").1;
            assert_eq!(disconnection_message(UNAUTHORIZED_REASON, false), first, "a new session");
            assert_eq!(ProbeState::Stays, probe.state());
            let decision = Decision::hook(&alice, false);
            alice.socket.release_verdicts();
            decision.wait_made();
            assert!(!alice.session.is_closed());
        }
    }
}

/// Pins D-195: each restore that asks another server for a probe is an
/// attempt of its own, named in the replies: a late reply to an earlier
/// attempt for the same session changes nothing for the one waiting now. A
/// late `pending` does not make it wait for a server that does not answer,
/// a late `alive` does not end it.
#[test]
fn deviation_d195_a_late_reply_to_an_earlier_attempt_is_not_this_ones() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker.clone()));
    let alice = alice_on_websocket(&one, "alice-1");
    let reaches_one = |reaches: bool| {
        let mut nodes = lock(&broker.nodes);
        nodes.retain(|node| node.upgrade().is_some_and(|node| Arc::ptr_eq(&node, &two.node)));
        if reaches {
            nodes.push(Arc::downgrade(&one.node));
        }
    };

    // Attempt A: the session's server does not hear of it, and A gives up.
    reaches_one(false);
    let earlier = two.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    broker.wait_probing("alice-1", 1);
    two.clock.advance(PROBE_ACK_TIMEOUT);
    assert!(!is_restored(&earlier.join().expect("authenticated").1));
    let attempt_a = lock(&broker.commands)
        .iter()
        .find(|cmd| cmd.command == PROBE_COMMAND)
        .map(|cmd| decode::<ProbeRequest>(cmd).expect("a request"))
        .expect("A's request");

    // B, unanswered too, gets no longer wait from A's late `pending`.
    let waiting = two.connect_later("mallory-2", Some("mallory"), Some("alice-1"));
    broker.wait_probing("alice-1", 2);
    two.node.execute_remote_command(&attempt_a.reply(ProbeAnswer::Pending));
    two.clock.advance(PROBE_ACK_TIMEOUT);
    test_support::wait_until("B gives up", || waiting.is_finished());
    assert!(!is_restored(&waiting.join().expect("authenticated").1));

    // C, whose half-open session's server probes it, is not ended by A's
    // late `alive`: it restores the session.
    reaches_one(true);
    let restoring = two.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    two.node.execute_remote_command(&attempt_a.reply(ProbeAnswer::Alive));
    one.clock.advance(PROBE_TIMEOUT);
    assert_eq!(RESTORED_ALICE, restoring.join().expect("restored").1);
}

/// Pins D-195: a probe request that reaches the session's server only after
/// the restore gave up (no confirmation within 150 ms) starts a probe there,
/// but before the unanswered probe disconnects the session that server asks
/// the restore whether it still waits. It does not, so it does not answer:
/// the session stays, and is not held off, since nobody waited for that
/// probe. No two servers' clocks are compared.
#[test]
fn deviation_d195_a_probe_request_after_its_restore_gave_up_does_not_disconnect() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker.clone()));
    let alice = alice_on_websocket(&one, "alice-1");
    broker.hold_commands(PROBE_COMMAND);

    let restoring = two.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    broker.wait_probing("alice-1", 1);
    two.clock.advance(PROBE_ACK_TIMEOUT);
    assert!(!is_restored(&restoring.join().expect("authenticated").1), "a new session at once");

    broker.release_commands();
    assert_eq!(1, alice.pings(), "probed when the request came");
    let probe = alice.session.probe(PROBE_TIMEOUT, Duration::from_secs(60), None).expect("the pending probe");
    one.clock.advance(PROBE_TIMEOUT);
    test_support::wait_until("the question", || broker.published(PROBE_CHECK_COMMAND));
    one.clock.advance(PROBE_CHECK_WINDOW);
    test_support::wait_until("the probe settles", || probe.state().is_settled());
    assert_eq!(ProbeState::Stays, probe.state());
    assert!(!broker.published(PROBE_WAITING_COMMAND), "the restore that gave up does not answer");
    assert!(!alice.session.is_closed());
    let again = alice.session.probe(PROBE_TIMEOUT, Duration::from_secs(60), None).expect("a new probe");
    assert!(!Arc::ptr_eq(&probe, &again), "not held off");
}

/// Pins D-195: a restore asked whether it still waits, just before its own
/// deadline, says so and waits on past that deadline for the disconnect it
/// agreed to: the session's server disconnects the session, and the restore
/// takes it.
#[test]
fn deviation_d195_a_restore_that_says_it_waits_waits_for_the_disconnect() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker.clone()));
    let alice = alice_on_websocket(&one, "alice-1");
    let decision = Decision::hook(&alice, true);

    let restoring = two.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    test_support::wait_until("the confirmation", || broker.published(PROBE_REPLY_COMMAND));
    one.clock.advance(PROBE_TIMEOUT);
    decision.wait_held();
    two.clock.advance(PROBE_TIMEOUT + PROBE_MARGIN - Duration::from_millis(1));
    broker.hold_commands(PROBE_WAITING_COMMAND);
    decision.release();
    test_support::wait_until("the restore's answer", || broker.published(PROBE_WAITING_COMMAND));

    // Past its own deadline, the restore tries again rather than giving up.
    two.clock.advance(Duration::from_millis(2));
    // The second try from now began after the clock moved on.
    let tries = lock(&broker.takes).len();
    test_support::wait_until("another try", || lock(&broker.takes).len() > tries + 1);
    assert!(!restoring.is_finished(), "the restore waits as it said");
    broker.release_commands();
    assert_eq!(RESTORED_ALICE, restoring.join().expect("restored").1);
    assert!(alice.session.is_closed());
}

/// A restore on the server `two` of a half-open session on the server `one`
/// that has said it waits for the disconnect; its answer is held back from
/// `one`, and the entry is gone: it keeps trying without it.
struct Promised {
    broker: Arc<RecordingBroker>,
    two: Rig,
    alice: Client,
    restoring: JoinHandle<(Client, String)>,
    // Kept alive: the session's server and its decision hook.
    _one: Rig,
    _decision: Decision,
}

fn promised_restore() -> Promised {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker.clone()));
    let alice = alice_on_websocket(&one, "alice-1");
    let decision = Decision::hook(&alice, true);

    let restoring = two.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    test_support::wait_until("the confirmation", || broker.published(PROBE_REPLY_COMMAND));
    one.clock.advance(PROBE_TIMEOUT);
    decision.wait_held();
    broker.hold_commands(PROBE_WAITING_COMMAND);
    decision.release();
    test_support::wait_until("the restore's answer", || broker.published(PROBE_WAITING_COMMAND));
    assert!(broker.memory.take_session("alice-1", &mut |_| true).expect("taken").is_some(), "the entry goes");
    // The second try from now began without the entry.
    let tries = lock(&broker.takes).len();
    test_support::wait_until("tries without the entry", || lock(&broker.takes).len() > tries + 1);
    assert!(!restoring.is_finished(), "the restore waits as it said");
    Promised { broker, two, alice, restoring, _one: one, _decision: decision }
}

/// Pins D-195: a restore that said it waits keeps its word when its next
/// try finds no entry (here the entry is gone for a moment; a broker that
/// fails to read it is the same): it tries again until the time it promised,
/// rather than give a new session, and takes the entry the disconnect writes.
#[test]
fn deviation_d195_a_restore_that_said_it_waits_keeps_trying_without_the_entry() {
    let Promised { broker, alice, restoring, .. } = promised_restore();
    broker.release_commands();
    assert_eq!(RESTORED_ALICE, restoring.join().expect("restored").1);
    assert!(alice.session.is_closed());
}

/// Pins D-195: a restore that said it waits stops at once on an outcome
/// that trying again cannot change (here an entry that cannot be decoded):
/// the promise covers entries not there yet, not final ones.
#[test]
fn deviation_d195_a_final_outcome_ends_a_restore_that_said_it_waits() {
    let Promised { broker, restoring, .. } = promised_restore();
    broker.memory.commit_session("alice-1", &b"not an entry".to_vec()).expect("written");
    test_support::wait_until("the restore ends", || restoring.is_finished());
    assert!(!is_restored(&restoring.join().expect("authenticated").1));
}

/// Pins D-195: a restore that said it waits stops at once when the session
/// stays after all (its server answers `alive`).
#[test]
fn deviation_d195_a_session_that_stays_ends_a_restore_that_said_it_waits() {
    let Promised { broker, two, restoring, .. } = promised_restore();
    let request = lock(&broker.commands)
        .iter()
        .find(|cmd| cmd.command == PROBE_COMMAND)
        .map(|cmd| decode::<ProbeRequest>(cmd).expect("a request"))
        .expect("the request");
    two.node.execute_remote_command(&request.reply(ProbeAnswer::Alive));
    test_support::wait_until("the restore ends", || restoring.is_finished());
    assert!(!is_restored(&restoring.join().expect("authenticated").1));
}

/// Pins D-195: before a disconnect, all the restores on other servers that
/// asked for the probe are asked at once: both questions are out before
/// any answer, and one answer is enough.
#[test]
fn deviation_d195_all_restores_on_other_servers_are_asked_at_once() {
    let broker = RecordingBroker::with_sharing(true);
    let checks = Arc::new(ProbeChecks::new(ManualClock::new()));
    let probe = Arc::new(Probe::new(ProbeState::Pending));
    let requests: Vec<ProbeRequest> = (1..=2)
        .map(|attempt| ProbeRequest {
            sid: "alice-1".into(),
            identifiers: ALICE.into(),
            run: "r1".into(),
            from: format!("r{}", attempt + 1),
            attempt,
        })
        .collect();
    let asking: Arc<dyn Broker> = broker.clone();
    for request in &requests {
        probe.awaited_by(Awaiting::Remote(request.clone(), checks.clone(), asking.clone()));
    }
    let confirming = {
        let probe = probe.clone();
        std::thread::spawn(move || probe.confirm_gone())
    };
    let questions = || lock(&broker.commands).iter().filter(|cmd| cmd.command == PROBE_CHECK_COMMAND).count();
    test_support::wait_until("both questions", || questions() == 2);
    checks.answered(&requests[1].attempt_key());
    assert!(confirming.join().expect("confirmed"), "the second restore waits");
    assert_eq!(ProbeState::Gone, probe.state());
}

/// Pins D-195: the restore that awaits a probe is known before its ping
/// goes out: a verdict that comes as the ping is written (here the time to
/// answer runs out at once) finds it waiting, on this server and across
/// servers, and the session is restored.
#[test]
fn deviation_d195_a_verdict_as_the_ping_is_written_finds_the_restore_waiting() {
    for across in [false, true] {
        let broker = RecordingBroker::with_sharing(true);
        let (one, two) = (rig_on(broker.clone()), rig_on(broker));
        let alice = alice_on_websocket(&one, "alice-1");
        let decision = Decision::hook(&alice, false);
        let clock = one.clock.clone();
        *lock(&alice.socket.on_ping) = Some(Box::new(move || {
            clock.advance(PROBE_TIMEOUT);
            decision.wait_made();
        }));
        let restoring = if across { &two } else { &one }.connect_later("alice-2", None, Some("alice-1"));
        assert_eq!(RESTORED_ALICE, restoring.join().expect("restored").1, "across servers: {across}");
        assert!(alice.session.is_closed());
    }
}

/// Pins D-195: a restore that joins a probe while the restores on other
/// servers are asked whether they still wait is looked at too: here the
/// only one asked has stopped, and the restore that joined meanwhile on the
/// session's server has the session disconnected and restores it.
#[test]
fn deviation_d195_a_restore_that_joins_while_others_are_asked_is_looked_at() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker.clone()));
    let alice = alice_on_websocket(&one, "alice-1");
    broker.hold_commands(PROBE_COMMAND);
    let stopped = two.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    broker.wait_probing("alice-1", 1);
    two.clock.advance(PROBE_ACK_TIMEOUT);
    assert!(!is_restored(&stopped.join().expect("authenticated").1), "the first restore stops");
    broker.release_commands();
    assert_eq!(1, alice.pings(), "probed for the restore that stopped");

    one.clock.advance(PROBE_TIMEOUT);
    test_support::wait_until("the question", || broker.published(PROBE_CHECK_COMMAND));
    let joining = one.connect_later("alice-2", None, Some("alice-1"));
    broker.wait_probing("alice-1", 2);
    one.clock.advance(PROBE_CHECK_WINDOW);
    assert_eq!(RESTORED_ALICE, joining.join().expect("restored").1);
    assert!(alice.session.is_closed());
    assert_eq!(1, alice.pings(), "one probe for both");
}

/// Pins D-195: a question from the session's server that comes before its
/// `pending` reply (delayed here) confirms the probe: the restore, which
/// says it waits, does not poll the broker without pause once the time to
/// confirm has passed, and restores the session once the answers come.
#[test]
fn deviation_d195_a_question_before_the_confirmation_confirms_the_probe() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker.clone()));
    let alice = alice_on_websocket(&one, "alice-1");
    broker.hold_commands(PROBE_REPLY_COMMAND);
    broker.hold_commands(PROBE_WAITING_COMMAND);

    let restoring = two.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    one.clock.advance(PROBE_TIMEOUT);
    test_support::wait_until("the restore's answer", || broker.published(PROBE_WAITING_COMMAND));
    two.clock.advance(PROBE_ACK_TIMEOUT);
    // The second try from now began after the time to confirm had passed.
    let tries = lock(&broker.takes).len();
    test_support::wait_until("tries after the time to confirm", || lock(&broker.takes).len() > tries + 1);
    // A window to count the tries in (not a wait for an event): one per
    // 100 ms, not a broker call without pause.
    let (tries, window) = (lock(&broker.takes).len(), Instant::now());
    std::thread::sleep(Duration::from_millis(300));
    let (polled, elapsed) = (lock(&broker.takes).len() - tries, window.elapsed());
    let most = elapsed.as_millis() / PROBE_POLL.as_millis() + 2;
    assert!(polled as u128 <= most, "{polled} tries in {elapsed:?}");
    assert!(!restoring.is_finished(), "the restore waits as it said");

    broker.release_commands();
    assert_eq!(RESTORED_ALICE, restoring.join().expect("restored").1);
    assert!(alice.session.is_closed());
}

/// Pins D-195: the disconnect a timely verdict asks for is decided when it
/// runs: held back past the restore's deadline (a busy pool), it does not
/// close the session; the restore, which gave a new session, settled the
/// probe as the session staying.
#[test]
fn deviation_d195_a_disconnect_held_past_the_restores_deadline_does_not_close() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    let decision = Decision::hook(&alice, true);

    let restoring = rig.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    let probe = alice.session.probe(PROBE_TIMEOUT, Duration::from_secs(60), None).expect("the pending probe");
    rig.clock.advance(PROBE_TIMEOUT);
    decision.wait_held();
    rig.clock.advance(PROBE_MARGIN);
    assert!(!is_restored(&restoring.join().expect("authenticated").1), "the restore gave up");
    assert_eq!(ProbeState::Stays, probe.state());

    decision.release();
    decision.wait_made();
    assert!(!alice.session.is_closed());
}

/// Pins D-195: a restore that ends without the session for any reason (here
/// its own client left while it waited) settles the probe as the session
/// staying: the probe can no longer disconnect the session.
#[test]
fn deviation_d195_a_restore_whose_client_left_does_not_disconnect() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    let client = rig.client("alice-2", None, Some("alice-1"));
    let (node, restoring) = (rig.node.clone(), client.session.clone());
    let authenticating = std::thread::spawn(move || {
        let _ = node.authenticate(&restoring, &[]);
    });
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    let probe = alice.session.probe(PROBE_TIMEOUT, Duration::from_secs(60), None).expect("the pending probe");
    client.session.close();
    authenticating.join().expect("the restore ends");
    assert_eq!(ProbeState::Stays, probe.state());
    let decision = Decision::hook(&alice, false);
    rig.clock.advance(PROBE_TIMEOUT);
    decision.wait_made();
    assert!(!alice.session.is_closed());
}

/// Pins D-195: a probe whose restore stopped waiting (its client left) does
/// not hold the session off, since the session did not stay through it: the
/// next restore probes the session again, and once the session stays
/// through that probe it is held off.
#[test]
fn deviation_d195_a_probe_whose_restore_left_does_not_hold_off() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    let client = rig.client("alice-2", None, Some("alice-1"));
    let (node, leaving) = (rig.node.clone(), client.session.clone());
    let authenticating = std::thread::spawn(move || {
        let _ = node.authenticate(&leaving, &[]);
    });
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    client.session.close();
    authenticating.join().expect("the restore ends");

    let restoring = rig.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    test_support::wait_until("the next probe's ping", || alice.pings() == 2);
    alice.session.handle_native_pong();
    assert!(!is_restored(&restoring.join().expect("authenticated").1));
    let (_, first) = restore_while_connected(&rig, "mallory-2", "alice-1");
    assert!(!is_restored(&first), "{first}");
    assert_eq!(2, alice.pings(), "held off once the session stayed");
}

/// Pins D-218 with D-195: a restore on the session's own server that joins a probe a
/// restore on another server asked for, and stops (its client left), leaves
/// the probe to that restore: the session, whose connection does not
/// answer, is disconnected for it, and the other server restores it.
#[test]
fn deviation_d218_a_restore_that_leaves_a_shared_probe_leaves_it_to_the_others() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker.clone()));
    let alice = alice_on_websocket(&one, "alice-1");
    let restoring = two.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);

    let client = one.client("alice-3", None, Some("alice-1"));
    let (node, leaving) = (one.node.clone(), client.session.clone());
    let joining = std::thread::spawn(move || {
        let _ = node.authenticate(&leaving, &[]);
    });
    broker.wait_probing("alice-1", 2);
    client.session.close();
    joining.join().expect("the restore ends");
    assert_eq!(1, alice.pings(), "one probe for both restores");

    one.clock.advance(PROBE_TIMEOUT);
    let (_, first) = restoring.join().expect("restored");
    assert_eq!(RESTORED_ALICE, first);
    assert!(alice.session.is_closed());
    one.await_teardown(&alice);
}

/// Pins D-195: a session that closes while its probe is pending (its client
/// left) writes its entry, and the waiting restore takes it at once.
#[test]
fn deviation_d195_a_session_closing_during_its_probe_is_restored() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");

    let restoring = rig.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    rig.drop_connection(&alice);
    let (_, first) = restoring.join().expect("restored");
    assert_eq!(RESTORED_ALICE, first);
    assert_eq!([1, 0], rig.restore_counters());
}

/// Pins D-195 with D-084: a remote disconnect of the session's identifiers
/// while its probe is pending closes it, and its entry is not restored.
#[test]
fn deviation_d195_a_remote_disconnect_during_a_probe_is_not_restored() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");

    let restoring = rig.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    remote_disconnect(&rig, ALICE);
    alice.until_close();
    let (_, first) = restoring.join().expect("authenticated");
    assert!(!is_restored(&first), "{first}");
    assert_eq!([0, 1], rig.restore_counters());
}

/// Pins D-195: with a store that every server shares, a restore that finds
/// the session connected to another server asks that server (a remote
/// command) to probe it; a half-open connection does not answer, that server
/// disconnects the session, which writes its entry again, and the restore,
/// which tries again meanwhile, takes it.
#[test]
fn deviation_d195_a_session_on_another_server_whose_connection_does_not_answer_is_restored() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker));
    let alice = alice_on_websocket(&one, "alice-1");

    let restoring = two.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    one.clock.advance(PROBE_TIMEOUT);
    let (_, first) = restoring.join().expect("restored");
    assert_eq!(RESTORED_ALICE, first);
    assert_eq!([1, 0], two.restore_counters());
    assert!(alice.session.is_closed());
    one.await_teardown(&alice);
}

/// Pins D-195: a server that does not confirm the probe within 150 ms (gone,
/// or one that does not know the command) leaves the session as it is: the
/// restore gets a new session.
#[test]
fn deviation_d195_a_probe_no_server_confirms_gives_a_new_session() {
    let broker = RecordingBroker::with_sharing(true);
    let (one, two) = (rig_on(broker.clone()), rig_on(broker.clone()));
    let _alice = alice_on_websocket(&one, "alice-1");
    lock(&broker.nodes).retain(|node| node.upgrade().is_some_and(|node| Arc::ptr_eq(&node, &two.node)));

    let restoring = two.connect_later("mallory-1", Some("mallory"), Some("alice-1"));
    broker.wait_probing("alice-1", 1);
    two.clock.advance(PROBE_ACK_TIMEOUT);
    assert!(!is_restored(&restoring.join().expect("authenticated").1));
    assert_eq!([0, 1], two.restore_counters());
}

/// Pins D-195: the probe commands are for servers only: from the
/// application (a broadcast), they are dropped and counted as broadcasts
/// that failed, and the session is not pinged.
#[test]
fn deviation_d195_the_application_cannot_send_the_probe_commands() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    let run = rig.node.instance().to_owned();
    let request =
        ProbeRequest { sid: "alice-1".into(), identifiers: ALICE.into(), run: run.clone(), from: run, attempt: 1 };
    let counter = |name| rig.metrics.counter(name).map_or(0, |c| c.value());
    let publications = counter(METRICS_PUBLICATIONS);

    let commands = [request.command(), request.reply(ProbeAnswer::Alive), request.check(), request.waiting()];
    for cmd in &commands {
        let payload = cabby_core::gojson::to_string(cmd);
        rig.node.handle_broadcast(payload.as_bytes()).expect("handled");
        rig.node.handle_pub_sub(payload.as_bytes());
    }
    assert_eq!(0, alice.pings());
    assert_eq!(2 * commands.len() as u64, counter(METRICS_UNKNOWN_BROADCAST), "counted as broadcasts that failed");
    assert_eq!(publications, counter(METRICS_PUBLICATIONS), "and only so");

    rig.node.execute_remote_command(&request.command());
    assert_eq!(1, alice.pings(), "from another server, it is a probe");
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

/// A client that closes and comes back at once may present its id before
/// the session's disconnect has written its entry again: the restore waits
/// for it (briefly) and restores the session.
#[test]
fn a_session_disconnecting_meanwhile_is_restored() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    let leaving = alice.session.clone();
    // Runs after the first take, which finds the session connected.
    *lock(&rig.broker.on_restore) = Some(Box::new(move || leaving.disconnect("", CLOSE_ABNORMAL_CLOSURE)));

    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!([1, 0], rig.restore_counters());
}

/// Whether the cache entry of `sid` says that its session is connected.
fn marked_connected(rig: &Rig, sid: &str) -> bool {
    let data = rig.broker.restore_session(sid).expect("a read").expect("an entry");
    super::session::decode_cache_entry(&data).expect("an entry").live.is_some()
}

/// A command's commit made while its session was connected, still on its
/// way to the broker when the session goes, does not leave the entry marked
/// connected: the write of the disconnect waits for it, and comes last.
#[test]
fn a_commit_on_its_way_when_the_session_goes_does_not_leave_it_marked_connected() {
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
    assert!(!marked_connected(&rig, "alice-1"), "the entry says alice is connected");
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

/// A disconnect whose write of the entry fails (the broker did not answer)
/// leaves the entry saying that the session is connected, so the node
/// writes it again 1 s later, then after 2 s, 4 s, ... while it fails: once
/// written, the session is restored.
#[test]
fn a_failed_write_of_a_disconnect_is_made_again_until_it_is_written() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    let commits = rig.broker.commits_for("alice-1");
    rig.broker.fail_commits(&[false, false]);
    rig.drop_connection(&alice);
    assert!(marked_connected(&rig, "alice-1"), "the failed write left the entry as it was");

    rig.clock.advance(Duration::from_secs(1));
    eventually("a second try, failed, and the next one set", || {
        lock(&rig.broker.failing_commits).is_empty() && rig.clock.armed() == 1
    });
    assert!(marked_connected(&rig, "alice-1"));
    rig.clock.advance(Duration::from_secs(1));
    rig.clock.advance(Duration::from_secs(1));
    eventually("the third try writes the entry", || rig.broker.commits_for("alice-1") > commits);
    assert!(!marked_connected(&rig, "alice-1"), "the entry says alice is connected");

    let (restored, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
}

/// A failed write of a disconnect that did reach the broker (its answer was
/// lost) is not made again over an entry taken since: the node reads the
/// entry first, and writes it only while it still says that the session
/// is connected.
#[test]
fn a_write_of_a_disconnect_that_reached_the_broker_is_not_made_again() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.broker.fail_commits(&[true]);
    rig.drop_connection(&alice);
    let commits = rig.broker.commits_for("alice-1");
    let (_, first) = rig.connect("alice-2", None, Some("alice-1"));
    assert!(is_restored(&first), "{first}");

    let reads = rig.broker.reads_of("alice-1");
    rig.clock.advance(Duration::from_secs(1));
    eventually("the node reads the entry again", || rig.broker.reads_of("alice-1") > reads);
    assert_eq!(None, rig.broker.restore_session("alice-1").expect("a read"), "the taken entry is back");
    assert_eq!(commits, rig.broker.commits_for("alice-1"));
}

/// A client whose connection drops while its session is being restored,
/// before it was welcomed under a new id, comes back with the same id: the
/// restore puts the entry it took back, and the next connection restores it.
#[test]
fn a_restore_whose_client_leaves_before_its_welcome_leaves_the_session_restorable() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let leaving = rig.client("alice-2", None, Some("alice-1"));
    let session = leaving.session.clone();
    // Runs once the entry is taken.
    *lock(&rig.broker.on_restore) = Some(Box::new(move || session.disconnect("", CLOSE_ABNORMAL_CLOSURE)));
    assert_eq!(None, rig.node.authenticate(&leaving.session, &[]).expect("authenticate"));
    assert_eq!(1, rig.app.authentications(), "alice's own only: the client has gone");

    let (restored, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!([1, 0], rig.restore_counters());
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

/// A client whose connection drops while its session's presence moves to
/// the new id, before the welcome under that id, comes back with the same
/// id: the restore gives back the entry it took and the presence it moved,
/// and leaves nothing under the id the client never got.
#[test]
fn a_restore_whose_client_leaves_while_its_presence_moves_leaves_the_session_restorable() {
    let rig = rig();
    alice_present_and_gone(&rig);

    let leaving = rig.client("alice-2", None, Some("alice-1"));
    let session = leaving.session.clone();
    *lock(&rig.broker.on_presence_restore) = Some(Box::new(move || session.disconnect("", CLOSE_ABNORMAL_CLOSURE)));
    assert_eq!(None, rig.node.authenticate(&leaving.session, &[]).expect("authenticate"));
    assert_eq!([0, 0], rig.restore_counters(), "a client that left is not counted");
    assert_eq!(None, rig.broker.restore_session("alice-2").expect("a read"), "an entry under the unsent id");

    let (restored, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
    assert_eq!(
        vec!["alice-1 -> alice-2", "alice-2 -> alice-1", "alice-1 -> alice-3"],
        *lock(&rig.broker.presence_moves),
        "the presence went back with the entry, then to the restored session"
    );
    assert_eq!([1, 0], rig.restore_counters());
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
    rig.assert_given_back();
    assert_eq!(Vec::<String>::new(), rig.broker.writes_for("alice-2"), "an entry under the unsent id");

    let (restored, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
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
    rig.assert_given_back_after(&detached);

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
    assert_eq!(r#"{"type":"welcome","sid":"alice-2","restored":true,"restored_ids":["chat"]}"#, leaving.next());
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
    let session = Session::new(&rig.node, conn.clone(), "/cable", None, "alice-2", cached_opts(Some("alice-1")));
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

/// A restore whose welcome the session's queue refuses (the client is too
/// slow: frames over `max_pending_size` wait ahead of it) does not count the
/// client as welcomed: the client never gets the new id, so the restore
/// gives the entry back, the application gets no Disconnect call, and the
/// client restores the session with its previous id.
#[test]
fn a_restore_whose_welcome_the_queue_refuses_leaves_the_session_restorable() {
    let rig = rig();
    alice_present_and_gone(&rig);

    let mut opts = cached_opts(Some("alice-1"));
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
    rig.assert_given_back_after(&detached);

    let (restored, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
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
    let session = Session::new(&rig.node, conn.clone(), "/cable", None, "alice-2", cached_opts(Some("alice-1")));
    let (failing, closed) = (session.clone(), conn.clone());
    *lock(&rig.broker.on_restore) = Some(Box::new(move || {
        failing.send_json_transmission(r#"{"type":"early"}"#);
        eventually("the failed write closes the connection", || closed.closed.load(Ordering::SeqCst));
    }));
    assert_eq!(None, rig.node.authenticate(&session, &[]).expect("authenticate"));
    assert!(session.is_closed());
    rig.assert_given_back();
    assert_eq!([0, 0], rig.restore_counters(), "a client that left is not counted");

    let (restored, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
}

/// A restore whose welcome the connection refuses at once (it has failed:
/// the client is gone) does not count the client as welcomed: the restore
/// gives the entry back, the application gets no Disconnect call, and the
/// client restores the session with its previous id. Before, the welcome
/// counted as queued, and the session's
/// disconnect wrote the entry under the id the client never got.
#[test]
fn a_restore_whose_welcome_the_connection_refuses_leaves_the_session_restorable() {
    let rig = rig();
    let alice = alice_subscribed(&rig, "alice-1");
    rig.drop_connection(&alice);

    let conn = Arc::new(Broken { nonblocking: true, ..Broken::default() });
    let session = Session::new(&rig.node, conn, "/cable", None, "alice-2", cached_opts(Some("alice-1")));
    // Detached by the restore or by the failed write's disconnect, whichever
    // comes first.
    let detached = rig.watch_detach(&session);
    assert_eq!(None, rig.node.authenticate(&session, &[]).expect("authenticate"));
    assert_eq!([0, 0], rig.restore_counters(), "a client that left is not counted");
    rig.assert_given_back_after(&detached);

    let (restored, first) = rig.connect("alice-3", None, Some("alice-1"));
    assert_eq!(r#"{"type":"welcome","sid":"alice-3","restored":true,"restored_ids":["chat"]}"#, first);
    assert_eq!(ALICE, restored.session.get_identifiers());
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

/// Pins D-084 with D-195: a restore that the broker's remote disconnects
/// refuse is refused before the session, still connected, is probed: the
/// restoring connection gets a new session at once, and the session is
/// neither pinged nor disconnected.
#[test]
fn deviation_d084_a_restore_the_broker_refuses_does_not_probe_the_session() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");
    kept_by_the_broker(&rig, ALICE, 0);

    let restoring = rig.connect_later("alice-2", Some("alice"), Some("alice-1"));
    test_support::wait_until("a new session, without a probe", || restoring.is_finished());
    assert_eq!(r#"{"type":"welcome","sid":"alice-2"}"#, restoring.join().expect("connected").1);
    assert_eq!(0, alice.pings());
    assert!(!alice.session.is_closed());
}

/// Pins D-084 with D-195: a restore that probes a connected session asks
/// the broker before the probe, and again on each try after it (once the
/// session has gone, before it restores the entry).
#[test]
fn deviation_d084_a_restore_asks_the_broker_again_after_a_probe() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");

    let restoring = rig.connect_later("alice-2", None, Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    assert_eq!(1, rig.broker.revocation_reads.load(Ordering::SeqCst), "before the probe");
    rig.clock.advance(PROBE_TIMEOUT);
    let (_, first) = restoring.join().expect("restored");
    assert_eq!(RESTORED_ALICE, first);
    let reads = rig.broker.revocation_reads.load(Ordering::SeqCst);
    assert!(reads >= 2, "asked again after the probe: {reads} reads");
}

/// Pins D-084 with D-195: a remote disconnect that another server writes to
/// the broker while a restore waits for its probe refuses the restore once
/// the probed session has gone: the client is authenticated instead.
#[test]
fn deviation_d084_a_remote_disconnect_kept_during_a_probe_refuses_the_restore() {
    let rig = rig();
    let alice = alice_on_websocket(&rig, "alice-1");

    let restoring = rig.connect_later("alice-2", Some("alice"), Some("alice-1"));
    test_support::wait_until("the probe's ping", || alice.pings() == 1);
    kept_by_the_broker(&rig, ALICE, 0);
    rig.clock.advance(PROBE_TIMEOUT);
    let (again, first) = restoring.join().expect("authenticated");
    assert_eq!(r#"{"type":"welcome","sid":"alice-2"}"#, first);
    assert!(again.session.subscriptions().channels().is_empty(), "nothing restored");
    assert_eq!([0, 1], rig.restore_counters());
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
