//! A connected client (upstream `node/session.go`).
//!
//! # Design
//!
//! A session is shared (`Arc<Session>`) by the transport's reader, its writer,
//! the node, the hub's gate threads and the disconnect queue. Each piece of
//! mutable state has exactly one owner and lock, and no lock is held while
//! another component is called:
//!
//! * **Send path.** Producers (commands, the hub, timers) encode a frame into an
//!   `Arc<SentFrame>`. Broadcast frames are encoded once per encoder and shared
//!   between sessions (the hub's [`CachedEncodedMessage`]). On a non-blocking
//!   transport, when the writer is idle and nothing is queued, the frame goes
//!   straight to the transport without passing through the write queue; otherwise
//!   it is pushed into the session's mutex-guarded ring buffer so `send` never
//!   blocks on the connection. The queue accounts payload bytes; when the bytes
//!   still waiting reach `max_pending_size` the client is too slow: the queue is
//!   cleared and the session is disconnected with `too_slow` (upstream
//!   semantics).
//! * **Writer.** Upstream runs a writer goroutine per session. Here the writer
//!   is driven by an atomic state machine (`DETACHED`, `IDLE`, `BUSY`,
//!   `WAIT_WRITABLE`, `DONE`), so at most one write/drain runs per session,
//!   frames keep their FIFO order, and idle sessions cost no thread. Over a
//!   non-blocking transport (the WebSocket connection, which queues frames for
//!   its I/O task) writes run on the producer's thread without a thread switch;
//!   when a connection's queue is full the refused frame is parked and the writer
//!   waits in `WAIT_WRITABLE` until the connection signals space. Close frames,
//!   failed writes, and blocking transports use a drain on the node's task pool.
//!   Pings over a non-blocking transport are queued like other frames; over a
//!   blocking one they share a write lock with the drain.
//! * **Lifecycle.** `closed` (with the close token) and the Disconnect interest
//!   live under one small mutex; `connected` is an atomic that only changes
//!   under the registration lock, which serializes hub registration against
//!   disconnects (a session closing while it authenticates never stays in the hub).
//! * **Timers.** Upstream's single-timer scheme: the ping, pong, handshake, cache
//!   and presence deadlines share one cancellable timer from the injected
//!   [`Clock`], armed for the earliest deadline; a pong that leaves the earliest deadline
//!   as it is does not touch the timer. A fired timer only acts if it is still the
//!   current one (a generation check), and a closed session never re-arms. Callbacks
//!   hold a weak reference, so timers never keep a session alive.
//! * **Env and subscriptions** have their own locks; controller calls get a
//!   snapshot of the env, never a guard.
//! * **Memory.** Most sessions are idle, so a session holds only what tells it apart.
//!   Its settings are immutable and shared with the node's sessions that have the same
//!   ones ([`SettingsCache`]), which also lets every send read them without a lock; a
//!   change puts other settings in their place. What few sessions need, or need only for
//!   a while, is made when it is needed: the logger (from the node's, for a record that
//!   is written), the close token (while a call to the application runs), the token
//!   buckets, the buffer of the write queue.
//! * **Memory ordering.** Two pairs of threads each write one value, then read the
//!   other's, and one of them must see the other's write: a producer (queue, then
//!   `writer`) and the writer going idle (`writer`, then queue), and a transport that
//!   becomes writable (`writable`, then `writer`) and the writer parking a frame
//!   (`writer`, then `writable`). These accesses are `SeqCst`; the others pass ownership
//!   on at most.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arc_swap::{ArcSwap, Guard};
use bytes::Bytes;
use cabby_core::broker::{Broker, BrokerError, Cacheable};
use cabby_core::common::{
    DisconnectMessage, Message, NO_PONG_REASON, REMOTE_DISCONNECT_REASON, Reply, SERVER_RESTART_REASON,
    SLOW_CLIENT_REASON, SessionEnv, StringMap, UNAUTHORIZED_REASON,
};
use cabby_core::encoders::{EncodedMessageJson, Encoder, FrameType, Json, SentFrame};
use cabby_core::gojson::deep::DeepNestingError;
use cabby_core::logger::{LogValue, LogValuer, Logger, compact_value, compact_value_bytes};
use cabby_core::utils::{Item, PushResult, Queue};
use cabby_core::{log_debug, log_error, log_warn};
use serde::Serialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::call_context::with_close_context;
use super::live_hold::{Check, HoldGuard, Keep, Latest, LiveHolds};
use super::ping::PingPrecision;
use super::session_env::KeptEnv;
use super::{
    CLOSE_ABNORMAL_CLOSURE, CLOSE_GOING_AWAY, CLOSE_NORMAL_CLOSURE, Clock, DisconnectReason, METRICS_DATA_RECEIVED,
    METRICS_DATA_SENT, METRICS_DISCONNECTED_SLOW_CLIENTS, METRICS_FAILED_COMMAND_RECEIVED, METRICS_FAILED_SENT,
    METRICS_RECEIVED_MSG, METRICS_SENT_MSG, METRICS_WRITE_TIMEOUT, Node, NodeError, SessionLimits, SubscriptionState,
    SystemClock, Timer,
};
use crate::metrics::{CounterHandle, Instrumenter, NoopMetrics};
use crate::pusher::users::SignedIn;

/// A connection write or read failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ConnectionError(pub String);

impl ConnectionError {
    /// Whether the peer closed the connection normally (upstream `ws.IsCloseError`:
    /// a WebSocket close with status 1000, 1001 or 1005). Transports report such
    /// closes with gorilla/websocket's texts, `websocket: close <code> ...`.
    pub fn is_close(&self) -> bool {
        ["websocket: close 1000", "websocket: close 1001", "websocket: close 1005"]
            .iter()
            .any(|p| self.0.starts_with(p))
    }

    /// Whether the failure is a write deadline (Go `net.Error.Timeout()`; Go
    /// network errors read `i/o timeout`).
    pub fn is_timeout(&self) -> bool {
        self.0.contains("timeout")
    }

    /// Why the server ends a session whose connection failed so: a frame the
    /// WebSocket protocol does not allow, or a write deadline missed. `None`
    /// for a close (whatever its reason text) or a lost connection.
    /// Transports report frames with gorilla/websocket's texts,
    /// `websocket: <what was wrong>` (a protocol error, `read limit exceeded`,
    /// `invalid UTF-8 in text frame`); closes read `websocket: close ...`.
    pub fn disconnect_reason(&self) -> Option<DisconnectReason> {
        match self.0.strip_prefix("websocket: ") {
            Some(rest) if rest.starts_with("close ") => None,
            Some(_) => Some(DisconnectReason::InvalidFrame),
            None if self.is_timeout() => Some(DisconnectReason::TooSlow),
            None => None,
        }
    }
}

/// The underlying transport (upstream `node.Connection`). `deadline` bounds a write.
pub trait Connection: Send + Sync {
    fn write(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError>;
    fn write_binary(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError>;
    fn write_ping(&self, deadline: Instant) -> Result<(), ConnectionError>;
    fn read(&self) -> Result<Vec<u8>, ConnectionError>;
    fn close(&self, code: i32, reason: &str);

    /// The session is closing: what is left to write has the transport's
    /// write timeout to go, not more (a stream response's stall limit, D-202).
    fn closing(&self) {}

    /// Writes a shared frame: text, binary, or close (with its code and reason).
    /// Transports that can reference the payload instead of copying it (the hub
    /// encodes a broadcast once for every session) override this.
    fn write_frame(&self, frame: &Arc<SentFrame>, deadline: Instant) -> Result<(), ConnectionError> {
        match frame.frame_type {
            FrameType::Text => self.write(&frame.payload, deadline),
            FrameType::Binary => self.write_binary(&frame.payload, deadline),
            FrameType::Close => {
                self.close(frame.close_code, &frame.close_reason);
                Ok(())
            }
        }
    }

    /// Whether the transport queues writes without blocking: it implements
    /// [`Connection::try_write_frame`] and calls the writable handler. Sessions
    /// over such transports write from the producer's thread instead of a pool
    /// thread (see the module docs).
    fn nonblocking(&self) -> bool {
        false
    }

    /// Queues a text or binary frame without blocking: `Ok(false)` when the
    /// transport cannot take it now, in which case it calls the writable handler
    /// once it can (or once it has failed). `timeout` bounds the write, from when the
    /// transport starts it (producers do not read the clock).
    fn try_write_frame(&self, frame: &Arc<SentFrame>, timeout: Duration) -> Result<bool, ConnectionError> {
        self.write_frame(frame, deadline_after(timeout)).map(|()| true)
    }

    /// Sets the handler [`Connection::try_write_frame`] promises to call after
    /// refusing a frame.
    fn set_writable_handler(&self, _handler: Box<dyn Fn() + Send + Sync>) {}
}

/// Handles decoded client commands for sessions (upstream `node.Executor`).
pub trait Executor: Send + Sync {
    fn handle_command(&self, session: &Arc<Session>, msg: &Message) -> Result<(), NodeError>;
    fn disconnect(&self, session: &Arc<Session>) -> Result<(), NodeError>;

    /// Whether `msg` only touches the session itself (never the controller, the
    /// broker or anything else that may block), so it can run on the transport's
    /// thread when the session has nothing else queued (client pings).
    fn is_inline(&self, _msg: &Message) -> bool {
        false
    }

    /// The time source sessions of this executor schedule their timers on (the
    /// node's clock). `None` keeps the session's own clock.
    fn clock(&self) -> Option<Arc<dyn Clock>> {
        None
    }

    /// Whether a client message of `session` that needs a deeper decode than
    /// the default decoder makes may have it, on a deep-nesting thread: the
    /// node charges it a command token when it limits commands, which the
    /// message's command then uses (D-216). `false` drops it before the
    /// decode.
    fn admits_deep_message(&self, _session: &Arc<Session>) -> bool {
        true
    }

    /// Whether a remote disconnect of `session`'s identifiers that the hub
    /// carries out ends it, and then whether its client may reconnect, as the
    /// command says (`reconnect`) or otherwise. `None` for a session that
    /// came after the command (D-251).
    fn remote_disconnect_of(&self, _session: &Session, reconnect: bool) -> Option<bool> {
        Some(reconnect)
    }
}

/// Session construction options (upstream `SessionOption` functions `With*`).
pub enum SessionOption {
    /// `WithPingInterval` (zero disables pings).
    PingInterval(Duration),
    /// `WithPingPrecision`.
    PingPrecision(PingPrecision),
    /// `WithEncoder`.
    Encoder(Arc<dyn Encoder + Send + Sync>),
    /// `WithExecutor`.
    Executor(Arc<dyn Executor>),
    /// `WithHandshakeMessageDeadline`: also means "do not authenticate on connect".
    HandshakeMessageDeadline(Instant),
    /// `WithMetrics`.
    Metrics(Arc<dyn Instrumenter>),
    /// `WithKeepaliveIntervals(sessionsTTL, presenceTTL)`: how often to touch the
    /// session cache and the presence records while connected.
    KeepaliveIntervals { sessions_ttl: Duration, presence_ttl: Duration },
    /// `WithPrevSID`: the session to restore from.
    PrevSid(String),
    /// `WithPongTimeout`.
    PongTimeout(Duration),
    /// `WithWriteTimeout`.
    WriteTimeout(Duration),
    /// `WithMaxPendingSize` (bytes of queued frames; 0 is unlimited).
    MaxPendingSize(u64),
    /// `InactiveSession`: no timers, no writer, not registered in the hub.
    Inactive,
    /// The request's `X-Request-ID` in the session's log context, as
    /// `request_id` (Cabby, D-137).
    RequestId(String),
}

// Writer states.
/// No writer attached yet: frames wait in the queue.
const WRITER_DETACHED: u8 = 0;
/// Attached, `refused` is empty and no drain is running.
const WRITER_IDLE: u8 = 1;
/// A drain (or fast-path direct write) is running.
const WRITER_BUSY: u8 = 2;
/// Stopped after a close frame or a failed write (upstream's writer returned).
const WRITER_DONE: u8 = 3;
/// A non-blocking write was refused (`refused` holds the frame); waiting for
/// the transport's writable callback to resume draining.
const WRITER_WAIT_WRITABLE: u8 = 4;

/// Outcome of a non-blocking write of one frame while the caller holds `WRITER_BUSY`.
enum NonblockingSend {
    /// Accepted by the transport; caller still owns `WRITER_BUSY`.
    Sent,
    /// Ownership handed off (`WRITER_WAIT_WRITABLE` or pool drain spawned).
    HandedOff,
    /// The transport failed: ownership handed off to the pool drain, which
    /// handles the failure. The frame was not taken.
    Failed,
}

/// Initial capacity of the write queue (upstream `NewQueue(16)`).
const WRITE_QUEUE_CAPACITY: usize = 16;

/// Default write deadline (upstream `BuildSession`).
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// The longest timer interval a session keeps (about ten years): longer pong,
/// keepalive and write intervals are clamped (D-054). Pings are limited to
/// [`MAX_PING_INTERVAL`].
pub const MAX_TIMER_INTERVAL: Duration = Duration::from_secs(10 * 365 * 24 * 60 * 60);

/// The instant `timeout` from now. A timeout beyond what the clock can represent is
/// none in practice (about 136 years).
pub(crate) fn deadline_after(timeout: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(timeout).unwrap_or_else(|| now + Duration::from_secs(u64::from(u32::MAX)))
}

fn bounded(d: Duration) -> Duration {
    d.min(MAX_TIMER_INTERVAL)
}

/// The deadline of a timer `interval` after `now`; none for a zero interval,
/// which turns the timer off.
fn timer_deadline(now: Instant, interval: Duration) -> Option<Instant> {
    (!interval.is_zero()).then(|| now + interval)
}

/// The longest ping interval (upstream `MaxPingInterval`, a day).
pub const MAX_PING_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// Upstream `pingIntervalFromSeconds`: zero and negative values disable pings,
/// values above a day are a day.
pub fn ping_interval_from_seconds(sec: i64) -> Duration {
    match u64::try_from(sec) {
        Ok(0) | Err(_) => Duration::ZERO,
        Ok(sec) => Duration::from_secs(sec).min(MAX_PING_INTERVAL),
    }
}

fn lock<T: ?Sized>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn read<T: ?Sized>(l: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    l.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T: ?Sized>(l: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    l.write().unwrap_or_else(PoisonError::into_inner)
}

/// The counters of every frame sent and every message received.
#[derive(Clone)]
struct HotCounters {
    sent_msg: CounterHandle,
    data_sent: CounterHandle,
    received_msg: CounterHandle,
    data_received: CounterHandle,
}

impl HotCounters {
    fn of(metrics: &Arc<dyn Instrumenter>) -> Self {
        let counter = |name| CounterHandle::new(metrics, name);
        Self {
            sent_msg: counter(METRICS_SENT_MSG),
            data_sent: counter(METRICS_DATA_SENT),
            received_msg: counter(METRICS_RECEIVED_MSG),
            data_received: counter(METRICS_DATA_RECEIVED),
        }
    }
}

/// Collaborators and settings: set while a session is set up, read on every operation.
/// Never changed in place: sessions share them (see [`SettingsCache`]).
#[derive(Clone)]
struct Settings {
    encoder: Arc<dyn Encoder + Send + Sync>,
    executor: Option<Arc<dyn Executor>>,
    broker: Option<Arc<dyn Broker>>,
    metrics: Arc<dyn Instrumenter>,
    hot: HotCounters,
    clock: Arc<dyn Clock>,
    write_timeout: Duration,
    ping_interval: Duration,
    ping_precision: PingPrecision,
    native_ping: bool,
    pong_timeout: Duration,
    presence_interval: Duration,
    resume_interval: Duration,
    inactive: bool,
    /// The node of [`Session::new`]: it decides whether the keepalive may
    /// touch the cache entry (D-083, D-084).
    node: Weak<Node>,
    /// The node's logger, to which its sessions add their `sid`.
    log: Option<Logger>,
}

impl Settings {
    /// The settings of [`Session::build`], shared by every session made so.
    fn bare() -> Arc<Settings> {
        static BARE: OnceLock<Arc<Settings>> = OnceLock::new();
        Arc::clone(BARE.get_or_init(|| {
            let metrics: Arc<dyn Instrumenter> = Arc::new(NoopMetrics);
            Arc::new(Settings {
                encoder: Arc::new(Json),
                executor: None,
                broker: None,
                hot: HotCounters::of(&metrics),
                metrics,
                clock: Arc::new(SystemClock),
                write_timeout: DEFAULT_WRITE_TIMEOUT,
                ping_interval: Duration::ZERO,
                ping_precision: PingPrecision::Sec,
                native_ping: false,
                pong_timeout: Duration::ZERO,
                presence_interval: Duration::ZERO,
                resume_interval: Duration::ZERO,
                inactive: false,
                node: Weak::new(),
                log: None,
            })
        }))
    }

    /// The settings of a session of `node` made without options.
    fn of_node(node: &Arc<Node>) -> Settings {
        let config = node.config();
        let mut settings = Settings {
            executor: Some(node.weak() as Arc<dyn Executor>),
            broker: Some(node.broker()),
            clock: node.clock(),
            ping_interval: ping_interval_from_seconds(config.ping_interval),
            ping_precision: PingPrecision::parse(&config.ping_timestamp_precision),
            native_ping: config.enable_native_ping,
            node: Arc::downgrade(node),
            log: Some(node.logger()),
            ..Settings::clone(&Settings::bare())
        };
        settings.set_metrics(node.instrumenter());
        settings
    }

    fn set_metrics(&mut self, metrics: Arc<dyn Instrumenter>) {
        self.hot = HotCounters::of(&metrics);
        self.metrics = metrics;
    }

    fn set_executor(&mut self, executor: Arc<dyn Executor>) {
        if let Some(clock) = executor.clock() {
            self.clock = clock;
        }
        self.executor = Some(executor);
    }

    /// Whether these are the settings `other`, of a session of the same node.
    fn is_same(&self, other: &Settings) -> bool {
        // Every field is named, so that none is forgotten.
        let Settings {
            encoder,
            executor,
            broker,
            metrics,
            hot: _,
            clock,
            write_timeout,
            ping_interval,
            ping_precision,
            native_ping,
            pong_timeout,
            presence_interval,
            resume_interval,
            inactive,
            node,
            log: _,
        } = self;
        let same_executor = match (executor, &other.executor) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (a, b) => a.is_none() && b.is_none(),
        };
        let same_broker = match (broker, &other.broker) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (a, b) => a.is_none() && b.is_none(),
        };
        same_executor
            && same_broker
            && Arc::ptr_eq(encoder, &other.encoder)
            && Arc::ptr_eq(metrics, &other.metrics)
            && Arc::ptr_eq(clock, &other.clock)
            && *write_timeout == other.write_timeout
            && *ping_interval == other.ping_interval
            && *ping_precision == other.ping_precision
            && *native_ping == other.native_ping
            && *pong_timeout == other.pong_timeout
            && *presence_interval == other.presence_interval
            && *resume_interval == other.resume_interval
            && *inactive == other.inactive
            && Weak::ptr_eq(node, &other.node)
    }

    #[inline]
    fn record_sent(&self, bytes: u64) {
        self.hot.data_sent.add(bytes);
        self.hot.sent_msg.inc();
    }
}

/// The settings a node's sessions share: those used lately, so that sessions with the
/// same ones (nearly all of an endpoint's) hold them once. An entry that is asked for
/// again is kept over one that is not, such as the settings of a session with an encoder
/// of its own (a GraphQL session's), which no other session ever has.
#[derive(Default)]
pub(super) struct SettingsCache(Mutex<RecentSettings>);

#[derive(Default)]
struct RecentSettings {
    entries: Vec<(Weak<Settings>, bool)>,
    /// The entry to look at for the next replacement.
    next: usize,
}

impl SettingsCache {
    /// How many settings are remembered.
    const SIZE: usize = 16;

    /// `settings`, shared with the sessions that have the same ones.
    fn share(&self, settings: Settings) -> Arc<Settings> {
        let mut recent = lock(&self.0);
        for (entry, used) in &mut recent.entries {
            if let Some(shared) = entry.upgrade()
                && shared.is_same(&settings)
            {
                *used = true;
                return shared;
            }
        }
        let settings = Arc::new(settings);
        let entry = (Arc::downgrade(&settings), false);
        if recent.entries.len() < Self::SIZE {
            recent.entries.push(entry);
            return settings;
        }
        loop {
            let i = recent.next;
            recent.next = (i + 1) % Self::SIZE;
            let (old, used) = &mut recent.entries[i];
            if !std::mem::take(used) || old.strong_count() == 0 {
                recent.entries[i] = entry;
                return settings;
            }
        }
    }
}

impl std::fmt::Debug for SettingsCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SettingsCache").field("entries", &lock(&self.0).entries.len()).finish()
    }
}

/// What tells a session apart from others with the same settings.
struct Identity {
    /// Shared with the hub.
    uid: Arc<str>,
    prev_sid: Box<str>,
    /// The request's `X-Request-ID`, for the session's log records (D-137).
    request_id: Box<str>,
    /// Set by [`Session::set_logger`], in place of the one made from the node's.
    log: Option<Box<Logger>>,
}

/// Lifecycle state (upstream `mu`).
#[derive(Default)]
struct Lifecycle {
    closed: bool,
    disconnect_interest: bool,
    /// An undecodable message ended the reading of commands (D-074).
    discarding: bool,
    /// The application authenticated the session, or it was restored from
    /// the cache: only such sessions are cached (D-083).
    authenticated: bool,
    /// When the application authenticated it (unix microseconds; `None`:
    /// unknown, e.g. restored from an entry without the time). Kept in the
    /// cache entry and carried over by restores (D-084).
    authenticated_at: Option<i64>,
    /// The original JWT expiration in Unix seconds, also after a restore.
    expires_at: Option<i64>,
    /// A remote disconnect closed the session: its cache entry is marked
    /// unrecoverable and deleted when it disconnects (AnyCable 1.6.23).
    unrecoverable: bool,
    /// Where the node's record of remote disconnects stood when the session
    /// connected: a later one of the user it signs in as refuses it (D-251).
    revocations_seen: u64,
    /// The user a Pusher session is signed in as (D-251).
    signed_in: Option<Box<SignedIn>>,
    /// Why the server ends the session, once it has decided to (D-199).
    disconnect_reason: Option<DisconnectReason>,
    #[expect(clippy::box_collection, reason = "few applications keep any: a session holds a pointer, not a table")]
    internal_state: Option<Box<HashMap<String, Value>>>,
    /// Cancelled when the session closes, if somebody waits for that.
    close_token: Option<CloseToken>,
}

/// The token that tells who waits for it that the session closed.
#[derive(Default)]
struct CloseToken {
    token: CancellationToken,
    /// The calls to the application that run with it: it goes with the last one.
    calls: usize,
    /// Given out by [`Session::close_context`]: it stays until the session closes.
    kept: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimerEvent {
    Handshake,
    Presence,
    Expire,
    Ping,
    Pong,
}

/// Upstream `SessionTimers`: deadlines sharing one timer.
#[derive(Default)]
struct Timers {
    ping: Option<Instant>,
    handshake: Option<Instant>,
    pong: Option<Instant>,
    resume: Option<Instant>,
    presence: Option<Instant>,
    /// `Start` was called: scheduling arms the timer from now on.
    started: bool,
    /// The session closed: nothing is armed again.
    stopped: bool,
    /// The deadline the timer was last armed for. It may have fired meanwhile.
    armed: Option<(TimerEvent, Instant)>,
    timer: Option<Box<dyn Timer>>,
    generation: u64,
}

impl Timers {
    /// The earliest deadline, ties resolved in upstream's order (ping, handshake,
    /// pong, cache, presence; a later one wins only when strictly earlier).
    fn earliest(&self) -> Option<(TimerEvent, Instant)> {
        let mut best: Option<(TimerEvent, Instant)> = None;
        for (ev, at) in [
            (TimerEvent::Ping, self.ping),
            (TimerEvent::Handshake, self.handshake),
            (TimerEvent::Pong, self.pong),
            (TimerEvent::Expire, self.resume),
            (TimerEvent::Presence, self.presence),
        ] {
            if let Some(at) = at
                && best.is_none_or(|(_, b)| at < b)
            {
                best = Some((ev, at));
            }
        }
        best
    }
}

impl Drop for Timers {
    /// A session dropped without having been closed leaves no timer behind.
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.stop();
        }
    }
}

/// A client session (upstream `node.Session`). Shared as `Arc<Session>` between
/// the transport, the node, the hub and the disconnect queue.
pub struct Session {
    me: Weak<Session>,
    conn: Arc<dyn Connection>,
    /// Replaced as a whole, with the lock of `identity` held.
    settings: ArcSwap<Settings>,
    identity: RwLock<Identity>,
    env: Mutex<KeptEnv>,
    subscriptions: SubscriptionState,
    lifecycle: Mutex<Lifecycle>,
    connected: AtomicBool,
    moved: AtomicBool,
    /// See [`Session::restore_token`].
    restore_token: [u8; 16],
    /// Serializes hub registration with disconnects (upstream `rmu`).
    registration: Mutex<()>,
    /// Held across each write of the session's cache entry, from its
    /// serialization to the broker's answer, so the writes reach the broker
    /// in the order they were made; says whether the session writes its
    /// entry (see [`Session::cache_entry`]).
    cache_entry: Mutex<EntryState>,
    /// Serializes connection writes (upstream `wmu`).
    write_lock: Mutex<()>,
    write_queue: Queue<Arc<SentFrame>>,
    writer: AtomicU8,
    max_pending_size: AtomicU64,
    timers: Mutex<Timers>,
    /// Commands go through the Pusher executor: only such sessions may
    /// subscribe to `$pusher`.
    pusher: AtomicBool,
    /// The transport queues writes without blocking ([`Connection::nonblocking`]).
    nonblocking: bool,
    /// A frame the non-blocking transport refused: written first once it is writable.
    refused: Mutex<Option<Arc<SentFrame>>>,
    /// The transport signalled that it is writable again (see `drain_nonblocking`).
    writable: AtomicBool,
    /// Live messages held while a subscription's history is sent (D-106).
    holds: LiveHolds,
    /// Its cache touch waits in the node's queue ([`super::touches`]), which
    /// reads and writes the flag under the queue's lock.
    pub(super) touch_queued: AtomicBool,
    /// Its token buckets (D-200), made at its first charge: none while the
    /// node limits no rate.
    limits: OnceLock<Box<SessionLimits>>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session").field("uid", &self.uid()).finish_non_exhaustive()
    }
}

/// The cache entry (upstream unexported `cacheEntry`), in Go's field order.
#[derive(Serialize)]
struct CacheEntryOut<'a> {
    ids: &'a str,
    subs: BTreeMap<String, Vec<String>>,
    cstate: Option<BTreeMap<&'a str, &'a str>>,
    istate: Option<BTreeMap<&'a str, BTreeMap<&'a str, &'a str>>>,
    #[serde(rename = "disc", skip_serializing_if = "std::ops::Not::not")]
    disconnectable: bool,
    #[serde(rename = "unrec", skip_serializing_if = "std::ops::Not::not")]
    unrecoverable: bool,
    /// Cabby only (D-084); Go ignores unknown fields when it restores an entry.
    #[serde(skip_serializing_if = "Option::is_none")]
    authenticated_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at: Option<i64>,
    tok: &'a str,
}

/// A decoded cache entry.
#[derive(Default)]
pub(super) struct CacheEntryIn {
    pub(super) ids: String,
    subs: HashMap<String, Vec<String>>,
    cstate: Option<StringMap>,
    istate: HashMap<String, StringMap>,
    disconnectable: bool,
    pub(super) unrecoverable: bool,
    pub(super) authenticated_at: Option<i64>,
    pub(super) expires_at: Option<i64>,
    tok: String,
}

/// Upstream `RestoreFromCache`'s error for an entry marked unrecoverable.
pub(super) const NOT_RECOVERABLE: &str = "session is not recoverable";

fn json_error(e: impl std::fmt::Display) -> NodeError {
    NodeError(e.to_string())
}

/// Who writes a session's cache entry ([`Session::cache_entry`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EntryState {
    /// The session: its commits and its disconnect write the entry.
    Held,
    /// No one yet: a restore took the entry and has not welcomed the session.
    /// A session that goes meanwhile writes no entry and makes no Disconnect
    /// call. Its previous credential has already been consumed.
    Restoring,
    /// No one: the session's disconnect made the entry's last write, or none
    /// for a restore that closed before the welcome.
    Released,
}

impl CacheEntryIn {
    pub(super) fn verify_restore_token(&self, token: &str) -> bool {
        !self.tok.is_empty()
            && !token.is_empty()
            && cabby_core::utils::constant_time_eq(self.tok.as_bytes(), token.as_bytes())
    }

    pub(super) fn subscription_count(&self) -> usize {
        self.subs.len()
    }

    /// The streams of its subscriptions.
    pub(super) fn streams(&self) -> impl Iterator<Item = &str> {
        self.subs.values().flatten().map(String::as_str)
    }
}

/// Decodes a cache entry like Go's `json.Unmarshal` into `cacheEntry`: field
/// names match exactly or case-insensitively, `null` leaves a field unset,
/// unknown fields are ignored. `Disconnectable`, the key of entries written by
/// AnyCable 1.6.21 and Cabby 0.5.3 and earlier, is read as `disc` (D-125).
pub(super) fn decode_cache_entry(cached: &[u8]) -> Result<CacheEntryIn, NodeError> {
    const FIELDS: [&str; 10] =
        ["ids", "subs", "cstate", "istate", "disc", "authenticated_at", "unrec", "disconnectable", "tok", "expires_at"];
    let value: Value = serde_json::from_slice(cached).map_err(json_error)?;
    let mut entry = CacheEntryIn::default();
    let Value::Object(map) = value else {
        if value.is_null() {
            return Ok(entry);
        }
        return Err(NodeError("json: cannot unmarshal into Go value of type node.cacheEntry".into()));
    };
    for (key, v) in map {
        if v.is_null() {
            continue;
        }
        match cabby_core::gojson::field_index(&key, &FIELDS) {
            Some(0) => entry.ids = serde_json::from_value(v).map_err(json_error)?,
            Some(1) => {
                let subs: HashMap<String, Option<Vec<String>>> = serde_json::from_value(v).map_err(json_error)?;
                entry.subs = subs.into_iter().map(|(k, v)| (k, v.unwrap_or_default())).collect();
            }
            Some(2) => entry.cstate = Some(serde_json::from_value(v).map_err(json_error)?),
            Some(3) => {
                let istate: HashMap<String, Option<StringMap>> = serde_json::from_value(v).map_err(json_error)?;
                entry.istate = istate.into_iter().map(|(k, v)| (k, v.unwrap_or_default())).collect();
            }
            Some(4 | 7) => entry.disconnectable = serde_json::from_value(v).map_err(json_error)?,
            Some(5) => entry.authenticated_at = serde_json::from_value(v).map_err(json_error)?,
            Some(6) => entry.unrecoverable = serde_json::from_value(v).map_err(json_error)?,
            Some(8) => entry.tok = serde_json::from_value(v).map_err(json_error)?,
            Some(9) => entry.expires_at = serde_json::from_value(v).map_err(json_error)?,
            _ => {}
        }
    }
    Ok(entry)
}

/// The value printed by Go's `%v` for decoded JSON (`interface{}`).
pub(crate) fn go_value_text(v: &Value) -> String {
    match v {
        Value::Null => "<nil>".into(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Array(items) => format!("[{}]", items.iter().map(go_value_text).collect::<Vec<_>>().join(" ")),
        Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            let parts: Vec<String> = keys.iter().map(|k| format!("{k}:{}", go_value_text(&map[k.as_str()]))).collect();
            format!("map[{}]", parts.join(" "))
        }
    }
}

impl Session {
    /// The bare session with defaults: JSON encoder, no-op metrics, empty
    /// subscriptions, a 16-frame write queue, 2s write timeout (upstream
    /// `BuildSession`). Neither the writer nor the timers are started.
    pub fn build(conn: Arc<dyn Connection>, env: SessionEnv) -> Arc<Session> {
        Self::with_id(conn, env, "")
    }

    fn with_id(conn: Arc<dyn Connection>, env: SessionEnv, uid: &str) -> Arc<Session> {
        let nonblocking = conn.nonblocking();
        let session = Arc::new_cyclic(|me| Session {
            me: me.clone(),
            nonblocking,
            refused: Mutex::new(None),
            writable: AtomicBool::new(false),
            conn,
            settings: ArcSwap::new(Settings::bare()),
            identity: RwLock::new(Identity {
                uid: Arc::from(uid),
                prev_sid: Box::default(),
                request_id: Box::default(),
                log: None,
            }),
            env: Mutex::new(env.into()),
            subscriptions: SubscriptionState::new(),
            lifecycle: Mutex::new(Lifecycle::default()),
            connected: AtomicBool::new(false),
            moved: AtomicBool::new(false),
            restore_token: {
                let mut bytes = [0; 16];
                getrandom::fill(&mut bytes).expect("the OS random number generator failed");
                bytes
            },
            registration: Mutex::new(()),
            cache_entry: Mutex::new(EntryState::Held),
            write_lock: Mutex::new(()),
            write_queue: Queue::reclaiming(WRITE_QUEUE_CAPACITY),
            writer: AtomicU8::new(WRITER_DETACHED),
            max_pending_size: AtomicU64::new(0),
            timers: Mutex::new(Timers::default()),
            pusher: AtomicBool::new(false),
            holds: LiveHolds::default(),
            touch_queued: AtomicBool::new(false),
            limits: OnceLock::new(),
        });
        if nonblocking {
            let me = Arc::downgrade(&session);
            session.conn.set_writable_handler(Box::new(move || {
                if let Some(session) = me.upgrade() {
                    session.writable.store(true, Ordering::SeqCst);
                    if session
                        .writer
                        .compare_exchange(WRITER_WAIT_WRITABLE, WRITER_BUSY, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                    {
                        session.drain_nonblocking();
                    }
                }
            }));
        }
        session
    }

    /// Draw 21 independent, uniformly distributed ASCII letters and digits.
    /// Reject the two unused six-bit values so every character is equally likely.
    pub(crate) fn generate_id() -> String {
        const ALPHABET: &[u8; 62] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let mut id = String::with_capacity(21);
        loop {
            let mut bytes = [0; 32];
            getrandom::fill(&mut bytes).expect("the OS random number generator failed");
            for b in bytes {
                if let Some(&c) = ALPHABET.get(usize::from(b & 63)) {
                    id.push(char::from(c));
                    if id.len() == 21 {
                        return id;
                    }
                }
            }
        }
    }

    /// Upstream `NewSession`: a session bound to `node` (its metrics, broker and
    /// ping settings); starts the writer and the timers unless inactive.
    pub fn new(
        node: &Arc<Node>,
        conn: Arc<dyn Connection>,
        url: &str,
        headers: Option<StringMap>,
        uid: &str,
        opts: Vec<SessionOption>,
    ) -> Arc<Session> {
        let generated;
        let uid = if uid.is_empty() {
            generated = Self::generate_id();
            &generated
        } else {
            uid
        };
        let session = Self::with_id(conn, SessionEnv::new(url, headers), uid);
        session.edit(|identity, settings| {
            *settings = Settings::of_node(node);
            session.set_options(identity, settings, opts);
        });

        if !session.is_inactive() {
            session.send_messages();
            session.start_timers();
        }
        session
    }

    fn me(&self) -> Arc<Session> {
        // Every method runs through an `Arc<Session>` held by the caller.
        self.me.upgrade().expect("a live session")
    }

    fn settings(&self) -> Guard<Arc<Settings>> {
        self.settings.load()
    }

    /// Changes the session's identity and settings, one change at a time. Who reads the
    /// settings meanwhile does not wait, and gets the old ones.
    fn edit(&self, edit: impl FnOnce(&mut Identity, &mut Settings)) {
        let mut identity = write(&self.identity);
        let mut settings = Settings::clone(&self.settings());
        edit(&mut identity, &mut settings);
        self.settings.store(match settings.node.upgrade() {
            Some(node) => node.session_settings().share(settings),
            None => Arc::new(settings),
        });
    }

    fn edit_settings(&self, edit: impl FnOnce(&mut Settings)) {
        self.edit(|_, settings| edit(settings));
    }

    fn uid(&self) -> Arc<str> {
        Arc::clone(&read(&self.identity).uid)
    }

    fn metrics(&self) -> Arc<dyn Instrumenter> {
        self.settings().metrics.clone()
    }

    /// The session's logger (upstream `Session.Log`): the node's logger with
    /// `sid` for sessions built by [`Session::new`]. Made on each call, so a session
    /// holds none: call it for a record that is written (as the `log_*!` macros do).
    pub fn logger(&self) -> Logger {
        let identity = read(&self.identity);
        if let Some(log) = &identity.log {
            return Logger::clone(log);
        }
        let log = match &self.settings().log {
            Some(log) => log.with("sid", &*identity.uid),
            None => Logger::default(),
        };
        if identity.request_id.is_empty() { log } else { log.with("request_id", &*identity.request_id) }
    }

    /// Replaces the session's logger (upstream assigns `Session.Log`, e.g.
    /// `session.Log = session.Log.With("ds", path)`).
    pub fn set_logger(&self, log: Logger) {
        write(&self.identity).log = Some(Box::new(log));
    }

    fn encoder(&self) -> Arc<dyn Encoder + Send + Sync> {
        self.settings().encoder.clone()
    }

    fn executor(&self) -> Option<Arc<dyn Executor>> {
        self.settings().executor.clone()
    }

    /// Applies options after construction (what upstream test helpers do by
    /// calling the option functions on a built session).
    pub fn apply(&self, opts: Vec<SessionOption>) {
        self.edit(|identity, settings| self.set_options(identity, settings, opts));
    }

    fn set_options(&self, identity: &mut Identity, s: &mut Settings, opts: Vec<SessionOption>) {
        for opt in opts {
            match opt {
                SessionOption::HandshakeMessageDeadline(deadline) => lock(&self.timers).handshake = Some(deadline),
                SessionOption::MaxPendingSize(size) => self.max_pending_size.store(size, Ordering::Release),
                SessionOption::PrevSid(sid) => identity.prev_sid = sid.into(),
                SessionOption::RequestId(id) => {
                    if let Some(log) = &mut identity.log {
                        **log = log.with("request_id", id.as_str());
                    }
                    identity.request_id = id.into();
                }
                SessionOption::PingInterval(d) => s.ping_interval = d.min(MAX_PING_INTERVAL),
                SessionOption::PingPrecision(p) => s.ping_precision = p,
                SessionOption::Encoder(e) => s.encoder = e,
                SessionOption::Executor(e) => s.set_executor(e),
                SessionOption::Metrics(m) => s.set_metrics(m),
                SessionOption::KeepaliveIntervals { sessions_ttl, presence_ttl } => {
                    s.resume_interval = bounded(sessions_ttl);
                    s.presence_interval = bounded(presence_ttl);
                }
                SessionOption::PongTimeout(d) => s.pong_timeout = bounded(d),
                SessionOption::WriteTimeout(d) => s.write_timeout = bounded(d),
                SessionOption::Inactive => s.inactive = true,
            }
        }
    }

    /// Sets the executor (upstream unexported field `executor`, assigned by test helpers).
    pub fn set_executor(&self, executor: Arc<dyn Executor>) {
        self.edit_settings(|s| s.set_executor(executor));
    }

    /// Sets the broker (upstream unexported field `broker`, assigned by test helpers).
    pub fn set_broker(&self, broker: Arc<dyn Broker>) {
        self.edit_settings(|s| s.broker = Some(broker));
    }

    /// The id of the session's encoder, which tells its transport.
    pub(crate) fn encoder_id(&self) -> String {
        self.encoder().id()
    }

    pub(super) fn is_inactive(&self) -> bool {
        self.settings().inactive
    }

    /// Attaches the writer (upstream `SendMessages`, which callers run on its own
    /// goroutine): from now on queued frames are written in order until the
    /// queue closes, a close frame is written or a write fails. Frames queued
    /// before are written first. Returns immediately: the writing happens on
    /// the node's task pool (see the module documentation).
    pub fn send_messages(&self) {
        if self.writer.compare_exchange(WRITER_DETACHED, WRITER_BUSY, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
            if self.nonblocking {
                self.drain_nonblocking();
            } else {
                self.spawn_drain();
            }
        }
    }

    /// Starts a drain unless one is running (or no writer is attached).
    fn kick_writer(&self) {
        if self.writer.compare_exchange(WRITER_IDLE, WRITER_BUSY, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
            if self.nonblocking {
                self.drain_nonblocking();
            } else {
                self.spawn_drain();
            }
        }
    }

    /// Runs the (blocking) drain on the node's task pool; the writer is busy.
    fn spawn_drain(&self) {
        let session = self.me();
        super::tasks::spawn(Box::new(move || session.drain()));
    }

    /// The next frame to write: a refused one first, then the queue's head.
    fn next_frame(&self) -> Option<Arc<SentFrame>> {
        if let Some(frame) = lock(&self.refused).take() {
            return Some(frame);
        }
        self.write_queue.remove().map(|item| item.data)
    }

    /// Parks a refused frame and transitions the writer to wait for the
    /// transport's writable callback, returning `true` if it already became
    /// writable and this caller re-acquired `WRITER_BUSY`.
    fn park_refused(&self, frame: Arc<SentFrame>) -> bool {
        *lock(&self.refused) = Some(frame);
        self.writer.store(WRITER_WAIT_WRITABLE, Ordering::SeqCst);
        #[cfg(test)]
        tests::pause_park_refused();
        // The transport may have become writable since it refused the frame,
        // while the writer was still busy: take it back if so. Use `load`
        // (never `swap`) so a losing racer cannot consume a wakeup meant for
        // the current `WRITER_BUSY` owner; only the winner clears `writable`
        // before calling `try_write_frame`.
        self.writable.load(Ordering::SeqCst)
            && self
                .writer
                .compare_exchange(WRITER_WAIT_WRITABLE, WRITER_BUSY, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
    }

    /// Writes one frame to a non-blocking transport while holding `WRITER_BUSY`.
    /// Close frames and failures hand off to the pool drain so disconnecting
    /// never runs on a producer's thread (a hub gate, a command).
    fn try_send_nonblocking(&self, mut frame: Arc<SentFrame>, hot: &Settings) -> NonblockingSend {
        if frame.frame_type == FrameType::Close {
            *lock(&self.refused) = Some(frame);
            self.spawn_drain();
            return NonblockingSend::HandedOff;
        }

        loop {
            // Before the transport can refuse the frame and, after that, become writable:
            // whatever synchronizes the two in the transport orders this store too.
            self.writable.store(false, Ordering::Relaxed);
            match self.conn.try_write_frame(&frame, hot.write_timeout) {
                Ok(true) => {
                    hot.record_sent(frame.payload.len() as u64);
                    return NonblockingSend::Sent;
                }
                Ok(false) => {
                    if !self.park_refused(frame) {
                        return NonblockingSend::HandedOff;
                    }
                    // Writable again, and the writer is back with this
                    // caller: try the parked frame again.
                    frame = lock(&self.refused).take().expect("a frame is parked while the writer waits");
                }
                Err(_) => {
                    // The pool drain writes it again and handles the failure.
                    *lock(&self.refused) = Some(frame);
                    self.spawn_drain();
                    return NonblockingSend::Failed;
                }
            }
        }
    }

    /// Hands frames to a non-blocking transport on the producer's thread while
    /// it takes them; the writer is busy. When the transport is full, the frame
    /// is kept and the drain stops: the transport's writable handler resumes it.
    fn drain_nonblocking(&self) {
        let hot = self.settings();
        loop {
            let Some(frame) = self.next_frame() else {
                self.writer.store(WRITER_IDLE, Ordering::SeqCst);
                if self.write_queue.is_empty_atomic()
                    || self
                        .writer
                        .compare_exchange(WRITER_IDLE, WRITER_BUSY, Ordering::SeqCst, Ordering::SeqCst)
                        .is_err()
                {
                    return;
                }
                continue;
            };
            match self.try_send_nonblocking(frame, &hot) {
                NonblockingSend::Sent => {}
                NonblockingSend::HandedOff | NonblockingSend::Failed => return,
            }
        }
    }

    /// Writes queued frames until the queue is empty (one iteration of
    /// upstream's writer loop per frame).
    fn drain(self: Arc<Self>) {
        loop {
            let Some(frame) = self.next_frame() else {
                self.writer.store(WRITER_IDLE, Ordering::SeqCst);
                // A frame queued after the queue looked empty may have seen the
                // drain as busy: take it over unless another drain started.
                if self.write_queue.is_empty()
                    || self
                        .writer
                        .compare_exchange(WRITER_IDLE, WRITER_BUSY, Ordering::SeqCst, Ordering::SeqCst)
                        .is_err()
                {
                    return;
                }
                continue;
            };

            let res = self.write_frame(&frame);

            if frame.frame_type == FrameType::Close {
                self.writer.store(WRITER_DONE, Ordering::Release);
                self.disconnect_now("Close frame sent", CLOSE_NORMAL_CLOSURE);
                return;
            }

            if let Err(e) = res {
                self.writer.store(WRITER_DONE, Ordering::Release);
                let metrics = self.metrics();
                if e.is_timeout() {
                    log_debug!(self.logger(), "write timed out",
                        "error" => e.to_string(), "msg" => self.frame_log_value(&frame.payload));
                    metrics.counter_increment(METRICS_WRITE_TIMEOUT);
                }
                metrics.counter_increment(METRICS_FAILED_SENT);
                self.note_failure(&e);
                self.disconnect_now("Write Failed", CLOSE_ABNORMAL_CLOSURE);
                return;
            }

            self.settings().hot.sent_msg.inc();
        }
    }

    /// Schedules the ping, keepalive and presence timers (upstream unexported
    /// `startTimers`).
    pub fn start_timers(&self) {
        let (ping_interval, pong_timeout, resume_interval, presence_interval, clock) = {
            let s = self.settings();
            (s.ping_interval, s.pong_timeout, s.resume_interval, s.presence_interval, s.clock.clone())
        };
        let now = clock.now();
        let mut t = lock(&self.timers);

        if !ping_interval.is_zero() {
            // Spread the first pings of sessions connecting together over
            // [interval/2, interval*3/2), as upstream.
            let initial = ping_interval / 2 + random_below(ping_interval);
            t.ping = Some(now + initial);
            if !pong_timeout.is_zero() {
                t.pong = Some(now + pong_timeout + initial);
            }
        }
        t.resume = timer_deadline(now, resume_interval);
        t.presence = timer_deadline(now, presence_interval);

        t.started = true;
        self.arm(&mut t, &clock);
    }

    fn clock_now(&self) -> Instant {
        self.settings().clock.now()
    }

    /// Arms the shared timer for the earliest deadline (upstream `schedule`).
    fn arm(&self, t: &mut Timers, clock: &Arc<dyn Clock>) {
        if let Some(timer) = t.timer.take() {
            timer.stop();
        }
        if !t.started || t.stopped {
            return;
        }
        t.armed = t.earliest();
        let Some((_, at)) = t.armed else { return };
        t.generation += 1;
        let generation = t.generation;
        let me = self.me.clone();
        let delay = at.saturating_duration_since(clock.now());
        let fire = Box::new(move || {
            if let Some(session) = me.upgrade() {
                session.on_timer(generation);
            }
        });
        // A ping over a non-blocking transport queues a frame and arms the
        // next ping: it needs no thread of its own (see `Clock::after_inline`).
        let inline = self.nonblocking && matches!(t.armed, Some((TimerEvent::Ping, _)));
        t.timer = Some(if inline { clock.after_inline(delay, fire) } else { clock.after(delay, fire) });
    }

    /// Re-arms after the pong deadline changed, unless the timer is armed for another
    /// deadline that stays the earliest: pongs come at the client's pace. A timer that has
    /// just fired for that deadline is re-armed by its event, with the new pong deadline.
    fn arm_pong(&self, t: &mut Timers, clock: &Arc<dyn Clock>) {
        if t.armed.is_none() || t.armed != t.earliest() {
            self.arm(t, clock);
        }
    }

    /// Re-arms after a deadline changed (upstream `timers.Schedule()`).
    fn schedule(&self) {
        let clock = self.settings().clock.clone();
        let mut t = lock(&self.timers);
        self.arm(&mut t, &clock);
    }

    fn on_timer(self: &Arc<Self>, generation: u64) {
        let ev = {
            let mut t = lock(&self.timers);
            if t.generation != generation || t.stopped {
                return;
            }
            // It fired: the clock has let go of it, so the next `arm` has
            // nothing to stop.
            t.timer = None;
            t.armed
        };
        if let Some((ev, _)) = ev {
            self.handle_timer_event(ev);
        }
    }

    fn handle_timer_event(self: &Arc<Self>, ev: TimerEvent) {
        if self.is_closed() {
            return;
        }
        match ev {
            TimerEvent::Handshake => self.maybe_disconnect_idle(),
            TimerEvent::Presence => {
                let (broker, interval) = {
                    let s = self.settings();
                    (s.broker.clone(), s.presence_interval)
                };
                if let Some(b) = broker {
                    let _ = b.touch_presence(&self.get_id());
                }
                let now = self.clock_now();
                lock(&self.timers).presence = timer_deadline(now, interval);
                self.schedule();
            }
            TimerEvent::Expire => {
                let (broker, interval, node) = {
                    let s = self.settings();
                    (s.broker.clone(), s.resume_interval, s.node.upgrade())
                };
                if let Some(b) = broker {
                    match node {
                        // Sent by the node's sender thread: a broker that does not
                        // answer holds no timer thread.
                        Some(node) => node.queue_session_touch(self),
                        None if self.is_authenticated()
                            && b.touch_session(&self.get_id()).is_err_and(|e| e.is_session_moved())
                            && self.mark_moved() =>
                        {
                            self.disconnect_moved();
                            return;
                        }
                        None => {}
                    }
                }
                let now = self.clock_now();
                lock(&self.timers).resume = timer_deadline(now, interval);
                self.schedule();
            }
            TimerEvent::Ping => self.send_ping(),
            TimerEvent::Pong => self.handle_no_pong(),
        }
    }

    fn maybe_disconnect_idle(self: &Arc<Self>) {
        lock(&self.timers).handshake = None;

        if self.is_connected() {
            self.schedule();
            return;
        }

        self.logger().log(cabby_core::logger::Level::Warn, "disconnecting idle session", &[]);

        self.send(&DisconnectMessage::new(cabby_core::common::IDLE_TIMEOUT_REASON, false));
        self.disconnect("Idle Timeout", CLOSE_NORMAL_CLOSURE);
    }

    /// Writes a ping now (and schedules the next one), as the ping timer does.
    pub(crate) fn send_ping(self: &Arc<Self>) {
        if self.is_closed() {
            return;
        }
        #[cfg(test)]
        tests::pause_before_ping();
        let (interval, precision, native) = {
            let s = self.settings();
            (s.ping_interval, s.ping_precision, s.native_ping)
        };

        let deadline = Instant::now() + interval / 2;
        // The sessions pinged within a second share the frame of a timestamp in seconds.
        let mut res = match self.encoder().encode_ping(precision.now(), precision == PingPrecision::Sec) {
            // Behind the frames already queued: a non-blocking transport is never
            // waited for (a dead connection fails the queued writes instead).
            Ok(frame) if self.nonblocking => {
                self.push_frame(frame);
                Ok(())
            }
            Ok(frame) => {
                // Checked again under the write lock, which a closed session's
                // disconnect message and close are written under or after: a
                // ping that waited for another write while the session closed
                // is not written after them.
                let _w = lock(&self.write_lock);
                if self.is_closed() {
                    return;
                }
                self.write_data_locked(&frame, deadline)
            }
            Err(e) => {
                log_error!(self.logger(), "failed to encode ping message", "error" => e.0.clone());
                Err(ConnectionError(e.0))
            }
        };

        if native {
            res = self.conn.write_ping(Instant::now() + interval / 2);
        }

        if let Err(e) = res {
            self.note_failure(&e);
            if super::clock::on_timer_thread() {
                // Detaching the session may block: not on the thread that
                // keeps every session's timers.
                let me = self.clone();
                super::tasks::spawn(Box::new(move || me.disconnect("Ping failed", CLOSE_ABNORMAL_CLOSURE)));
            } else {
                self.disconnect("Ping failed", CLOSE_ABNORMAL_CLOSURE);
            }
            return;
        }

        self.schedule_ping();
    }

    fn schedule_ping(&self) {
        let now = self.clock_now();
        let (interval, pong_timeout, clock) = {
            let s = self.settings();
            (s.ping_interval, s.pong_timeout, s.clock.clone())
        };
        let mut t = lock(&self.timers);
        t.ping = timer_deadline(now, interval);
        if !pong_timeout.is_zero() && t.pong.is_none() {
            t.pong = Some(now + pong_timeout);
        }
        self.arm(&mut t, &clock);
    }

    /// A client message arrived: the client is alive (upstream `keepalive`).
    pub(super) fn keepalive(&self) {
        let clock = self.settings().clock.clone();
        let mut t = lock(&self.timers);
        if t.pong.take().is_some() {
            self.arm_pong(&mut t, &clock);
        }
    }

    /// Restart an outstanding pong timeout from receipt of the response.
    pub(super) fn reset_pong(&self) {
        let (pong_timeout, clock) = {
            let s = self.settings();
            (s.pong_timeout, s.clock.clone())
        };
        let mut t = lock(&self.timers);
        let Some(pong) = &mut t.pong else { return };
        *pong = clock.now() + pong_timeout;
        self.arm_pong(&mut t, &clock);
    }

    fn handle_no_pong(self: &Arc<Self>) {
        if !self.is_connected() {
            // Not connected yet (its authentication still runs): it owes no
            // pong. The timer that fired is armed again for the next
            // deadline, so its pings, its handshake deadline and its
            // keepalives go on (D-169).
            lock(&self.timers).pong = None;
            self.schedule();
            return;
        }
        self.logger().log(cabby_core::logger::Level::Warn, "disconnecting session due to no pongs", &[]);
        // Before the disconnect message, whose write may fail too.
        self.note_disconnect_reason(DisconnectReason::NoPong);
        self.send(&DisconnectMessage::new(NO_PONG_REASON, true));
        self.disconnect("No Pong", CLOSE_NORMAL_CLOSURE);
    }

    /// Answers a client ping (upstream `handleClientPing`).
    pub(super) fn handle_client_ping(&self) {
        log_debug!(self.logger(), "ping received");
        match self.encoder().encode_pong() {
            Ok(Some(frame)) => {
                self.push_frame(frame);
            }
            Ok(None) => {}
            // Encoded once more, to be logged as any reply that is not encoded.
            Err(_) => self.send(&Reply::pong()),
        }
    }

    /// Marks the session as served by the Pusher executor.
    pub fn mark_pusher(&self) {
        self.pusher.store(true, Ordering::Release);
    }

    /// Whether the session's commands go through the Pusher executor.
    pub fn is_pusher(&self) -> bool {
        self.pusher.load(Ordering::Acquire)
    }

    /// The session's token buckets (D-200).
    pub(crate) fn limits(&self) -> &SessionLimits {
        self.limits.get_or_init(Box::default)
    }

    /// Whether the session has made its token buckets.
    #[cfg(test)]
    pub(crate) fn has_limits(&self) -> bool {
        self.limits.get().is_some()
    }

    /// Overrides the ping interval (upstream unexported field `pingInterval`).
    pub fn set_ping_interval(&self, interval: Duration) {
        self.edit_settings(|s| s.ping_interval = interval.min(MAX_PING_INTERVAL));
    }

    /// Overrides the cache keepalive interval (upstream unexported field `resumeInterval`).
    pub fn set_resume_interval(&self, interval: Duration) {
        self.edit_settings(|s| s.resume_interval = bounded(interval));
    }

    /// Overrides the pending bytes limit (upstream unexported `maxPendingSize.Store`).
    pub fn set_max_pending_size(&self, size: u64) {
        self.max_pending_size.store(size, Ordering::Release);
    }

    /// Overrides the connected flag (upstream unexported `connected.Store`).
    pub fn set_connected(&self, connected: bool) {
        self.connected.store(connected, Ordering::Release);
    }

    /// Overrides the Disconnect interest without the sticky semantics of
    /// [`Session::mark_disconnectable`] (upstream unexported field `disconnectInterest`).
    pub fn set_disconnect_interest(&self, interest: bool) {
        lock(&self.lifecycle).disconnect_interest = interest;
    }

    /// The session's subscriptions (upstream unexported field `subscriptions`).
    pub fn subscriptions(&self) -> &SubscriptionState {
        &self.subscriptions
    }

    /// Cancelled once the session is closed (upstream unexported `closeCtx`).
    pub fn close_context(&self) -> CancellationToken {
        let mut l = lock(&self.lifecycle);
        if l.closed {
            let token = CancellationToken::new();
            token.cancel();
            return token;
        }
        let close = l.close_token.get_or_insert_default();
        close.kept = true;
        close.token.clone()
    }

    /// Runs `call`, a call to the application, which the close of the session abandons
    /// ([`with_close_context`]). The session holds a token for it only meanwhile.
    pub(super) fn with_close_context<R>(&self, call: impl FnOnce() -> R) -> R {
        /// Ends the use of the token, also when the call panics.
        struct Ended<'a>(&'a Session);

        impl Drop for Ended<'_> {
            fn drop(&mut self) {
                let mut l = lock(&self.0.lifecycle);
                if let Some(close) = &mut l.close_token {
                    close.calls -= 1;
                    if close.calls == 0 && !close.kept {
                        l.close_token = None;
                    }
                }
            }
        }

        let token = {
            let mut l = lock(&self.lifecycle);
            if l.closed {
                drop(l);
                return with_close_context(self.close_context(), call);
            }
            let close = l.close_token.get_or_insert_default();
            close.calls += 1;
            close.token.clone()
        };
        let _ended = Ended(self);
        with_close_context(token, call)
    }

    /// A snapshot of the session env (upstream `GetEnv`).
    pub fn get_env(&self) -> SessionEnv {
        lock(&self.env).to_env()
    }

    pub(crate) fn channel_env(&self, id: &str) -> SessionEnv {
        lock(&self.env).for_channel(id)
    }

    /// Replaces the session env (upstream `SetEnv`).
    pub fn set_env(&self, env: SessionEnv) {
        *lock(&self.env) = env.into();
    }

    /// Mutates the env in place (upstream tests write `session.env.MergeChannelState(...)`).
    pub fn update_env(&self, f: &mut dyn FnMut(&mut SessionEnv)) {
        lock(&self.env).update(f);
    }

    /// Reads a channel state field (upstream `env.GetChannelStateField`).
    pub(crate) fn channel_state_field(&self, id: &str, field: &str) -> String {
        lock(&self.env).channel_state_field(id, field).to_owned()
    }

    /// Merges connection and channel states into the env, atomically with
    /// respect to other merges (upstream `MergeEnv`).
    pub fn merge_env(&self, env: &SessionEnv) {
        lock(&self.env).update(|cur| {
            if let Some(state) = &env.connection_state {
                cur.merge_connection_state(state);
            }
            if let Some(states) = &env.channel_states {
                for (id, state) in states {
                    cur.merge_channel_state(id, state);
                }
            }
        });
    }

    pub fn authenticate_on_connect(&self) -> bool {
        lock(&self.timers).handshake.is_none()
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    pub fn is_resumeable(&self) -> bool {
        let s = self.settings();
        !s.resume_interval.is_zero() && !s.inactive && !self.is_moved() && !self.is_pusher()
    }

    pub fn is_moved(&self) -> bool {
        self.moved.load(Ordering::Acquire)
    }

    pub(super) fn mark_moved(&self) -> bool {
        !self.moved.swap(true, Ordering::AcqRel)
    }

    pub(super) fn disconnect_moved(self: &Arc<Self>) {
        let reason = DisconnectReason::SessionMoved.label();
        self.disconnect_with_message(&DisconnectMessage::new(reason, true), reason);
    }

    pub(super) fn signed_sid(&self) -> String {
        format!("{}--{}", self.uid(), self.restore_token())
    }

    /// The credential a client restores the session with, kept as the random bytes it
    /// stands for.
    fn restore_token(&self) -> String {
        data_encoding::BASE32_NOPAD.encode(&self.restore_token)
    }

    /// Change only the top-level sid value, retaining the application's
    /// spacing, key order, number formatting and other occurrences of the ID.
    pub fn sign_welcome(&self, msg: &str) -> String {
        #[derive(serde::Deserialize)]
        struct Welcome<'a> {
            #[serde(rename = "type")]
            kind: String,
            #[serde(borrow)]
            sid: &'a serde_json::value::RawValue,
        }
        let Ok(welcome) = serde_json::from_str::<Welcome>(msg) else { return msg.to_owned() };
        let raw = welcome.sid.get();
        let uid = self.get_id();
        if welcome.kind != cabby_core::common::WELCOME_TYPE
            || !serde_json::from_str::<String>(raw).is_ok_and(|id| id == uid)
        {
            return msg.to_owned();
        }
        let offset = raw.as_ptr() as usize - msg.as_ptr() as usize;
        let mut signed = msg.to_owned();
        signed.replace_range(offset..offset + raw.len(), &cabby_core::gojson::to_string(&self.signed_sid()));
        signed
    }

    /// Whether a serialized cache entry accepts a restore credential.
    pub fn verify_cache_token(cached: &[u8], token: &str) -> bool {
        decode_cache_entry(cached).is_ok_and(|entry| entry.verify_restore_token(token))
    }

    pub fn get_id(&self) -> String {
        self.uid().to_string()
    }

    pub fn set_id(&self, id: &str) {
        write(&self.identity).uid = Arc::from(id);
    }

    pub fn get_identifiers(&self) -> String {
        lock(&self.env).identifiers.clone()
    }

    pub fn set_identifiers(&self, ids: &str) {
        lock(&self.env).identifiers = ids.to_owned();
    }

    /// Whether the application authenticated the session or it was restored
    /// from the cache (D-083).
    pub(super) fn is_authenticated(&self) -> bool {
        lock(&self.lifecycle).authenticated
    }

    /// When the application authenticated the session (unix microseconds),
    /// if known (D-084).
    pub(super) fn authenticated_at(&self) -> Option<i64> {
        lock(&self.lifecycle).authenticated_at
    }

    pub(super) fn mark_authenticated(&self, at: Option<i64>, expires_at: Option<i64>) {
        let mut l = lock(&self.lifecycle);
        l.authenticated = true;
        l.authenticated_at = at;
        l.expires_at = expires_at;
    }

    /// Where the node's record of remote disconnects stood when the session
    /// connected (D-251).
    pub(super) fn revocations_seen(&self) -> u64 {
        lock(&self.lifecycle).revocations_seen
    }

    pub(super) fn set_revocations_seen(&self, mark: u64) {
        lock(&self.lifecycle).revocations_seen = mark;
    }

    /// Whether the session is signed in as a Pusher user (D-251).
    pub(super) fn is_signed_in(&self) -> bool {
        lock(&self.lifecycle).signed_in.is_some()
    }

    pub(super) fn set_signed_in(&self, user: SignedIn) {
        lock(&self.lifecycle).signed_in = Some(Box::new(user));
    }

    /// The `channel_data` of the user the session is signed in as.
    pub(crate) fn presence_member(&self) -> Option<String> {
        lock(&self.lifecycle).signed_in.as_ref().map(|user| user.member.clone())
    }

    /// Whether this is the first subscription to its user's channel since the
    /// session signed in ([`SignedIn::unconfirmed`]).
    pub(super) fn take_unconfirmed(&self) -> bool {
        lock(&self.lifecycle).signed_in.as_mut().is_some_and(|user| std::mem::take(&mut user.unconfirmed))
    }

    /// `frame`, received or to be sent, as log records show it: a Pusher
    /// sign-in and its answer hold a signature and the user's data (D-251).
    fn frame_log_value(&self, frame: &[u8]) -> LogValue {
        if self.is_pusher() && crate::pusher::users::may_show_sign_in(frame) {
            return LogValue::String(format!("[not shown]...({})", frame.len()));
        }
        compact_value_bytes(frame).log_value()
    }

    pub fn is_disconnectable(&self) -> bool {
        lock(&self.lifecycle).disconnect_interest
    }

    /// The ping interval (upstream unexported `pingInterval`).
    pub fn ping_interval(&self) -> Duration {
        self.settings().ping_interval
    }

    /// The time until the next ping (upstream unexported `timers.pingDeadline`),
    /// `None` when no ping is scheduled.
    pub fn ping_deadline_in(&self) -> Option<Duration> {
        let now = self.clock_now();
        lock(&self.timers).ping.map(|d| d.saturating_duration_since(now))
    }

    /// Upstream `MarkUnrecoverable`: the session's cache entry is not restored
    /// (a remote disconnect closed it).
    pub fn mark_unrecoverable(&self) {
        lock(&self.lifecycle).unrecoverable = true;
    }

    /// Upstream `NonRecoverable`.
    pub fn non_recoverable(&self) -> bool {
        lock(&self.lifecycle).unrecoverable
    }

    /// Sticky: once marked disconnectable, `false` does not reset it.
    pub fn mark_disconnectable(&self, val: bool) {
        let mut l = lock(&self.lifecycle);
        l.disconnect_interest = l.disconnect_interest || val;
    }

    /// Holds the registration lock (upstream `rmu`) for the node.
    pub(super) fn registration(&self) -> MutexGuard<'_, ()> {
        lock(&self.registration)
    }

    /// Holds the lock of the session's cache entry writes, waiting for a
    /// write in progress (a command's commit waiting for the broker) with
    /// its command pool seat given up (D-036). The guard holds the entry's
    /// [`EntryState`]: a write is made only while it is
    /// [`EntryState::Held`].
    pub(super) fn cache_entry(&self) -> MutexGuard<'_, EntryState> {
        cabby_core::utils::blocking::lock(&self.cache_entry)
    }

    /// Starts the reader loop; `callback` runs when it ends (upstream `Serve`).
    pub fn serve(self: &Arc<Self>, callback: Box<dyn FnOnce() + Send>) -> Result<(), NodeError> {
        struct Finally(Option<Box<dyn FnOnce() + Send>>);
        impl Drop for Finally {
            fn drop(&mut self) {
                if let Some(f) = self.0.take() {
                    f();
                }
            }
        }

        let session = self.clone();
        std::thread::Builder::new()
            .name("cabby-session-reader".into())
            .spawn(move || {
                let _finally = Finally(Some(callback));
                loop {
                    if session.is_closed() {
                        return;
                    }
                    match session.conn.read() {
                        Err(e) => {
                            session.read_ended(&e);
                            return;
                        }
                        Ok(message) => {
                            if let Err(e) = session.read_message(&message) {
                                log_debug!(session.logger(), "WebSocket read failed", "error" => e.0);
                                return;
                            }
                        }
                    }
                }
            })
            .map_err(|e| NodeError(e.to_string()))?;
        Ok(())
    }

    /// The connection's read failed or it was closed (upstream `Serve` on a
    /// failed `Read`).
    fn read_ended(self: &Arc<Self>, e: &ConnectionError) {
        if e.is_close() {
            log_debug!(self.logger(), "WebSocket closed", "error" => e.to_string());
            self.disconnect_now("Read closed", CLOSE_NORMAL_CLOSURE);
        } else {
            log_debug!(self.logger(), "WebSocket close error", "error" => e.to_string());
            self.note_failure(e);
            self.disconnect_now("Read failed", CLOSE_ABNORMAL_CLOSURE);
        }
    }

    /// The push-model counterpart of [`Session::serve`]: instead of a reader
    /// thread blocking on [`Connection::read`], the transport hands every client
    /// message (and the end of the connection) to the returned reader, which
    /// executes them in order on the node's command pool. `callback` runs when
    /// reading ends, as with `serve`.
    pub fn reader(self: &Arc<Self>, callback: Box<dyn FnOnce() + Send>) -> SessionReader {
        let reader = SessionReader {
            session: self.clone(),
            state: Mutex::new(ReaderState {
                events: Events::default(),
                running: false,
                discarding: false,
                finished: false,
                callback: Some(callback),
                parked: None,
            }),
        };
        // Upstream's reader checks whether the session closed before its first
        // read: a session closed already (a rejected connection) reads nothing,
        // and the callback runs at once.
        if self.is_closed() {
            reader.finish(None);
        }
        reader
    }

    /// Decodes and executes one client message (upstream `ReadMessage`).
    pub fn read_message(self: &Arc<Self>, message: &[u8]) -> Result<(), NodeError> {
        let settings = self.settings();
        settings.hot.data_received.add(message.len() as u64);
        let decoded = settings.encoder.decode(message);
        drop(settings);
        let failed = || self.metrics().counter_increment(METRICS_FAILED_COMMAND_RECEIVED);

        let command = match decoded {
            Ok(c) => c,
            Err(e) if cabby_core::gojson::deep::hit_default_limit(&e.0) => {
                // Deviation D-216: charged before its decode starts a thread.
                if self.executor().is_some_and(|executor| !executor.admits_deep_message(self)) {
                    failed();
                    return Ok(());
                }
                let _prepaid = UnusedTokenDropped(self);
                // Nested deeper than serde_json's default limit, perhaps within
                // Go's: decoded, handled and dropped on a thread whose stack fits it.
                // The command may wait there for the application: the command pool
                // seat is given up meanwhile (D-036; deep threads have their own
                // bound, D-056).
                let deep = || cabby_core::gojson::deep::with_deep_nesting(|| self.read_deep_message(message));
                return match super::tasks::blocking(deep) {
                    Ok(res) => res,
                    Err(DeepNestingError::Busy) => {
                        // Deviation D-056: too many deep messages at once; this
                        // one is dropped and the session keeps reading.
                        failed();
                        log_warn!(self.logger(), "failed to handle incoming message",
                            "data" => self.frame_log_value(message),
                            "error" => DeepNestingError::Busy.to_string());
                        Ok(())
                    }
                    Err(DeepNestingError::Spawn) => {
                        failed();
                        Err(NodeError(e.0))
                    }
                };
            }
            Err(e) => {
                failed();
                return Err(NodeError(e.0));
            }
        };

        self.execute_decoded(message, &command, false);
        Ok(())
    }

    /// [`Session::read_message`] after its data was counted, on a deep-nesting thread.
    fn read_deep_message(self: &Arc<Self>, message: &[u8]) -> Result<(), NodeError> {
        let command = self.encoder().decode(message).map_err(|e| {
            self.metrics().counter_increment(METRICS_FAILED_COMMAND_RECEIVED);
            NodeError(e.0)
        })?;
        self.execute_decoded(message, &command, false);
        Ok(())
    }

    /// Decodes `message` and executes it right away if the executor says it
    /// never blocks ([`Executor::is_inline`]); `false` (nothing done) otherwise.
    fn try_read_inline(self: &Arc<Self>, message: &[u8]) -> bool {
        let Ok(command) = self.settings().encoder.decode(message) else {
            return false;
        };
        match self.executor() {
            Some(executor) if executor.is_inline(&command) => {
                self.execute_decoded(message, &command, true);
                true
            }
            _ => false,
        }
    }

    fn execute_decoded(self: &Arc<Self>, message: &[u8], command: &Message, count_data: bool) {
        let settings = self.settings();
        if count_data {
            settings.hot.data_received.add(message.len() as u64);
        }
        settings.hot.received_msg.inc();

        if let Some(executor) = &settings.executor
            && let Err(e) = executor.handle_command(self, command)
        {
            self.metrics().counter_increment(METRICS_FAILED_COMMAND_RECEIVED);
            log_warn!(self.logger(), "failed to handle incoming message",
                "data" => self.frame_log_value(message), "error" => e.0);
        }
    }

    /// Encodes and queues a message (upstream `Send`).
    pub fn send(&self, msg: &dyn EncodedMessageJson) {
        self.send_taken(msg);
    }

    /// [`Session::send`]; whether the message was taken: written, or queued
    /// to be. A closed queue refuses it, and so do a queue at the pending
    /// size limit (the session is then disconnected as too slow) and a
    /// transport that has failed (the writer then handles the failure). A
    /// message the encoder has no frame for (a Durable Streams stream skips
    /// disconnects) is not sent, and not logged.
    pub(super) fn send_taken(&self, msg: &dyn EncodedMessageJson) -> bool {
        match self.encoder().encode_optional(msg) {
            Ok(Some(frame)) => self.push_frame(Arc::new(frame)),
            Ok(None) => false,
            Err(e) => {
                log_warn!(self.logger(), "failed to encode message",
                    "data" => encoded_log_value(msg), "type" => msg.get_type(), "error" => e.0);
                false
            }
        }
    }

    /// Queues a raw transmission from an RPC result (upstream `SendJSONTransmission`).
    pub fn send_json_transmission(&self, msg: &str) {
        match self.encoder().encode_transmission_optional(msg) {
            Ok(Some(frame)) => {
                self.push_frame(Arc::new(frame));
            }
            Ok(None) => {}
            Err(e) => {
                if msg.contains("--") {
                    log_warn!(self.logger(), "failed to encode transmission", "error" => e.0);
                } else {
                    log_warn!(self.logger(), "failed to encode transmission",
                        "data" => compact_value(msg).log_value(), "error" => e.0);
                }
            }
        }
    }

    /// Queues a frame, disconnecting slow clients over the pending size limit
    /// (upstream unexported `sendFrame`).
    pub fn send_frame(&self, frame: SentFrame) {
        self.push_frame(Arc::new(frame));
    }

    /// Queues a frame (see [`Session::push_frame_hot`]).
    fn push_frame(&self, frame: Arc<SentFrame>) -> bool {
        let hot = self.settings();
        self.push_frame_hot(frame, &hot)
    }

    /// Writes or queues a frame; whether it was taken (a closed queue, one at
    /// the pending size limit, or a transport that has failed refuses it).
    fn push_frame_hot(&self, frame: Arc<SentFrame>, hot: &Settings) -> bool {
        // Fast path for non-blocking transports (WebSocket): when the writer is
        // idle and nothing is queued, hand the frame straight to the transport
        // without touching `write_queue` or `refused`.
        if self.nonblocking
            && frame.frame_type != FrameType::Close
            // Nothing was queued before this, so it is no half of a pair (see the
            // module docs): a failure queues the frame and tries again.
            && self.writer.compare_exchange(WRITER_IDLE, WRITER_BUSY, Ordering::Acquire, Ordering::Relaxed).is_ok()
        {
            if self.write_queue.is_closed_atomic() {
                self.writer.store(WRITER_DONE, Ordering::Release);
                return false;
            }
            if !self.write_queue.is_empty_atomic() {
                // Another thread enqueued before releasing the writer; preserve
                // FIFO order by queuing behind it and draining while we hold
                // `WRITER_BUSY`. Queued, the frame is taken, as when another
                // thread drains: the writer handles a failure the drain meets.
                let taken = self.enqueue_frame(frame);
                if taken {
                    self.drain_nonblocking();
                } else {
                    self.writer.store(WRITER_IDLE, Ordering::SeqCst);
                    if !self.write_queue.is_empty_atomic() {
                        self.kick_writer();
                    }
                }
                return taken;
            }

            match self.try_send_nonblocking(frame, hot) {
                NonblockingSend::Sent => {
                    if !self.write_queue.is_empty_atomic() {
                        self.drain_nonblocking();
                        return true;
                    }
                    self.writer.store(WRITER_IDLE, Ordering::SeqCst);
                    if !self.write_queue.is_empty_atomic() {
                        self.kick_writer();
                    }
                }
                NonblockingSend::HandedOff => {}
                NonblockingSend::Failed => return false,
            }
            return true;
        }

        let taken = self.enqueue_frame(frame);
        if taken {
            self.kick_writer();
        }
        taken
    }

    fn enqueue_frame(&self, frame: Arc<SentFrame>) -> bool {
        let max_pending = self.max_pending_size.load(Ordering::Acquire);
        let size = frame.payload.len() as u64;
        match self.write_queue.push(Item { size, data: frame }, max_pending) {
            PushResult::Ok => true,
            PushResult::Closed => false,
            PushResult::Overflow => {
                self.disconnect_slow_client(max_pending);
                false
            }
        }
    }

    /// Disconnects a client whose queue went over `max_pending` bytes, on the
    /// producer's thread (a hub gate, which delivers other streams' messages
    /// too): the session closes and queues the disconnect message and the
    /// close frame at once, so it takes no further message, and detaches from
    /// the node (the hub, the broker, the Disconnect call, which may each wait
    /// on the network) on the command pool, so that the producer's other
    /// deliveries are not held meanwhile.
    #[cold]
    #[inline(never)]
    pub(crate) fn disconnect_slow_client(&self, max_pending: u64) {
        self.max_pending_size.store(0, Ordering::Release);
        log_debug!(self.logger(), "slow client detected, disconnecting", "max" => max_pending);
        self.metrics().counter_increment(METRICS_DISCONNECTED_SLOW_CLIENTS);
        let me = self.me();
        me.close_with_message(&DisconnectMessage::new(SLOW_CLIENT_REASON, true), SLOW_CLIENT_REASON);
        super::tasks::execute(Box::new(move || me.disconnect_from_node()));
    }

    /// Queues a close frame, closes the session and detaches it from the node
    /// (upstream `Disconnect`).
    pub fn disconnect(self: &Arc<Self>, reason: &str, code: i32) {
        self.send_close(reason, code);
        self.close();
        self.disconnect_from_node();
    }

    /// [`Session::disconnect`], counted as a disconnect for `why`.
    pub(crate) fn disconnect_for(self: &Arc<Self>, why: DisconnectReason, reason: &str, code: i32) {
        self.note_disconnect_reason(why);
        self.disconnect(reason, code);
    }

    /// Why the server ended the session, if it did.
    pub(crate) fn disconnect_reason(&self) -> Option<DisconnectReason> {
        lock(&self.lifecycle).disconnect_reason
    }

    /// Records that the server ends the session for `why`, and counts it in
    /// `disconnects_total`, unless the session is closed already or a reason
    /// was recorded before: each session counts once, for the first reason.
    pub(crate) fn note_disconnect_reason(&self, why: DisconnectReason) {
        {
            let mut l = lock(&self.lifecycle);
            if l.closed || l.disconnect_reason.is_some() {
                return;
            }
            l.disconnect_reason = Some(why);
        }
        why.count(self.metrics().as_ref());
    }

    /// Records the reason of a connection failure, if it has one
    /// ([`ConnectionError::disconnect_reason`]).
    fn note_failure(&self, e: &ConnectionError) {
        if let Some(why) = e.disconnect_reason() {
            self.note_disconnect_reason(why);
        }
    }

    /// Closes for the disconnect message reason `code`, recording its
    /// [`DisconnectReason`] if it has one: whether this call closed it.
    fn close_for_message(&self, code: &str) -> bool {
        if let Some(why) = DisconnectReason::of_message(code) {
            self.note_disconnect_reason(why);
        }
        self.close()
    }

    /// Sends `msg`, then disconnects with the WebSocket code matching `code`
    /// (upstream `DisconnectWithMessage`). Whether this closed the session:
    /// one closed already gets neither.
    pub fn disconnect_with_message(self: &Arc<Self>, msg: &dyn EncodedMessageJson, code: &str) -> bool {
        let closed = self.close_with_message(msg, code);
        self.disconnect_from_node();
        closed
    }

    /// Closes a connected session with the `server_restart` disconnect
    /// message (`reconnect: true`) and its close frame, and takes its
    /// detaching from the node: no other thread (its writer or reader, on
    /// the close) detaches it, and the caller must, with
    /// [`Session::detach_from_node`]. A session closed already gets no
    /// message, but its detaching is taken all the same when nobody has
    /// taken it yet (one queued elsewhere is not lost at exit). Whether the
    /// caller detaches it. When a remote disconnect of the session races the
    /// shutdown, its cache entry can be written restorable rather than
    /// deleted; the revocation the remote disconnect records first still
    /// refuses its restore, so the client authenticates anew.
    pub(super) fn close_for_restart(&self) -> bool {
        let closed = self.is_closed();
        if !self.take_detaching() {
            return false;
        }
        if !closed {
            self.close_with_message(&DisconnectMessage::new(SERVER_RESTART_REASON, true), SERVER_RESTART_REASON);
        }
        true
    }

    /// The session's part of [`Session::disconnect_with_message`]: closes,
    /// then queues `msg` and the close frame for `code`. A session closed
    /// already (by another disconnect) gets neither: one disconnect message
    /// and one close frame at most. Whether this closed the session.
    fn close_with_message(&self, msg: &dyn EncodedMessageJson, code: &str) -> bool {
        self.close_then(code, self.is_final(msg), || self.send(msg))
    }

    /// Closes for the disconnect reason `code` and, when this closed the
    /// session, queues the message `send` queues, then the close frame. A
    /// remote disconnect marks the cache entry unrecoverable either way.
    /// Whether this closed the session.
    fn close_then(&self, code: &str, is_final: bool, send: impl FnOnce()) -> bool {
        // Closed before the message is queued, so whoever reads the message
        // sees a closed session (upstream closes right after queuing).
        let closed = self.close_for_message(code);
        if closed {
            send();
            self.send_close_for(code, is_final);
        } else if code == REMOTE_DISCONNECT_REASON {
            self.mark_unrecoverable_in_cache();
        }
        closed
    }

    /// Whether `msg` tells a Pusher client not to reconnect. pusher-js goes by
    /// the close code, not by the `pusher:error` before it, and reconnects
    /// after one below 4000: such a close has the error's code (D-251).
    fn is_final(&self, msg: &dyn EncodedMessageJson) -> bool {
        self.is_pusher() && msg.as_disconnect().is_some_and(|d| !d.reconnect)
    }

    /// Queues the close frame for the disconnect reason `code`, of a
    /// disconnect that `is_final` ([`Session::is_final`]) or not.
    fn send_close_for(&self, code: &str, is_final: bool) {
        let (reason, ws_code) = match code {
            SERVER_RESTART_REASON => ("Server restart", CLOSE_GOING_AWAY),
            REMOTE_DISCONNECT_REASON => {
                self.mark_unrecoverable_in_cache();
                ("Closed remotely", CLOSE_NORMAL_CLOSURE)
            }
            UNAUTHORIZED_REASON => ("Connection is unauthorized", CLOSE_NORMAL_CLOSURE),
            _ => ("", CLOSE_NORMAL_CLOSURE),
        };
        self.send_close(reason, if is_final { crate::pusher::ERROR_UNAUTHORIZED as i32 } else { ws_code });
    }

    /// A remote disconnect: the session's cache entry is rewritten marked
    /// unrecoverable (other nodes refuse it), and the node deletes it when the
    /// session disconnects, as in AnyCable 1.6.23. Only cached sessions write
    /// (D-083); writing an unrecoverable entry needs no revocation check
    /// (D-084), since no node restores it.
    fn mark_unrecoverable_in_cache(&self) {
        self.mark_unrecoverable();
        if !self.is_resumeable() || !self.is_authenticated() {
            return;
        }
        let entry = self.cache_entry();
        if *entry != EntryState::Held {
            return;
        }
        let broker = self.settings().broker.clone();
        if let Some(b) = broker
            && let Err(e) = b.commit_session(&self.get_id(), self)
        {
            if e.is_session_moved() {
                self.mark_moved();
            } else {
                log_error!(self.logger(), "failed to persist session in cache", "error" => e.message);
            }
        }
    }

    /// Closes first, then detaches from the node and writes the close frame
    /// directly (upstream `DisconnectNow`). A session that is not connected
    /// (not yet, or no longer) is left as it is, but its connection is closed
    /// and its queue takes no further frame all the same: the writer stopped
    /// or the reading ended, and a transport waiting for the close (one that
    /// ends its response then) must not wait for a close frame that is never
    /// written.
    pub fn disconnect_now(self: &Arc<Self>, reason: &str, code: i32) {
        if self.is_connected() {
            // Close first: detaching from the node may block for a long time
            // (a full disconnect queue), and in-flight commands must see the
            // session as closed meanwhile.
            self.close();
            self.disconnect_from_node();
        }

        let _ = self.write_frame(&Arc::new(SentFrame::close(code, reason)));

        self.write_queue.close();
    }

    /// Detaches the session from the node, once: the thread that marks it
    /// disconnected does. On a task pool worker (a timer, a write drain), the
    /// node's part (the hub, the broker, the Disconnect call, which may each
    /// wait on the network) runs on the command pool instead, where such
    /// waits give their seat up (D-036): a worker would keep its thread, and
    /// a broker that does not answer would hold back other sessions' timers
    /// and writes.
    pub(super) fn disconnect_from_node(self: &Arc<Self>) {
        if !self.take_detaching() {
            return;
        }
        if super::tasks::on_task_pool() {
            let me = self.clone();
            super::tasks::execute(Box::new(move || me.detach_from_node()));
        } else {
            self.detach_from_node();
        }
    }

    /// Marks the session no longer connected; whether it was, in which case
    /// the caller detaches it (once, whoever gets there first).
    fn take_detaching(&self) -> bool {
        let _reg = self.registration();
        self.connected.swap(false, Ordering::AcqRel)
    }

    pub(super) fn detach_from_node(self: &Arc<Self>) {
        if let Some(executor) = self.executor() {
            let _ = executor.disconnect(self);
        }
    }

    /// Closes the session (once): its timers stop and its close context is
    /// cancelled. Whether this call closed it.
    pub(super) fn close(&self) -> bool {
        let close = {
            let mut l = lock(&self.lifecycle);
            if l.closed {
                return false;
            }
            l.closed = true;
            l.close_token.take()
        };
        self.conn.closing();
        self.holds.close();

        {
            let mut t = lock(&self.timers);
            t.stopped = true;
            if let Some(timer) = t.timer.take() {
                timer.stop();
            }
        }

        if let Some(close) = close {
            close.token.cancel();
        }
        true
    }

    pub fn is_closed(&self) -> bool {
        lock(&self.lifecycle).closed
    }

    fn send_close(&self, reason: &str, code: i32) {
        self.send_frame(SentFrame::close(code, reason));
    }

    fn write_frame(&self, frame: &Arc<SentFrame>) -> Result<(), ConnectionError> {
        let timeout = self.settings().write_timeout;
        self.write_frame_with_deadline(frame, Instant::now() + timeout)
    }

    fn write_frame_with_deadline(&self, frame: &Arc<SentFrame>, deadline: Instant) -> Result<(), ConnectionError> {
        match frame.frame_type {
            FrameType::Text | FrameType::Binary => {
                let _w = lock(&self.write_lock);
                self.write_data_locked(frame, deadline)
            }
            FrameType::Close => {
                self.conn.close(frame.close_code, &frame.close_reason);
                Err(ConnectionError("closed".into()))
            }
        }
    }

    /// Writes a text or binary frame, with the write lock held.
    fn write_data_locked(&self, frame: &Arc<SentFrame>, deadline: Instant) -> Result<(), ConnectionError> {
        let res = self.conn.write_frame(frame, deadline);
        if res.is_ok() {
            self.settings().hot.data_sent.add(frame.payload.len() as u64);
        }
        res
    }

    /// Restores identifiers, states, subscriptions and the Disconnect interest
    /// from a cache entry (upstream `RestoreFromCache`).
    pub fn restore_from_cache(&self, cached: &[u8]) -> Result<(), NodeError> {
        let entry = decode_cache_entry(cached)?;
        if entry.unrecoverable {
            return Err(NodeError(NOT_RECOVERABLE.into()));
        }
        self.apply_cache_entry(entry);
        Ok(())
    }

    /// The state part of [`Session::restore_from_cache`].
    pub(super) fn apply_cache_entry(&self, entry: CacheEntryIn) {
        self.mark_disconnectable(entry.disconnectable);
        lock(&self.env).update(|env| {
            env.identifiers = entry.ids;
            if let Some(cstate) = &entry.cstate {
                env.merge_connection_state(cstate);
            }
            for (id, state) in &entry.istate {
                env.merge_channel_state(id, state);
            }
        });

        for (id, streams) in &entry.subs {
            self.subscriptions.add_channel(id);
            for stream in streams {
                self.subscriptions.add_channel_stream(id, stream);
            }
        }
    }

    pub fn prev_sid(&self) -> String {
        read(&self.identity).prev_sid.to_string()
    }

    /// Native pong received (upstream `HandleNativePong`). As upstream, where
    /// nothing reads them, they no longer count after an undecodable message.
    /// Clears the outstanding pong deadline (like `keepalive`) so the next ping
    /// arms one fresh timeout without accumulating extra credit.
    pub fn handle_native_pong(&self) {
        if !lock(&self.lifecycle).discarding {
            self.keepalive();
        }
    }

    pub fn write_internal_state(&self, key: &str, val: Value) {
        lock(&self.lifecycle).internal_state.get_or_insert_default().insert(key.to_owned(), val);
    }

    pub fn read_internal_state(&self, key: &str) -> Option<Value> {
        lock(&self.lifecycle).internal_state.as_ref().and_then(|m| m.get(key).cloned())
    }
}

/// Holds the transport's permission to read the next message: dropping it lets
/// the transport read on (see [`SessionReader::message`]).
pub struct ReadPermit {
    _held: Held,
}

/// What dropping a [`ReadPermit`] drops.
enum Held {
    /// A WebSocket connection's, without a box for each message.
    WebSocket {
        _permit: crate::ws::ReadPermit,
    },
    Other {
        _permit: Box<dyn Send>,
    },
}

impl From<crate::ws::ReadPermit> for ReadPermit {
    fn from(permit: crate::ws::ReadPermit) -> Self {
        Self { _held: Held::WebSocket { _permit: permit } }
    }
}

impl<P: Send + 'static> From<Box<P>> for ReadPermit {
    fn from(permit: Box<P>) -> Self {
        Self { _held: Held::Other { _permit: permit } }
    }
}

impl From<Box<dyn Send>> for ReadPermit {
    fn from(permit: Box<dyn Send>) -> Self {
        Self { _held: Held::Other { _permit: permit } }
    }
}

enum ReadEvent {
    Message(Bytes, ReadPermit),
    End(ConnectionError),
}

/// The events waiting to be executed, in order. A transport that keeps to its permits
/// has one at a time, and the end of the connection behind it.
#[derive(Default)]
struct Events {
    first: Option<ReadEvent>,
    /// Those after `first`; `None` when there are none.
    #[expect(clippy::box_collection, reason = "a session at rest holds a pointer, not a queue")]
    more: Option<Box<VecDeque<ReadEvent>>>,
}

impl Events {
    fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    fn push(&mut self, event: ReadEvent) {
        if self.first.is_none() {
            self.first = Some(event);
        } else {
            self.more.get_or_insert_default().push_back(event);
        }
    }

    fn pop(&mut self) -> Option<ReadEvent> {
        let event = self.first.take()?;
        if let Some(more) = &mut self.more {
            self.first = more.pop_front();
            if more.is_empty() {
                self.more = None;
            }
        }
        Some(event)
    }
}

struct ReaderState {
    events: Events,
    /// A drain is scheduled or running on the command pool.
    running: bool,
    /// A message could not be decoded: later messages are read and dropped, so
    /// the end of the connection is still noticed (D-074).
    discarding: bool,
    /// Reading ended (upstream's reader goroutine returned): later events are dropped.
    finished: bool,
    callback: Option<Box<dyn FnOnce() + Send>>,
    /// The permit of a message that found the session closed: kept, so the
    /// transport reads no further (as nothing reads after upstream's reader returned).
    parked: Option<ReadPermit>,
}

/// Executes a session's client messages pushed by its transport (see
/// [`Session::reader`]): upstream's reader loop (`Serve`) without a thread.
///
/// Messages of one session run one at a time, in arrival order, on the node's
/// command pool; a session with nothing to execute holds no thread. Each
/// message comes with a permit the transport hands over: it is released once
/// the message has been executed, and the transport reads the next message only
/// then, so a client that sends faster than its commands execute is slowed down
/// through TCP, as with upstream's blocking reads.
pub struct SessionReader {
    session: Arc<Session>,
    state: Mutex<ReaderState>,
}

/// Drops the command token taken for a deep message that its command did not
/// use (a ping's, D-216) once the message is handled, also when its handling
/// panics. A session without token buckets is left without.
struct UnusedTokenDropped<'a>(&'a Session);

impl Drop for UnusedTokenDropped<'_> {
    fn drop(&mut self) {
        if let Some(limits) = self.0.limits.get() {
            limits.take_prepaid();
        }
    }
}

impl std::fmt::Debug for SessionReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionReader").field("session", &self.session).finish_non_exhaustive()
    }
}

impl SessionReader {
    /// A client message; `permit` is dropped once it has been executed.
    ///
    /// A client ping that arrives while the session has nothing queued is answered
    /// on the calling (transport) thread: it only queues a pong, and running it
    /// here keeps it from waiting behind other sessions' RPC-bound commands on a
    /// busy command pool. Order is kept, as nothing of this session is pending.
    pub fn message(self: &Arc<Self>, msg: Bytes, permit: impl Into<ReadPermit>) {
        let permit = permit.into();
        if may_be_inline(&msg) && self.try_inline(&msg) {
            drop(permit);
            return;
        }
        self.push(ReadEvent::Message(msg, permit));
    }

    /// Runs `msg` now if the session is idle and the command never blocks.
    fn try_inline(self: &Arc<Self>, msg: &[u8]) -> bool {
        {
            let mut state = lock(&self.state);
            if state.running || state.discarding || state.finished || !state.events.is_empty() {
                return false;
            }
            state.running = true;
        }
        let _running = Running(self);
        let done = !self.session.is_closed() && self.session.try_read_inline(msg);
        self.stop_or_resume();
        done
    }

    /// The connection ended with `err` (a read failure or a close): the session
    /// is disconnected after the messages received before (upstream `Serve` on a
    /// failed `Read`).
    pub fn end(self: &Arc<Self>, err: ConnectionError) {
        self.push(ReadEvent::End(err));
    }

    fn push(self: &Arc<Self>, event: ReadEvent) {
        let mut state = lock(&self.state);
        if state.finished || (state.discarding && matches!(event, ReadEvent::Message(..))) {
            return;
        }
        state.events.push(event);
        if state.running {
            return;
        }
        state.running = true;
        drop(state);
        self.spawn_drain();
    }

    /// Runs the events on the command pool; the reader is `running`.
    fn spawn_drain(self: &Arc<Self>) {
        let reader = Arc::clone(self);
        super::tasks::execute(Box::new(move || reader.drain()));
    }

    /// Ends a run of the reader (which is `running`): it stops, or hands the
    /// events that arrived meanwhile to the command pool.
    fn stop_or_resume(self: &Arc<Self>) {
        let mut state = lock(&self.state);
        if state.events.is_empty() {
            state.running = false;
            return;
        }
        drop(state);
        self.spawn_drain();
    }

    fn drain(self: Arc<Self>) {
        let _running = Running(&self);
        loop {
            if super::tasks::should_yield() {
                // Back from an RPC call with the command pool over its seat limit:
                // the rest of this session's messages wait for a seat (in order,
                // as the reader stays `running`).
                self.spawn_drain();
                return;
            }
            let (event, discarding) = {
                let mut state = lock(&self.state);
                match state.events.pop() {
                    Some(event) if !state.finished => (event, state.discarding),
                    _ => {
                        state.events = Events::default();
                        state.running = false;
                        return;
                    }
                }
            };
            let session = &self.session;
            match event {
                ReadEvent::Message(msg, permit) => {
                    // Upstream checks before every read whether the session closed.
                    if session.is_closed() {
                        self.finish(Some(permit));
                        continue;
                    }
                    if let Err(e) = session.read_message(&msg) {
                        log_debug!(session.logger(), "WebSocket read failed", "error" => e.0);
                        self.discard();
                    }
                    drop(permit);
                }
                ReadEvent::End(err) => {
                    if !discarding || !session.is_closed() {
                        session.read_ended(&err);
                    }
                    self.finish(None);
                }
            }
        }
    }

    /// A message could not be decoded: no later message is executed (upstream's
    /// reader returns) and the callback runs, but the transport keeps reading, so
    /// a closed connection still ends the session (D-074).
    fn discard(&self) {
        lock(&self.session.lifecycle).discarding = true;
        let (callback, dropped) = {
            let mut state = lock(&self.state);
            state.discarding = true;
            let mut events = std::mem::take(&mut state.events);
            let mut dropped = Vec::new();
            while let Some(event) = events.pop() {
                match event {
                    ReadEvent::Message(..) => dropped.push(event),
                    ReadEvent::End(_) => state.events.push(event),
                }
            }
            (state.callback.take(), dropped)
        };
        drop(dropped);
        if let Some(callback) = callback {
            callback();
        }
    }

    /// Reading ended: later events are dropped and the callback runs (once).
    fn finish(&self, permit: Option<ReadPermit>) {
        let callback = {
            let mut state = lock(&self.state);
            state.finished = true;
            if permit.is_some() {
                state.parked = permit;
            }
            state.callback.take()
        };
        if let Some(callback) = callback {
            callback();
        }
    }
}

/// Held while a message runs: a message whose execution panics (the
/// command pool catches the panic) does not leave the reader `running` with
/// nothing to run it, so the next message and the end of the connection are
/// still executed.
struct Running<'a>(&'a Arc<SessionReader>);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.stop_or_resume();
        }
    }
}

/// Cheap filter for [`SessionReader::try_inline`]: short frames that mention a
/// ping or pong (the only inline commands; other frames skip the extra decode).
fn may_be_inline(msg: &[u8]) -> bool {
    msg.len() <= 256 && msg.windows(4).any(|w| w == b"ping" || w == b"pong")
}

/// The `data` of upstream's "failed to encode message" (`slog.Any("data", msg)`:
/// the message's `LogValue`).
fn encoded_log_value(msg: &dyn EncodedMessageJson) -> LogValue {
    if let Some(reply) = msg.as_reply() {
        return reply.log_value();
    }
    if let Some(disconnect) = msg.as_disconnect() {
        return disconnect.log_value();
    }
    compact_value_bytes(&cabby_core::gojson::to_vec(&msg.to_json_value())).log_value()
}

/// A uniformly distributed duration in `[0, span)` (`ZERO` for an empty span).
pub(super) fn random_below(span: Duration) -> Duration {
    let nanos = span.as_nanos() as u64;
    if nanos == 0 {
        return Duration::ZERO;
    }
    let mut bytes = [0u8; 8];
    let random = if getrandom::fill(&mut bytes).is_ok() {
        u64::from_le_bytes(bytes)
    } else {
        // No entropy source: the clock's sub-second digits still spread sessions.
        u64::from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().subsec_nanos())
    };
    Duration::from_nanos(random % nanos)
}

/// The session as a hub participant. The hub calls `send` and
/// `disconnect_with_message` from its gate threads with a
/// [`CachedEncodedMessage`](cabby_core::hub::CachedEncodedMessage): fetch the
/// frame for the session's encoder with `fetch_with` (encoded once per broadcast
/// and encoder, shared as `Arc<SentFrame>`) and queue it without blocking.
/// Holding live messages during a subscription's history (D-106).
impl Session {
    /// Holds the live messages of the subscription `identifier` until
    /// [`Session::release_live`] (or until the guard is dropped).
    pub(crate) fn hold_live(self: &Arc<Self>, identifier: &str) -> HoldGuard {
        self.holds.start(identifier);
        HoldGuard::new(self, identifier)
    }

    /// Ends the hold of `identifier`, delivering the held messages that
    /// `history` (sent before) does not contain; nothing without a hold.
    pub(crate) fn release_live(&self, identifier: &str, history: &[cabby_core::common::StreamMessage]) {
        let hot = self.settings();
        self.holds.release(identifier, history, |frame| {
            self.push_frame_hot(frame, &hot);
        });
    }

    /// [`Session::release_live`] after `last`, the stream's last message, was
    /// sent: live messages it covers are not delivered later either, until
    /// [`Session::forget_replay`].
    pub(crate) fn replayed_live(&self, identifier: &str, last: Latest) {
        let hot = self.settings();
        let check = self.holds.replayed(identifier, last, |frame| {
            self.push_frame_hot(frame, &hot);
        });
        if let Some(check) = check {
            self.check_replay(check);
        }
    }

    /// Runs `check` on the command pool: it may wait for the broker.
    fn check_replay(&self, check: Check) {
        let me = self.me();
        super::tasks::execute(Box::new(move || {
            let hot = me.settings();
            let checked = me.holds.check(check, |frame| {
                me.push_frame_hot(frame, &hot);
            });
            if let Err(e) = checked {
                log_warn!(me.logger(), "failed to check whether a stream started again: its live messages are delivered",
                    "error" => e.message);
            }
        }));
    }

    /// The subscription `identifier` ended: what was replayed to it no longer counts.
    pub(crate) fn forget_replay(&self, identifier: &str) {
        self.holds.forget(identifier);
    }

    /// How many live messages of the subscription `identifier` are held.
    pub(crate) fn held_for(&self, identifier: &str) -> usize {
        self.holds.held_for(identifier)
    }

    /// How many live messages are held (tests).
    #[cfg(test)]
    pub(crate) fn held_live(&self) -> usize {
        self.holds.held()
    }

    /// How many frames remain in the write queue (tests).
    #[cfg(test)]
    pub(crate) fn queued_writes(&self) -> usize {
        self.write_queue.len()
    }
}

impl cabby_core::hub::HubSession for Session {
    fn get_id(&self) -> String {
        Session::get_id(self)
    }

    fn shared_id(&self) -> Arc<str> {
        self.uid()
    }

    fn get_identifiers(&self) -> String {
        Session::get_identifiers(self)
    }

    fn send(&self, msg: &cabby_core::hub::EncodedMessage) {
        let hot = self.settings();
        if self.holds.is_active() {
            let limit = self.max_pending_size.load(Ordering::Acquire);
            match self.holds.keep(msg, limit, || msg.fetch_with(hot.encoder.as_ref()).ok()) {
                Keep::Deliver => {}
                Keep::Held | Keep::Covered => return,
                Keep::Check(check) => return self.check_replay(check),
                Keep::Full => return self.disconnect_slow_client(limit),
            }
        }
        if let Ok(frame) = msg.fetch_with(hot.encoder.as_ref()) {
            self.push_frame_hot(frame, &hot);
        }
    }

    /// As [`Session::disconnect_with_message`]: a session closed already
    /// gets no message nor close frame, and is detached all the same. The
    /// executor may spare the session, or change whether its client reconnects
    /// ([`Executor::remote_disconnect_of`]).
    fn disconnect_with_message(&self, msg: &cabby_core::hub::EncodedMessage, code: &str) {
        let me = self.me();
        if code == REMOTE_DISCONNECT_REASON
            && let Some(asked) = msg.as_disconnect().map(|d| d.reconnect)
            && let Some(executor) = self.executor()
        {
            match executor.remote_disconnect_of(self, asked) {
                None => return,
                Some(reconnect) if reconnect != asked => {
                    me.disconnect_with_message(&DisconnectMessage::new(code, reconnect), code);
                    return;
                }
                Some(_) => {}
            }
        }
        me.close_then(code, self.is_final(msg), || cabby_core::hub::HubSession::send(self, msg));
        me.disconnect_from_node();
    }

    /// The subscription's whisper stream (`$w` in its channel state) is
    /// `stream`: the state that lets it whisper there lets it receive
    /// whispers there.
    fn whispers_to(&self, identifier: &str, stream: &str) -> bool {
        lock(&self.env).channel_state_field(identifier, cabby_core::common::WHISPER_STREAM_STATE) == stream
    }
}

/// The cache entry: JSON with `ids`, `subs`, `cstate`, `istate` and
/// `Disconnectable` (upstream `ToCacheEntry`).
impl Cacheable for Session {
    fn to_cache_entry(&self) -> Result<Vec<u8>, BrokerError> {
        let (disconnectable, unrecoverable, authenticated_at, expires_at) = {
            let l = lock(&self.lifecycle);
            (l.disconnect_interest, l.unrecoverable, l.authenticated_at, l.expires_at)
        };
        let subs: BTreeMap<String, Vec<String>> = self.subscriptions.to_map().into_iter().collect();
        let env = lock(&self.env);
        let entry = CacheEntryOut {
            ids: &env.identifiers,
            subs,
            cstate: env.connection_state.as_ref().map(|m| m.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect()),
            istate: env.channel_states.as_ref().map(|states| {
                states
                    .iter()
                    .map(|(id, m)| (id.as_str(), m.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect()))
                    .collect()
            }),
            disconnectable,
            unrecoverable,
            authenticated_at,
            expires_at,
            tok: &self.restore_token(),
        };
        Ok(cabby_core::gojson::to_vec(&entry))
    }
}

#[cfg(test)]
mod ping_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::{Receiver, Sender, channel};

    use crate::node::Ticker;
    use crate::node::clock::TestWheel;

    thread_local! {
        /// Runs once when this thread next parks a refused frame, before it checks
        /// whether the transport became writable (see `park_refused`).
        static PARK_PAUSE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }

    /// The pause point in [`Session::park_refused`].
    pub(super) fn pause_park_refused() {
        if let Some(pause) = PARK_PAUSE.take() {
            pause();
        }
    }

    thread_local! {
        /// Runs once when this thread next sends a ping, after the ping
        /// found the session open (see `send_ping`).
        static PING_PAUSE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }

    /// The pause point in [`Session::send_ping`].
    pub(super) fn pause_before_ping() {
        if let Some(pause) = PING_PAUSE.take() {
            pause();
        }
    }

    type Callback = Box<dyn FnOnce() + Send>;
    /// Elapsed time, last timer id, pending timers (id, due, callback).
    type ClockState = (Duration, u64, Vec<(u64, Duration, Callback)>);

    /// A clock that moves only when the test advances it; callbacks run on the
    /// advancing thread.
    #[derive(Clone)]
    struct TestClock {
        base: Instant,
        state: Arc<Mutex<ClockState>>,
        /// `stop` calls on its timers, pending or not.
        stops: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct TestTimer {
        state: Arc<Mutex<ClockState>>,
        id: u64,
        stops: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Timer for TestTimer {
        fn stop(&self) -> bool {
            self.stops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut s = lock(&self.state);
            let before = s.2.len();
            s.2.retain(|(id, _, _)| *id != self.id);
            before != s.2.len()
        }
    }

    impl TestClock {
        fn new() -> Self {
            Self {
                base: Instant::now(),
                state: Arc::new(Mutex::new((Duration::ZERO, 0, Vec::new()))),
                stops: Arc::default(),
            }
        }

        fn advance(&self, d: Duration) {
            let target = lock(&self.state).0 + d;
            loop {
                let cb = {
                    let mut s = lock(&self.state);
                    let next = s.2.iter().enumerate().filter(|(_, t)| t.1 <= target).min_by_key(|(_, t)| (t.1, t.0));
                    match next.map(|(i, _)| i) {
                        Some(i) => {
                            let (_, due, cb) = s.2.remove(i);
                            s.0 = due;
                            cb
                        }
                        None => {
                            s.0 = target;
                            return;
                        }
                    }
                };
                cb();
            }
        }

        /// Moves to the next timer's deadline and takes its callback without running it: it
        /// has fired, and stopping it comes too late.
        fn fire_later(&self) -> Callback {
            let mut s = lock(&self.state);
            let (i, _) = s.2.iter().enumerate().min_by_key(|(_, t)| (t.1, t.0)).expect("a timer");
            let (_, due, cb) = s.2.remove(i);
            s.0 = due;
            cb
        }

        fn pending(&self) -> usize {
            lock(&self.state).2.len()
        }

        /// Timers armed so far.
        fn armed(&self) -> u64 {
            lock(&self.state).1
        }

        /// `stop` calls so far.
        fn stops(&self) -> usize {
            self.stops.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl Clock for TestClock {
        fn now(&self) -> Instant {
            self.base + lock(&self.state).0
        }
        fn after(&self, delay: Duration, f: Callback) -> Box<dyn Timer> {
            let mut s = lock(&self.state);
            s.1 += 1;
            let (id, due) = (s.1, s.0 + delay);
            s.2.push((id, due, f));
            Box::new(TestTimer { state: self.state.clone(), id, stops: self.stops.clone() })
        }
        fn ticker(&self, _period: Duration) -> Arc<dyn Ticker> {
            unimplemented!("not used by sessions")
        }
    }

    /// Records writes (as text) and closes (as `close:<code>`).
    struct Recorder {
        tx: Mutex<Sender<String>>,
    }

    impl Connection for Recorder {
        fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
            let _ = lock(&self.tx).send(String::from_utf8_lossy(msg).into_owned());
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
            let _ = lock(&self.tx).send(format!("close:{code}"));
        }
    }

    fn session(clock: &TestClock, opts: Vec<SessionOption>) -> (Arc<Session>, Receiver<String>) {
        session_on(Arc::new(clock.clone()), opts)
    }

    fn session_on(clock: Arc<dyn Clock>, opts: Vec<SessionOption>) -> (Arc<Session>, Receiver<String>) {
        let (tx, rx) = channel();
        let s = Session::build(Arc::new(Recorder { tx: Mutex::new(tx) }), SessionEnv::new("/cable", None));
        s.edit_settings(|s| s.clock = clock);
        s.apply(opts);
        s.send_messages();
        (s, rx)
    }

    fn next(rx: &Receiver<String>) -> String {
        rx.recv_timeout(Duration::from_secs(5)).expect("a frame")
    }

    #[test]
    fn pings_on_schedule() {
        let clock = TestClock::new();
        let (s, rx) = session(&clock, vec![SessionOption::PingInterval(Duration::from_secs(3))]);
        s.start_timers();

        // The first ping comes within [1.5s, 4.5s), then every 3s.
        clock.advance(Duration::from_millis(4500));
        assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#));
        clock.advance(Duration::from_secs(3));
        assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#));
        assert_eq!(1, clock.pending(), "one timer armed for the next ping");
    }

    /// A ping that found the session open, and was not written yet when the
    /// session closed and wrote its disconnect message and close frame
    /// (it waited for another write to a slow client), is not written after
    /// them.
    #[test]
    fn a_ping_under_way_when_the_session_closes_is_not_written_after_its_disconnect() {
        let clock = TestClock::new();
        let (s, rx) = session(&clock, vec![SessionOption::PingInterval(Duration::from_secs(3))]);
        let (paused_tx, paused) = channel();
        let (go, go_rx) = channel::<()>();
        let pinger = {
            let s = s.clone();
            std::thread::spawn(move || {
                PING_PAUSE.set(Some(Box::new(move || {
                    paused_tx.send(()).unwrap();
                    let _ = go_rx.recv();
                })));
                s.send_ping();
            })
        };
        paused.recv_timeout(Duration::from_secs(5)).expect("the ping found the session open");

        s.close_with_message(&DisconnectMessage::new(SLOW_CLIENT_REASON, true), SLOW_CLIENT_REASON);
        assert_eq!(r#"{"type":"disconnect","reason":"too_slow","reconnect":true}"#, next(&rx));
        assert_eq!("close:1000", next(&rx));
        go.send(()).unwrap();
        pinger.join().unwrap();
        let after: Vec<String> = rx.try_iter().collect();
        assert!(after.iter().all(|f| !f.contains(r#""type":"ping""#)), "written after the close: {after:?}");
    }

    /// A timer that fired is not stopped again when the next one is armed (on
    /// the system clock, a stop takes the shared timer list's lock for a timer
    /// that is gone); a timer re-armed before it fires is stopped, and does not
    /// fire.
    #[test]
    fn fired_timers_are_not_stopped_and_replaced_ones_are() {
        let clock = TestClock::new();
        let (s, rx) = session(&clock, vec![SessionOption::PingInterval(Duration::from_secs(3))]);
        s.start_timers();
        // The first ping comes within [1.5s, 4.5s), then every 3s.
        for step in [Duration::from_millis(4500), Duration::from_secs(3), Duration::from_secs(3)] {
            clock.advance(step);
            assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#));
        }
        assert_eq!((4, 0), (clock.armed(), clock.stops()), "each ping arms the next timer, none is stopped");

        // A deadline that changes before the timer fires re-arms it: the
        // pending timer is stopped and only the new one fires.
        let first = lock(&s.timers).ping.unwrap();
        lock(&s.timers).ping = Some(first + Duration::from_secs(60));
        s.schedule();
        assert_eq!((5, 1, 1), (clock.armed(), clock.stops(), clock.pending()));
        clock.advance(first.saturating_duration_since(clock.now()) + Duration::from_secs(1));
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err(), "the stopped timer does not fire");
        clock.advance(Duration::from_secs(60));
        assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#));
        assert_eq!(1, clock.stops());
    }

    /// Intervals set to zero once the timers run (through
    /// [`Session::apply`]) turn their timers off, as zero does at the start:
    /// each fires once more, then is not armed again. Before, each fired again
    /// at once, without end.
    #[test]
    fn timers_whose_interval_becomes_zero_stop() {
        let clock = TestClock::new();
        let (s, rx) = session(
            &clock,
            vec![
                SessionOption::PingInterval(Duration::from_secs(3)),
                SessionOption::KeepaliveIntervals {
                    sessions_ttl: Duration::from_secs(5),
                    presence_ttl: Duration::from_secs(7),
                },
            ],
        );
        s.start_timers();
        s.apply(vec![
            SessionOption::PingInterval(Duration::ZERO),
            SessionOption::KeepaliveIntervals { sessions_ttl: Duration::ZERO, presence_ttl: Duration::ZERO },
        ]);
        let mut fired = 0;
        while clock.pending() > 0 && fired < 10 {
            clock.fire_later()();
            fired += 1;
        }
        assert_eq!((3, 0), (fired, clock.pending()), "the ping, keepalive and presence timers fire once each");
        assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#));
    }

    /// Pins D-054: huge pong, keepalive and write intervals are capped at ten
    /// years; pings at a day, as in AnyCable 1.6.23.
    #[test]
    fn timer_intervals_are_capped() {
        let clock = TestClock::new();
        let huge = Duration::from_secs(u64::MAX);
        let (s, _rx) = session(
            &clock,
            vec![
                SessionOption::PingInterval(huge),
                SessionOption::PongTimeout(huge),
                SessionOption::KeepaliveIntervals { sessions_ttl: huge, presence_ttl: huge },
                SessionOption::WriteTimeout(huge),
            ],
        );
        s.set_connected(true);
        s.start_timers();
        s.schedule_ping();
        s.reset_pong();
        assert_eq!(MAX_PING_INTERVAL, s.settings().ping_interval);
        assert_eq!(MAX_TIMER_INTERVAL, s.settings().pong_timeout);
        assert_eq!(MAX_TIMER_INTERVAL, s.settings().resume_interval);
        assert_eq!(MAX_TIMER_INTERVAL, s.settings().write_timeout);
        assert_eq!(1, clock.pending(), "one timer armed");
        assert!(!s.is_closed());
    }

    #[test]
    fn disconnects_without_pongs_and_keepalive_resets_the_deadline() {
        let clock = TestClock::new();
        let (s, rx) = session(
            &clock,
            vec![
                SessionOption::PingInterval(Duration::from_secs(100)),
                SessionOption::PongTimeout(Duration::from_secs(6)),
            ],
        );
        s.set_connected(true);
        s.start_timers();

        // A client message clears the pong deadline: no disconnect at the first one.
        clock.advance(Duration::from_secs(5));
        s.keepalive();
        clock.advance(Duration::from_secs(40));
        assert!(!s.is_closed());

        // After the first ping the pong deadline is set again and nothing arrives.
        clock.advance(Duration::from_secs(150));
        let mut frames = Vec::new();
        while let Ok(f) = rx.recv_timeout(Duration::from_secs(5)) {
            frames.push(f.clone());
            if f.starts_with("close:") {
                break;
            }
        }
        assert!(
            frames.contains(&r#"{"type":"disconnect","reason":"no_pong","reconnect":true}"#.to_owned()),
            "{frames:?}"
        );
        assert_eq!(Some(&format!("close:{CLOSE_NORMAL_CLOSURE}")), frames.last());
        assert!(s.is_closed());
        assert_eq!(0, clock.pending(), "a closed session arms no timer");
    }

    /// A native pong clears the pong deadline only. While another deadline is the earliest,
    /// the timer that is armed for it stays and repeated pongs arm no extra timers.
    #[test]
    fn pongs_arm_no_timer_while_another_deadline_is_earlier() {
        const PONGS: u32 = 10_000;
        let clock = TestClock::new();
        let pong_timeout = Duration::from_secs(6);
        let (s, rx) = session(
            &clock,
            vec![SessionOption::PingInterval(Duration::from_secs(3)), SessionOption::PongTimeout(pong_timeout)],
        );
        s.set_connected(true);
        s.start_timers();
        let ping = lock(&s.timers).ping.unwrap();
        for _ in 0..PONGS {
            s.handle_native_pong();
        }
        assert_eq!(None, lock(&s.timers).pong, "native pongs clear the outstanding pong deadline");
        assert_eq!(1, clock.armed(), "timers armed since the start");

        // The ping comes on time all the same, and arms the next ping and a fresh pong deadline.
        clock.advance(Duration::from_millis(4500));
        assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#));
        assert_eq!(Some(ping + pong_timeout), lock(&s.timers).pong);
        assert_eq!((2, 1), (clock.armed(), clock.pending()));
    }

    /// The pong deadline is the earliest: a native pong clears it and re-arms the timer for
    /// the next ping, while `reset_pong` moves an outstanding deadline to `now + pong_timeout`
    /// without accumulating extra time.
    #[test]
    fn a_pong_moves_the_armed_deadline() {
        let clock = TestClock::new();
        let (s, _rx) = session(
            &clock,
            vec![
                SessionOption::PingInterval(Duration::from_secs(100)),
                SessionOption::PongTimeout(Duration::from_secs(6)),
            ],
        );
        s.set_connected(true);
        s.start_timers();
        // Up to the first ping (within 150s), then just before its pong deadline.
        let ping = lock(&s.timers).ping.unwrap();
        clock.advance(ping - clock.now() + Duration::from_millis(5900));
        assert_eq!(Some(TimerEvent::Pong), lock(&s.timers).earliest().map(|(ev, _)| ev));
        for _ in 0..100 {
            s.reset_pong();
            assert_eq!(Some(clock.now() + Duration::from_secs(6)), lock(&s.timers).pong);
        }
        clock.advance(Duration::from_millis(5999));
        assert!(!s.is_closed(), "the old deadline passed");
        clock.advance(Duration::from_millis(1));
        assert!(s.is_closed(), "the new deadline passed");
        assert_eq!(0, clock.pending());
    }

    /// Native pongs keep a responsive client connected even when `pong_timeout <= ping_interval`
    /// and response latency varies between pings, while unsolicited pongs never extend the
    /// deadline past one timeout after the next unanswered ping.
    #[test]
    fn native_pongs_survive_equal_ping_interval_and_do_not_bank_credit() {
        let clock = TestClock::new();
        let interval = Duration::from_secs(3);
        let pong_timeout = Duration::from_secs(3);
        let (s, _rx) =
            session(&clock, vec![SessionOption::PingInterval(interval), SessionOption::PongTimeout(pong_timeout)]);
        s.set_connected(true);
        s.start_timers();
        let mut ping = lock(&s.timers).ping.unwrap();
        for delay_ms in [50_u64, 60, 100, 20, 250, 80] {
            clock.advance(ping - clock.now());
            assert!(!s.is_closed());
            ping = lock(&s.timers).ping.unwrap();
            clock.advance(Duration::from_millis(delay_ms));
            for _ in 0..10 {
                s.handle_native_pong();
            }
            assert_eq!(None, lock(&s.timers).pong);
        }
        // Stop answering: disconnects one pong_timeout after the next ping.
        clock.advance(ping - clock.now());
        assert_eq!(Some(clock.now() + pong_timeout), lock(&s.timers).pong);
        clock.advance(pong_timeout - Duration::from_millis(1));
        assert!(!s.is_closed());
        clock.advance(Duration::from_millis(1));
        assert!(s.is_closed());
    }

    /// A timer that fired just before the session's timer was re-armed or stopped does
    /// nothing when its callback runs: what it was armed for no longer holds.
    #[test]
    fn a_timer_that_fired_before_it_was_rearmed_does_nothing() {
        for answer in ["pong", "message", "close"] {
            let clock = TestClock::new();
            let pong_timeout = Duration::from_secs(6);
            let (s, rx) = session(
                &clock,
                vec![SessionOption::PingInterval(Duration::from_secs(100)), SessionOption::PongTimeout(pong_timeout)],
            );
            s.set_connected(true);
            s.start_timers();
            let ping = lock(&s.timers).ping.unwrap();
            clock.advance(ping - clock.now());
            assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#));

            // The pong deadline passes; its callback waits for a thread meanwhile.
            assert_eq!(Some(TimerEvent::Pong), lock(&s.timers).armed.map(|(ev, _)| ev));
            let fired = clock.fire_later();
            match answer {
                // Armed for the next ping (pong clears the outstanding deadline).
                "pong" => s.handle_native_pong(),
                // Armed for the next ping.
                "message" => s.keepalive(),
                // Not armed.
                _ => {
                    s.close();
                }
            }
            let armed = lock(&s.timers).armed;
            let state = || (s.is_closed(), lock(&s.timers).armed, clock.armed(), clock.pending());
            let before = state();
            fired();
            assert_eq!(before, state(), "{answer}");
            assert_eq!(Err(std::sync::mpsc::TryRecvError::Empty), rx.try_recv(), "{answer}");

            // The timer armed instead fires at its time.
            let Some((event, at)) = armed.filter(|_| answer != "close") else { continue };
            assert_eq!(TimerEvent::Ping, event);
            clock.advance(at - clock.now() - Duration::from_millis(1));
            assert_eq!(before, state(), "{answer}");
            clock.advance(Duration::from_millis(1));
            assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#));
        }
    }

    /// `pong_timeout` with clients that answer every ping (with a native pong or with a
    /// message) and one that stops answering.
    #[test]
    fn pong_timeout_spares_clients_that_answer() {
        for (interval, native) in [(3, true), (3, false), (10, true), (10, false)] {
            let clock = TestClock::new();
            let interval = Duration::from_secs(interval);
            let pong_timeout = Duration::from_secs(6);
            let (s, _rx) =
                session(&clock, vec![SessionOption::PingInterval(interval), SessionOption::PongTimeout(pong_timeout)]);
            s.set_connected(true);
            s.start_timers();
            let mut ping = lock(&s.timers).ping.unwrap();
            for i in 0..50 {
                clock.advance(ping - clock.now());
                assert!(!s.is_closed(), "ping {i} of {interval:?}, native={native}");
                let due = lock(&s.timers).ping.unwrap();
                assert_eq!(interval, due - ping, "pings stay on schedule");
                ping = due;
                clock.advance(Duration::from_millis(50));
                if native {
                    s.handle_native_pong();
                } else {
                    s.keepalive();
                    s.reset_pong();
                }
            }
            // It stops answering: gone once its deadline passed, not before. (Without a
            // deadline, the next ping sets it.)
            let deadline = lock(&s.timers).pong.unwrap_or(ping + pong_timeout);
            clock.advance(deadline - clock.now() - Duration::from_millis(1));
            assert!(!s.is_closed(), "{interval:?}, native={native}");
            clock.advance(Duration::from_millis(1));
            assert!(s.is_closed(), "{interval:?}, native={native}");
        }
    }

    /// What a session leaves in the timer queue does not depend on how many pongs arrive,
    /// also when the pong deadline is the earliest and each one re-arms the timer.
    #[test]
    fn a_session_keeps_one_timer_however_many_pongs_arrive() {
        for ping in [3, 86400] {
            let wheel = TestWheel::new();
            let (s, _rx) = session_on(
                Arc::new(wheel.clone()),
                vec![
                    SessionOption::PingInterval(Duration::from_secs(ping)),
                    SessionOption::PongTimeout(Duration::from_secs(600)),
                ],
            );
            s.set_connected(true);
            s.start_timers();
            s.schedule_ping();
            lock(&s.timers).pong = Some(Instant::now() + Duration::from_secs(600));
            s.schedule();
            for _ in 0..10_000 {
                s.handle_native_pong();
            }
            assert_eq!(1, wheel.entries(), "ping interval {ping}");
        }
    }

    /// Sessions that come and go leave no timer behind, whether they are closed or dropped
    /// without that (a client that leaves before its session is connected).
    #[test]
    fn sessions_that_are_gone_leave_no_timer() {
        let wheel = TestWheel::new();
        for i in 0..1000 {
            let (s, _rx) = session_on(
                Arc::new(wheel.clone()),
                vec![
                    SessionOption::PingInterval(Duration::from_secs(86400)),
                    SessionOption::PongTimeout(Duration::from_secs(6)),
                ],
            );
            s.start_timers();
            s.handle_native_pong();
            if i % 2 == 0 {
                s.set_connected(true);
                s.disconnect_now("Read closed", CLOSE_NORMAL_CLOSURE);
            }
        }
        // The last reference to some is a drain's, on the task pool.
        let started = Instant::now();
        while wheel.entries() > 0 && started.elapsed() < Duration::from_secs(60) {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(0, wheel.entries());
    }

    #[test]
    fn handshake_deadline_disconnects_idle_sessions() {
        let clock = TestClock::new();
        let deadline = clock.now() + Duration::from_secs(1);
        let (s, rx) = session(&clock, vec![SessionOption::HandshakeMessageDeadline(deadline)]);
        assert!(!s.authenticate_on_connect());
        s.start_timers();

        clock.advance(Duration::from_secs(1));
        assert_eq!(r#"{"type":"disconnect","reason":"idle_timeout","reconnect":false}"#, next(&rx));
        assert_eq!(format!("close:{CLOSE_NORMAL_CLOSURE}"), next(&rx));
        assert!(s.is_closed());
    }

    #[test]
    fn handshake_deadline_keeps_connected_sessions() {
        let clock = TestClock::new();
        let deadline = clock.now() + Duration::from_secs(1);
        let (s, rx) = session(&clock, vec![SessionOption::HandshakeMessageDeadline(deadline)]);
        s.set_connected(true);
        s.start_timers();

        clock.advance(Duration::from_secs(2));
        assert!(!s.is_closed());
        assert!(rx.try_recv().is_err());
    }

    /// Frames up to the close (pings left out).
    fn frames_until_close(rx: &Receiver<String>) -> Vec<String> {
        let mut frames = Vec::new();
        loop {
            let frame = next(rx);
            if !frame.starts_with(r#"{"type":"ping""#) {
                frames.push(frame.clone());
            }
            if frame.starts_with("close:") {
                return frames;
            }
        }
    }

    /// A session whose authentication outlasts its first pong deadline owes no pong
    /// yet: the deadline passes without a disconnect, and once the session is
    /// connected its pings and its pong deadline go on as usual.
    #[test]
    fn a_pong_deadline_before_the_session_is_connected_keeps_its_timers() {
        let clock = TestClock::new();
        let (s, rx) = session(
            &clock,
            vec![
                SessionOption::PingInterval(Duration::from_secs(3)),
                SessionOption::PongTimeout(Duration::from_secs(1)),
            ],
        );
        s.start_timers();

        // The first ping comes within 4.5s, its pong deadline a second later.
        clock.advance(Duration::from_secs(6));
        assert!(!s.is_closed());
        assert_eq!(1, clock.pending(), "a timer is armed for the next ping");

        // Connected, then its first message (which answers the pings so far).
        s.set_connected(true);
        s.keepalive();
        while rx.try_recv().is_ok() {}
        let ping = lock(&s.timers).ping.expect("a ping scheduled");
        clock.advance(ping - clock.now());
        assert!(next(&rx).starts_with(r#"{"type":"ping","message":"#), "pings go on");
        clock.advance(Duration::from_secs(1));
        assert_eq!(
            vec![
                r#"{"type":"disconnect","reason":"no_pong","reconnect":true}"#.to_owned(),
                format!("close:{CLOSE_NORMAL_CLOSURE}")
            ],
            frames_until_close(&rx),
            "the pong timeout applies once it is connected"
        );
    }

    /// A pong deadline that passes before the handshake deadline leaves it armed:
    /// an idle session that is never connected is still disconnected at its
    /// handshake deadline.
    #[test]
    fn a_pong_deadline_before_the_handshake_deadline_keeps_it() {
        let clock = TestClock::new();
        let deadline = clock.now() + Duration::from_secs(30);
        let (s, rx) = session(
            &clock,
            vec![
                SessionOption::PingInterval(Duration::from_secs(3)),
                SessionOption::PongTimeout(Duration::from_secs(1)),
                SessionOption::HandshakeMessageDeadline(deadline),
            ],
        );
        s.start_timers();

        clock.advance(Duration::from_secs(29));
        assert!(!s.is_closed());
        clock.advance(Duration::from_secs(1));
        assert_eq!(
            vec![
                r#"{"type":"disconnect","reason":"idle_timeout","reconnect":false}"#.to_owned(),
                format!("close:{CLOSE_NORMAL_CLOSURE}")
            ],
            frames_until_close(&rx)
        );
        assert!(s.is_closed());
    }

    #[test]
    fn cache_entry_is_go_json() {
        let clock = TestClock::new();
        let (s, _rx) = session(&clock, vec![]);
        s.set_identifiers("user:1");
        s.subscriptions().add_channel("chat");
        s.subscriptions().add_channel_stream("chat", "s1");
        s.update_env(&mut |env| {
            env.merge_connection_state(&[("b".into(), "2".into()), ("a".into(), "1".into())].into())
        });
        let entry = String::from_utf8(s.to_cache_entry().unwrap()).unwrap();
        let entry = entry.replace(&format!(r#","tok":"{}""#, s.restore_token()), "");
        assert_eq!(r#"{"ids":"user:1","subs":{"chat":["s1"]},"cstate":{"a":"1","b":"2"},"istate":{}}"#, entry);

        // `disc` and `unrec` are written when set (AnyCable 1.6.23).
        s.mark_disconnectable(true);
        s.mark_unrecoverable();
        let entry = String::from_utf8(s.to_cache_entry().unwrap()).unwrap();
        let entry = entry.replace(&format!(r#","tok":"{}""#, s.restore_token()), "");
        assert_eq!(
            r#"{"ids":"user:1","subs":{"chat":["s1"]},"cstate":{"a":"1","b":"2"},"istate":{},"disc":true,"unrec":true}"#,
            entry
        );
    }

    /// An entry marked unrecoverable is not restored, and nothing of it is
    /// applied, as in AnyCable 1.6.23.
    #[test]
    fn unrecoverable_entries_are_not_restored() {
        let clock = TestClock::new();
        let (s, _rx) = session(&clock, vec![]);
        let err = s.restore_from_cache(br#"{"ids":"x","subs":{"c":["s"]},"disc":true,"unrec":true}"#).unwrap_err();
        assert_eq!(NOT_RECOVERABLE, err.0);
        assert_eq!("", s.get_identifiers());
        assert!(s.subscriptions().channels().is_empty());
        assert!(!s.is_disconnectable());
    }

    /// Pins D-125: entries written by AnyCable 1.6.21 and Cabby 0.5.3 and earlier keep
    /// their Disconnect interest under `Disconnectable`; Cabby reads that key as
    /// `disc` (AnyCable 1.6.23 ignores it).
    #[test]
    fn deviation_d125_the_disconnectable_key_of_older_entries_is_read() {
        assert!(decode_cache_entry(br#"{"ids":"x","Disconnectable":true}"#).unwrap().disconnectable);
        assert!(decode_cache_entry(br#"{"ids":"x","disc":true}"#).unwrap().disconnectable);
        assert!(!decode_cache_entry(br#"{"ids":"x","Disconnectable":false}"#).unwrap().disconnectable);
        assert!(!decode_cache_entry(br#"{"ids":"x"}"#).unwrap().disconnectable);
    }

    /// Deviation D-084: the cache entry keeps when the application
    /// authenticated the session (sessions without one write Go's entry).
    #[test]
    fn deviation_d084_cache_entry_keeps_the_authentication_time() {
        let clock = TestClock::new();
        let (s, _rx) = session(&clock, vec![]);
        s.set_identifiers("user:1");
        s.mark_authenticated(Some(1_800_000_000_000_000), None);
        let entry = String::from_utf8(s.to_cache_entry().unwrap()).unwrap();
        let entry = entry.replace(&format!(r#","tok":"{}""#, s.restore_token()), "");
        assert_eq!(r#"{"ids":"user:1","subs":{},"cstate":{},"istate":{},"authenticated_at":1800000000000000}"#, entry);
        assert_eq!(Some(1_800_000_000_000_000), decode_cache_entry(entry.as_bytes()).unwrap().authenticated_at);
        assert_eq!(None, decode_cache_entry(br#"{"ids":"x"}"#).unwrap().authenticated_at);
    }

    #[test]
    fn cache_entry_fields_match_case_insensitively() {
        let clock = TestClock::new();
        let (s, _rx) = session(&clock, vec![]);
        s.restore_from_cache(br#"{"IDS":"x","Subs":{"c":null},"disconnectable":true,"cstate":null,"other":1}"#)
            .unwrap();
        assert_eq!("x", s.get_identifiers());
        assert_eq!(Some(Vec::<String>::new()), s.subscriptions().streams_for("c"));
        assert!(s.is_disconnectable());
        assert!(s.restore_from_cache(b"[1]").is_err());
    }

    /// Records the commands it executes.
    struct Commands(Mutex<Sender<String>>);

    impl Executor for Commands {
        fn handle_command(&self, _session: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
            let _ = lock(&self.0).send(msg.identifier.clone());
            Ok(())
        }
        fn disconnect(&self, _session: &Arc<Session>) -> Result<(), NodeError> {
            Ok(())
        }
    }

    /// Counts released read permits.
    struct Permit(Arc<AtomicU64>);

    impl Drop for Permit {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn reader_executes_messages_in_order_then_disconnects() {
        let clock = TestClock::new();
        let (s, frames) = session(&clock, vec![]);
        let (tx, commands) = channel();
        s.set_executor(Arc::new(Commands(Mutex::new(tx))));
        s.set_connected(true);
        let (done_tx, done) = channel();
        let reader = Arc::new(s.reader(Box::new(move || done_tx.send(()).unwrap())));
        let released = Arc::new(AtomicU64::new(0));

        for i in 0..50 {
            let msg = format!(r#"{{"command":"message","identifier":"{i}","data":"{{}}"}}"#);
            reader.message(Bytes::from(msg), Box::new(Permit(released.clone())));
        }
        reader.end(ConnectionError("websocket: close 1000 (normal)".into()));

        let got: Vec<String> = (0..50).map(|_| next(&commands)).collect();
        assert_eq!((0..50).map(|i| i.to_string()).collect::<Vec<_>>(), got);
        done.recv_timeout(Duration::from_secs(5)).expect("the callback runs when reading ends");
        assert_eq!(50, released.load(Ordering::SeqCst), "every permit is released after its message");
        assert!(s.is_closed());
        assert_eq!(format!("close:{CLOSE_NORMAL_CLOSURE}"), next(&frames));

        // Nothing is executed after the end.
        reader.message(Bytes::from_static(br#"{"command":"message","identifier":"late"}"#), Box::new(()));
        assert!(commands.recv_timeout(Duration::from_millis(100)).is_err());
    }

    /// Panics on the message for `panic`, records the others.
    struct Panicking(Mutex<Sender<String>>);

    impl Executor for Panicking {
        fn handle_command(&self, _session: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
            assert_ne!("panic", msg.identifier, "a command that panics");
            let _ = lock(&self.0).send(msg.identifier.clone());
            Ok(())
        }
        fn disconnect(&self, _session: &Arc<Session>) -> Result<(), NodeError> {
            Ok(())
        }
    }

    /// A message whose execution panics (the command pool catches the panic)
    /// does not stop the reader: the next message and the end of the
    /// connection are still executed.
    #[test]
    fn reader_goes_on_after_a_message_that_panics() {
        let clock = TestClock::new();
        let (s, _frames) = session(&clock, vec![]);
        let (tx, commands) = channel();
        s.set_executor(Arc::new(Panicking(Mutex::new(tx))));
        s.set_connected(true);
        let (done_tx, done) = channel();
        let reader = Arc::new(s.reader(Box::new(move || done_tx.send(()).unwrap())));

        for id in ["panic", "after"] {
            let msg = format!(r#"{{"command":"message","identifier":"{id}","data":"{{}}"}}"#);
            reader.message(Bytes::from(msg), Box::new(()));
        }
        reader.end(ConnectionError("websocket: close 1000 (normal)".into()));

        assert_eq!("after", next(&commands));
        done.recv_timeout(Duration::from_secs(5)).expect("the callback runs when reading ends");
        assert!(s.is_closed());
    }

    /// Executes each command once the test lets it go (an RPC call that waits
    /// for the application).
    struct Waiting(Mutex<Receiver<()>>);

    impl Executor for Waiting {
        fn handle_command(&self, _session: &Arc<Session>, _msg: &Message) -> Result<(), NodeError> {
            let _ = lock(&self.0).recv_timeout(Duration::from_secs(10));
            Ok(())
        }
        fn disconnect(&self, _session: &Arc<Session>) -> Result<(), NodeError> {
            Ok(())
        }
    }

    /// A message nested deeper than the default decoder takes runs on a
    /// deep-nesting thread; the command pool worker that waits for it gives
    /// its seat up meanwhile (D-036), so a command that waits for the
    /// application there does not hold other sessions' commands back.
    #[test]
    fn deviation_d036_a_deeply_nested_message_gives_its_seat_up() {
        let clock = TestClock::new();
        let (s, _frames) = session(&clock, vec![]);
        let (release, waiting) = channel();
        s.set_executor(Arc::new(Waiting(Mutex::new(waiting))));
        let deep = format!(r#"{{"command":"message","identifier":"x","data":{}{}}}"#, "[".repeat(200), "]".repeat(200));

        let pool = super::super::tasks::TestPool::new("test-deep-seat", 1);
        let (done_tx, done) = channel();
        let other = done_tx.clone();
        pool.execute(Box::new(move || {
            s.read_message(deep.as_bytes()).expect("a command");
            done_tx.send("deep").unwrap();
        }));
        pool.execute(Box::new(move || other.send("other").unwrap()));
        let first = done.recv_timeout(Duration::from_secs(2));
        release.send(()).unwrap();
        assert_eq!(Ok("other"), first, "another command waited for the deep one");
        assert_eq!(Ok("deep"), done.recv_timeout(Duration::from_secs(5)));
    }

    /// Deviation D-074: after an undecodable message later ones are read and
    /// dropped, and the end of the connection ends the session.
    #[test]
    fn deviation_d074_reader_discards_after_an_undecodable_message() {
        let clock = TestClock::new();
        let (s, frames) = session(&clock, vec![]);
        let (tx, commands) = channel();
        s.set_executor(Arc::new(Commands(Mutex::new(tx))));
        s.set_connected(true);
        let (done_tx, done) = channel();
        let reader = Arc::new(s.reader(Box::new(move || done_tx.send(()).unwrap())));
        let released = Arc::new(AtomicU64::new(0));

        reader.message(Bytes::from_static(b"not json"), Box::new(Permit(released.clone())));
        reader.message(
            Bytes::from_static(br#"{"command":"message","identifier":"1"}"#),
            Box::new(Permit(released.clone())),
        );

        done.recv_timeout(Duration::from_secs(5)).expect("the callback runs (upstream's reader returns)");
        reader.message(Bytes::from_static(br#"{"command":"ping"}"#), Box::new(Permit(released.clone())));
        assert!(commands.recv_timeout(Duration::from_millis(100)).is_err(), "nothing is executed");
        let deadline = Instant::now() + Duration::from_secs(5);
        while released.load(Ordering::SeqCst) < 3 {
            assert!(Instant::now() < deadline, "the transport reads on");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!s.is_closed(), "the session stays");

        reader.end(ConnectionError("websocket: close 1006 (abnormal closure): unexpected EOF".into()));
        assert!(next(&frames).starts_with("close:"), "the end of the connection ends the session");
        assert!(s.is_closed());
        assert!(!s.is_connected());
    }

    /// Deviation D-074: native pongs do not count after an undecodable message.
    #[test]
    fn deviation_d074_native_pongs_do_not_count_after_an_undecodable_message() {
        for (message, count) in [(&br#"{"command":"message","identifier":"1"}"#[..], true), (b"not json", false)] {
            let clock = TestClock::new();
            let opts = vec![
                SessionOption::PingInterval(Duration::from_secs(1)),
                SessionOption::PongTimeout(Duration::from_secs(4)),
            ];
            let (s, _frames) = session(&clock, opts);
            s.start_timers();
            let deadline = lock(&s.timers).pong.expect("a pong deadline");
            let reader = Arc::new(s.reader(Box::new(|| {})));
            let (released_tx, released) = channel();
            struct Signal(Sender<()>);
            impl Drop for Signal {
                fn drop(&mut self) {
                    let _ = self.0.send(());
                }
            }
            reader.message(Bytes::from_static(message), Box::new(Signal(released_tx)));
            released.recv_timeout(Duration::from_secs(5)).expect("the message is handled");

            clock.advance(Duration::from_millis(1));
            s.handle_native_pong();
            let expected = if count { None } else { Some(deadline) };
            assert_eq!(expected, lock(&s.timers).pong);
        }
    }

    /// Handles pongs as the node does, on the transport's thread.
    struct Pongs;

    impl Executor for Pongs {
        fn handle_command(&self, session: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
            assert_eq!("pong", msg.command);
            session.keepalive();
            session.reset_pong();
            Ok(())
        }
        fn disconnect(&self, _session: &Arc<Session>) -> Result<(), NodeError> {
            Ok(())
        }
        fn is_inline(&self, _msg: &Message) -> bool {
            true
        }
    }

    /// Deviation D-074: a JSON pong does not count after an undecodable message,
    /// though it is otherwise handled on the transport's thread.
    #[test]
    fn deviation_d074_json_pongs_do_not_count_after_an_undecodable_message() {
        for undecodable in [false, true] {
            let clock = TestClock::new();
            let opts = vec![
                SessionOption::PingInterval(Duration::from_secs(1)),
                SessionOption::PongTimeout(Duration::from_secs(4)),
            ];
            let (s, _frames) = session(&clock, opts);
            s.set_executor(Arc::new(Pongs));
            s.start_timers();
            let deadline = lock(&s.timers).pong.expect("a pong deadline");
            let reader = Arc::new(s.reader(Box::new(|| {})));
            let released = Arc::new(AtomicU64::new(0));
            if undecodable {
                reader.message(Bytes::from_static(b"not json"), Box::new(()));
                // Handled, and nothing scheduled any more: a pong would run inline.
                let due = Instant::now() + Duration::from_secs(5);
                while lock(&reader.state).running || !lock(&reader.state).discarding {
                    assert!(Instant::now() < due, "the message is handled");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }

            reader.message(Bytes::from_static(br#"{"command":"pong"}"#), Box::new(Permit(released.clone())));
            assert_eq!(1, released.load(Ordering::SeqCst), "nothing waits");
            let moved = lock(&s.timers).pong != Some(deadline);
            assert_eq!(!undecodable, moved);
        }
    }

    /// A non-blocking transport that takes `capacity` frames, then refuses until
    /// released.
    #[derive(Default)]
    struct Valve {
        frames: Mutex<Vec<String>>,
        capacity: Mutex<usize>,
        refused: AtomicBool,
        refusals: AtomicU64,
        handler: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
        /// Runs once when the transport next refuses a frame, before the writer
        /// learns about it.
        on_refusal: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        /// The last write's.
        timeout: Mutex<Duration>,
        /// The connection failed: every write fails.
        failed: AtomicBool,
    }

    impl Valve {
        fn frames(&self) -> Vec<String> {
            lock(&self.frames).clone()
        }

        fn is_refused(&self) -> bool {
            self.refused.load(Ordering::SeqCst)
        }

        fn refusals(&self) -> u64 {
            self.refusals.load(Ordering::SeqCst)
        }

        fn check_failed(&self) -> Result<(), ConnectionError> {
            if self.failed.load(Ordering::SeqCst) { Err(ConnectionError("broken pipe".into())) } else { Ok(()) }
        }

        fn release(&self, n: usize) {
            *lock(&self.capacity) += n;
            if self.refused.swap(false, Ordering::SeqCst)
                && let Some(handler) = lock(&self.handler).as_ref()
            {
                handler();
            }
        }
    }

    impl Connection for Valve {
        fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
            self.check_failed()?;
            lock(&self.frames).push(String::from_utf8_lossy(msg).into_owned());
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
            lock(&self.frames).push(format!("close:{code}"));
        }
        fn nonblocking(&self) -> bool {
            true
        }
        fn try_write_frame(&self, frame: &Arc<SentFrame>, timeout: Duration) -> Result<bool, ConnectionError> {
            *lock(&self.timeout) = timeout;
            self.check_failed()?;
            let mut capacity = lock(&self.capacity);
            if *capacity == 0 {
                drop(capacity);
                self.refusals.fetch_add(1, Ordering::SeqCst);
                self.refused.store(true, Ordering::SeqCst);
                let on_refusal = lock(&self.on_refusal).take();
                if let Some(f) = on_refusal {
                    f();
                }
                return Ok(false);
            }
            *capacity -= 1;
            lock(&self.frames).push(String::from_utf8_lossy(&frame.payload).into_owned());
            Ok(true)
        }
        fn set_writable_handler(&self, handler: Box<dyn Fn() + Send + Sync>) {
            *lock(&self.handler) = Some(handler);
        }
    }

    #[test]
    fn nonblocking_transports_are_written_by_the_producer_and_resumed_when_writable() {
        let valve = Arc::new(Valve { capacity: Mutex::new(2), ..Default::default() });
        let s = Session::build(valve.clone(), SessionEnv::new("/cable", None));
        s.send_messages();
        s.set_connected(true);

        for i in 0..5 {
            s.send_json_transmission(&format!("{{\"n\":{i}}}"));
        }
        // Written synchronously while the transport takes frames; the rest waits.
        assert_eq!(vec![r#"{"n":0}"#, r#"{"n":1}"#], valve.frames());

        valve.release(10);
        assert_eq!(vec![r#"{"n":0}"#, r#"{"n":1}"#, r#"{"n":2}"#, r#"{"n":3}"#, r#"{"n":4}"#], valve.frames());

        // Close frames go through the pool drain.
        s.disconnect("bye", CLOSE_NORMAL_CLOSURE);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !valve.frames().last().is_some_and(|f| f.starts_with("close:")) {
            assert!(Instant::now() < deadline, "no close: {:?}", valve.frames());
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(Some(&format!("close:{CLOSE_NORMAL_CLOSURE}")), valve.frames().last());
    }

    /// Records the deadline of each write.
    #[derive(Default)]
    struct Deadlines(Mutex<Vec<Instant>>);

    impl Connection for Deadlines {
        fn write(&self, _msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
            lock(&self.0).push(deadline);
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
        fn close(&self, _code: i32, _reason: &str) {}
    }

    /// `Connection::try_write_frame`, as transports that do not override it have it.
    #[test]
    fn the_default_nonblocking_write_honours_the_timeout() {
        let conn = Deadlines::default();
        let frame = Arc::new(SentFrame::text(b"x".to_vec()));
        for timeout in [Duration::ZERO, Duration::from_secs(7), MAX_TIMER_INTERVAL] {
            let before = Instant::now();
            assert_eq!(Ok(true), conn.try_write_frame(&frame, timeout));
            let after = Instant::now();
            let deadline = lock(&conn.0).pop().unwrap();
            assert!(before + timeout <= deadline && deadline <= after + timeout, "{timeout:?}");
        }
        // Too long for the clock: no overflow, and no early deadline either.
        assert_eq!(Ok(true), conn.try_write_frame(&frame, Duration::MAX));
        assert!(lock(&conn.0).pop().unwrap() > Instant::now() + MAX_TIMER_INTERVAL);
    }

    #[test]
    fn nonblocking_transports_get_the_write_timeout() {
        let valve = Arc::new(Valve { capacity: Mutex::new(3), ..Default::default() });
        let s = Session::build(valve.clone(), SessionEnv::new("/cable", None));
        s.send_json_transmission("queued before the writer is attached");
        s.send_messages();
        assert_eq!(DEFAULT_WRITE_TIMEOUT, *lock(&valve.timeout));
        s.apply(vec![SessionOption::WriteTimeout(Duration::from_secs(7))]);
        s.send_json_transmission("written straight");
        assert_eq!(Duration::from_secs(7), *lock(&valve.timeout));
        s.apply(vec![SessionOption::WriteTimeout(Duration::MAX)]);
        s.send_json_transmission("clamped");
        assert_eq!(MAX_TIMER_INTERVAL, *lock(&valve.timeout));
    }

    #[test]
    fn nonblocking_fast_path_preserves_order_and_metrics_under_concurrent_backpressure() {
        let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        metrics.register_counter(METRICS_SENT_MSG, "sent");
        metrics.register_counter(METRICS_DATA_SENT, "bytes");

        let valve = Arc::new(Valve { capacity: Mutex::new(1), ..Default::default() });
        let s = Session::build(valve.clone(), SessionEnv::new("/cable", None));
        s.apply(vec![SessionOption::Metrics(metrics.clone())]);
        s.send_messages();
        s.set_connected(true);

        const THREADS: usize = 4;
        const PER_THREAD: usize = 50;
        const TOTAL: usize = THREADS * PER_THREAD;
        let expected_bytes: u64 =
            (0..THREADS).flat_map(|t| (0..PER_THREAD).map(move |i| format!("{t}:{i}").len() as u64)).sum();

        let releaser = {
            let valve = valve.clone();
            std::thread::spawn(move || {
                let mut n = 1usize;
                let deadline = Instant::now() + Duration::from_secs(5);
                while valve.frames().len() < TOTAL && Instant::now() < deadline {
                    if valve.is_refused() {
                        valve.release(n);
                        n = (n % 3) + 1;
                    } else {
                        std::thread::yield_now();
                    }
                }
            })
        };

        let producers: Vec<_> = (0..THREADS)
            .map(|t| {
                let s = s.clone();
                std::thread::spawn(move || {
                    for i in 0..PER_THREAD {
                        s.send_json_transmission(&format!("{t}:{i}"));
                    }
                })
            })
            .collect();

        for p in producers {
            p.join().unwrap();
        }
        releaser.join().unwrap();

        let frames = valve.frames();
        assert!(valve.refusals() > 0, "transport must refuse frames to exercise backpressure/resume");
        assert_eq!(TOTAL, frames.len(), "writer stalled after {} refusals", valve.refusals());
        let mut last = [None::<usize>; THREADS];
        for f in &frames {
            let (t, i) = f.split_once(':').unwrap();
            let (t, i): (usize, usize) = (t.parse().unwrap(), i.parse().unwrap());
            assert_eq!(last[t].map_or(0, |prev| prev + 1), i, "out-of-order frame for producer {t}: {frames:?}");
            last[t] = Some(i);
        }
        assert_eq!(last, [Some(PER_THREAD - 1); THREADS]);
        assert_eq!(TOTAL as u64, metrics.counter(METRICS_SENT_MSG).unwrap().value());
        assert_eq!(expected_bytes, metrics.counter(METRICS_DATA_SENT).unwrap().value());
    }

    /// The interleaving in which a parking thread that lost the writer must not
    /// consume a wakeup meant for its current owner (`load`, never `swap`, in
    /// [`Session::park_refused`]): with `swap` the second frame stays parked
    /// although the transport is writable.
    #[test]
    fn a_parking_thread_that_lost_the_writer_leaves_the_wakeup_to_its_owner() {
        let valve = Arc::new(Valve::default());
        let s = Session::build(valve.clone(), SessionEnv::new("/cable", None));
        s.send_messages();
        s.set_connected(true);

        let (refused_tx, refused) = channel::<()>();
        let (resume_tx, resume) = channel::<()>();
        let (producer_tx, producer) = channel();
        // This thread (T) is paused after it parked "a"; everything below happens
        // before it checks the flag.
        let (valve2, s2, s3) = (valve.clone(), s.clone(), s.clone());
        PARK_PAUSE.set(Some(Box::new(move || {
            // The io loop signals writable: its handler takes the writer over, sends
            // "a" and goes idle.
            valve2.release(1);
            assert_eq!(vec!["a"], valve2.frames());

            // Another producer (P) takes the writer and is refused; it is held
            // before it can park "b".
            *lock(&valve2.on_refusal) = Some(Box::new(move || {
                refused_tx.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(5)).unwrap();
            }));
            let p = std::thread::spawn(move || s2.send_json_transmission("b"));
            refused.recv_timeout(Duration::from_secs(5)).expect("P is refused");

            // The io loop signals writable again. P still owns the writer, so the
            // handler only sets the flag.
            valve2.release(1);
            assert_eq!(WRITER_BUSY, s3.writer.load(Ordering::SeqCst));
            producer_tx.send(p).unwrap();
        })));
        s.send_json_transmission("a");

        // T resumed, looked at the flag and lost the race. Now P parks "b": it must
        // find the flag and write it, as no other signal is coming.
        resume_tx.send(()).unwrap();
        producer.recv_timeout(Duration::from_secs(5)).unwrap().join().unwrap();
        assert_eq!(vec!["a", "b"], valve.frames(), "the wakeup was consumed by the thread that lost the writer");
        assert_eq!(WRITER_IDLE, s.writer.load(Ordering::SeqCst));
    }

    /// A frame the transport fails on is not taken, also when the transport
    /// first refused it as full and then failed (calling the writable handler,
    /// as a failing transport does).
    #[test]
    fn a_frame_the_transport_fails_on_is_not_taken() {
        for refused_first in [false, true] {
            let valve = Arc::new(Valve::default());
            let s = Session::build(valve.clone(), SessionEnv::new("/cable", None));
            s.send_messages();
            s.set_connected(true);

            if refused_first {
                let failing = valve.clone();
                *lock(&valve.on_refusal) = Some(Box::new(move || {
                    failing.failed.store(true, Ordering::SeqCst);
                    failing.release(0);
                }));
            } else {
                valve.failed.store(true, Ordering::SeqCst);
            }
            let taken = s.push_frame(Arc::new(SentFrame::text(b"x".to_vec())));
            assert_eq!((false, u64::from(refused_first)), (taken, valve.refusals()), "refused first: {refused_first}");
        }
    }

    #[test]
    fn nonblocking_slow_client_overflows_while_waiting_for_writable() {
        let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        metrics.register_counter(METRICS_DISCONNECTED_SLOW_CLIENTS, "slow");

        let valve = Arc::new(Valve { capacity: Mutex::new(1), ..Default::default() });
        let s = Session::build(valve.clone(), SessionEnv::new("/cable", None));
        s.apply(vec![SessionOption::Metrics(metrics.clone()), SessionOption::MaxPendingSize(20)]);
        s.send_messages();
        s.set_connected(true);

        // First frame passes straight through; second parks in `refused`;
        // subsequent frames fill `write_queue` past 20 bytes and trigger overflow.
        for _ in 0..5 {
            s.send_json_transmission("0123456789");
        }
        assert!(s.is_closed(), "slow client must be closed on pending overflow");
        assert_eq!(1, metrics.counter(METRICS_DISCONNECTED_SLOW_CLIENTS).unwrap().value());
    }

    /// A session over an SSE connection to a client that reads nothing yet:
    /// the response queues `max_buffered` bytes, and the client's writes fail
    /// after `write_timeout` without progress. The response future is
    /// returned, for the client to read.
    struct StalledSse {
        session: Arc<Session>,
        writer: crate::server::SharedResponseWriter,
        response: Option<std::pin::Pin<Box<dyn std::future::Future<Output = crate::server::Response> + Send>>>,
        rt: tokio::runtime::Runtime,
    }

    impl StalledSse {
        fn new(max_buffered: usize, write_timeout: Duration, opts: Vec<SessionOption>) -> Self {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            // Outside `rt`: the response's own timers run on the server's runtime.
            let (w, _gone, response) =
                crate::server::channel_response_with_limits(max_buffered, write_timeout, false, None, None);
            let writer = crate::server::shared_writer(Box::new(w));
            {
                let mut w = crate::server::lock_writer(&writer);
                w.write_header(200);
                w.flush();
            }
            let conn = Arc::new(crate::sse::Connection::with_writer(writer.clone()));
            conn.established();
            let session = Session::build(conn, SessionEnv::new("/events", None));
            session.apply(opts);
            session.set_connected(true);
            Self { session, writer, response: Some(Box::pin(response)), rt }
        }

        /// Sends `n` events of about 50 bytes: `data: <i> xxx...`.
        fn send(&self, n: usize) {
            for i in 0..n {
                self.session.send_frame(SentFrame::text(format!("data: {i:02} {}", "x".repeat(40)).into_bytes()));
            }
        }

        fn writer_state(&self) -> u8 {
            self.session.writer.load(Ordering::SeqCst)
        }

        /// Reads the body until it holds `n` events.
        fn read_events(&mut self, n: usize) -> Vec<String> {
            use http_body_util::BodyExt;
            let response = self.response.take().expect("read once");
            self.rt.block_on(async {
                let mut body = response.await.into_body();
                let mut text = String::new();
                while text.matches("\n\n").count() < n {
                    let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
                        .await
                        .expect("an event within 5 s")
                        .expect("the body goes on")
                        .expect("data");
                    text.push_str(&String::from_utf8_lossy(&frame.into_data().unwrap()));
                }
                text.split_terminator("\n\n").map(str::to_owned).collect()
            })
        }
    }

    /// D-141: a session over an SSE connection whose client reads nothing
    /// holds no thread. As over a WebSocket, its writer parks the event the
    /// response refused and waits to be told that the client has read
    /// (`WRITER_WAIT_WRITABLE`). Once the client reads, every event arrives
    /// once, in order and whole. Before, the writer drained on the task pool
    /// and its thread waited in the response writer.
    #[test]
    fn deviation_d141_a_stalled_sse_session_holds_no_writer_thread() {
        let mut sse = StalledSse::new(64, Duration::from_secs(60), Vec::new());
        sse.session.send_messages();
        sse.send(10);
        crate::node::test_support::wait_until("the writer waits for the client", || {
            sse.writer_state() == WRITER_WAIT_WRITABLE
        });

        let events = sse.read_events(10);
        let want: Vec<String> = (0..10).map(|i| format!("data: {i:02} {}", "x".repeat(40))).collect();
        assert_eq!(want, events);
        crate::node::test_support::wait_until("the writer is idle", || sse.writer_state() == WRITER_IDLE);
        drop(crate::server::lock_writer(&sse.writer));
    }

    /// A session disconnected with a message twice, as by the hub and by
    /// its own server, queues one disconnect message and one close frame:
    /// the second disconnect finds it closed.
    #[test]
    fn a_session_disconnected_twice_queues_one_disconnect() {
        let sse = StalledSse::new(64, Duration::from_secs(60), Vec::new());
        sse.session.send_messages();
        sse.send(10);
        crate::node::test_support::wait_until("seven events queued", || sse.session.write_queue.len() == 7);

        let msg = DisconnectMessage::new(REMOTE_DISCONNECT_REASON, true);
        let encoded = cabby_core::hub::EncodedMessage::new(cabby_core::common::EncodedMessage::Disconnect(msg.clone()));
        cabby_core::hub::HubSession::disconnect_with_message(sse.session.as_ref(), &encoded, REMOTE_DISCONNECT_REASON);
        sse.session.disconnect_with_message(&msg, REMOTE_DISCONNECT_REASON);
        assert_eq!(9, sse.session.write_queue.len(), "the events, a disconnect message and a close frame");
    }

    /// D-141: the ping timer of a stalled SSE session does not wait for the
    /// client: the ping is queued behind the events, the callback returns and
    /// arms the next ping. Before, the callback wrote the ping itself and
    /// waited behind the session's blocked write.
    #[test]
    fn deviation_d141_pings_of_a_stalled_sse_session_do_not_wait() {
        let clock = TestClock::new();
        let sse =
            StalledSse::new(64, Duration::from_secs(60), vec![SessionOption::PingInterval(Duration::from_secs(3))]);
        sse.session.edit_settings(|s| s.clock = Arc::new(clock.clone()));
        sse.session.send_messages();
        sse.session.start_timers();
        // Two events fill the response's queue; the third waits for the
        // client, the other seven in the session's queue.
        sse.send(10);
        crate::node::test_support::wait_until("seven events queued", || sse.session.write_queue.len() == 7);

        // Callbacks run on the advancing thread.
        let (tx, advanced) = channel();
        {
            let clock = clock.clone();
            std::thread::spawn(move || {
                clock.advance(Duration::from_millis(4500));
                let _ = tx.send(());
            });
        }
        advanced.recv_timeout(Duration::from_secs(5)).expect("the ping callback returns");
        assert_eq!(8, sse.session.write_queue.len(), "the ping is queued behind the events");
        assert_eq!(1, clock.pending(), "the next ping is armed");
    }

    /// D-141: a stalled SSE session whose response failed because its client
    /// took nothing for the write timeout (here a write that waited for room
    /// fails it) counts a write timeout (`timeout_server_msg_total`) and a
    /// failed send, as a WebSocket session does. Before, the failure's text
    /// (`timed out`) did not read as a timeout, and only the failed send was
    /// counted.
    #[test]
    fn deviation_d141_a_stalled_sse_session_counts_a_write_timeout() {
        let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        metrics.register_counter(METRICS_WRITE_TIMEOUT, "timeouts");
        metrics.register_counter(METRICS_FAILED_SENT, "failed");
        let sse = StalledSse::new(64, Duration::from_millis(50), vec![SessionOption::Metrics(metrics.clone())]);
        sse.session.send_messages();
        sse.send(10);
        crate::node::test_support::wait_until("the writer waits for the client", || {
            sse.writer_state() == WRITER_WAIT_WRITABLE
        });
        let waited = crate::server::lock_writer(&sse.writer).write(b"data: late\n\n").map_err(|e| e.to_string());
        assert_eq!(Err("i/o timeout".to_owned()), waited);
        crate::node::test_support::wait_until("the session is closed", || sse.session.is_closed());
        crate::node::test_support::wait_until("a write timeout is counted", || {
            metrics.counter(METRICS_WRITE_TIMEOUT).unwrap().value() == 1
        });
        assert_eq!(1, metrics.counter(METRICS_FAILED_SENT).unwrap().value());
    }

    #[test]
    fn new_session_generates_an_id_only_when_omitted() {
        let node = Node::new(crate::node::Config::new(), Vec::new());
        let id = |uid: &str| {
            let (tx, _rx) = channel();
            let conn = Arc::new(Recorder { tx: Mutex::new(tx) });
            Session::new(&node, conn, "/cable", None, uid, vec![SessionOption::Inactive]).get_id()
        };
        let generated = id("");
        assert_eq!(21, generated.len());
        assert!(generated.bytes().all(|b| b.is_ascii_alphanumeric()));
        assert_ne!(generated, id(""));
        assert_eq!("1700000000.424242", id("1700000000.424242"));
    }

    /// Pins D-137: `SessionOption::RequestId` adds `request_id` to the
    /// session's log context, after `sid`; without it the context is unchanged.
    #[test]
    fn deviation_d137_the_request_id_is_in_the_session_log_context() {
        let node = Node::new(crate::node::Config::new(), Vec::new());
        let context = |opts: Vec<SessionOption>| {
            let (tx, _rx) = channel();
            let conn = Arc::new(Recorder { tx: Mutex::new(tx) });
            let s = Session::new(&node, conn, "/cable", None, "generated-sid", opts);
            let attrs = s.logger().context().iter().map(|a| format!("{}={:?}", a.key, a.value)).collect::<Vec<_>>();
            s.disconnect_now("Closed", 1000);
            attrs
        };
        let with = context(vec![SessionOption::RequestId("req-1".into())]);
        let without = context(Vec::new());
        assert_eq!(without.len() + 1, with.len(), "{with:?}");
        assert_eq!(&without[..], &with[..without.len()]);
        assert!(without.last().is_some_and(|a| a.starts_with("sid=")), "{without:?}");
        assert!(with.last().is_some_and(|a| a.starts_with("request_id=") && a.contains("req-1")), "{with:?}");

        // An id given later is added to a logger of the session's own as well.
        let (s, _rx) = session(&TestClock::new(), vec![]);
        s.set_logger(Logger::default().with("ds", "stream"));
        s.apply(vec![SessionOption::RequestId("req-2".into())]);
        let keys = s.logger().context().iter().map(|a| a.key.to_string()).collect::<Vec<_>>();
        assert_eq!(["ds", "request_id"], keys[..]);
    }

    /// Sessions with the same settings hold them once, whatever their ids; a session with
    /// an encoder of its own, or whose settings change later, shares with none.
    #[test]
    fn sessions_with_the_same_settings_share_them() {
        let node = Node::new(crate::node::Config::new(), Vec::new());
        let new = |uid: &str, opts: Vec<SessionOption>| {
            let (tx, _rx) = channel();
            let conn = Arc::new(Recorder { tx: Mutex::new(tx) });
            Session::new(&node, conn, "/cable", None, uid, opts)
        };
        let shared = |a: &Session, b: &Session| Arc::ptr_eq(&a.settings(), &b.settings());
        let pinged = |secs| vec![SessionOption::PingInterval(Duration::from_secs(secs)), SessionOption::Inactive];
        let with = |opt| pinged(5).into_iter().chain([opt]).collect::<Vec<_>>();

        let first = new("a", pinged(5));
        assert!(shared(&first, &new("b", with(SessionOption::RequestId("r".into())))));
        assert!(!shared(&first, &new("c", pinged(6))));
        // More of them than are remembered come in between.
        let own: Vec<_> = (0..3 * SettingsCache::SIZE)
            .map(|i| {
                let s = new(&format!("own-{i}"), with(SessionOption::Encoder(Arc::new(Json))));
                assert!(!shared(&first, &s), "another encoder");
                assert!(shared(&first, &new("d", pinged(5))), "after {i}");
                s
            })
            .collect();
        assert!(!shared(&own[0], &own[1]));

        let (changed, other) = (new("e", pinged(5)), new("f", pinged(5)));
        changed.edit_settings(|s| s.pong_timeout = Duration::from_secs(1));
        assert_eq!(Duration::from_secs(1), changed.settings().pong_timeout);
        assert_eq!(Duration::ZERO, other.settings().pong_timeout, "the others keep theirs");
        assert!(shared(&first, &other));
    }

    /// A session holds a token only while something may wait for the session to close.
    #[test]
    fn the_close_token_lasts_as_long_as_its_use() {
        let (s, _rx) = session(&TestClock::new(), vec![]);
        let held = || lock(&s.lifecycle).close_token.is_some();
        let cancelled = || crate::node::call_context::close_context().expect("a call's token").is_cancelled();

        assert!(!held());
        s.with_close_context(|| {
            s.with_close_context(|| assert!(!cancelled()));
            assert!(held(), "the outer call still runs");
        });
        assert!(!held());
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            s.with_close_context(|| std::panic::resume_unwind(Box::new(())));
        }));
        assert!(panicked.is_err() && !held(), "also when the call panics");

        let kept = s.close_context();
        s.with_close_context(|| ());
        assert!(held() && !kept.is_cancelled(), "a token given out stays");
        s.with_close_context(|| {
            assert!(!cancelled());
            s.close();
            assert!(cancelled(), "a call under way learns that the session closed");
        });
        assert!(kept.is_cancelled() && !held());

        assert!(s.close_context().is_cancelled(), "a closed session");
        s.with_close_context(|| assert!(cancelled()));
        assert!(!held());
    }

    /// Events leave in the order they came, and only a backlog takes a queue.
    #[test]
    fn events_keep_their_order_and_leave_no_queue() {
        let event = |i: u8| ReadEvent::Message(Bytes::from(vec![i]), Box::new(()).into());
        let mut events = Events::default();
        let pop = |events: &mut Events| match events.pop() {
            Some(ReadEvent::Message(msg, _)) => Some(msg[0]),
            Some(ReadEvent::End(_)) => panic!("no end was pushed"),
            None => None,
        };
        events.push(event(0));
        assert!(events.more.is_none());
        for i in 1..5 {
            events.push(event(i));
        }
        assert_eq!([Some(0), Some(1)], [pop(&mut events), pop(&mut events)]);
        events.push(event(5));
        for i in 2..6 {
            assert!(!events.is_empty());
            assert_eq!(Some(i), pop(&mut events));
        }
        assert!(events.is_empty() && events.more.is_none());
        assert_eq!(None, pop(&mut events));
    }

    /// What every session costs, idle or not (64-bit; the locks are smaller on Linux).
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn sessions_stay_small() {
        assert!(size_of::<Session>() <= 936, "{}", size_of::<Session>());
        assert!(size_of::<SessionReader>() <= 136, "{}", size_of::<SessionReader>());
        assert!(size_of::<Identity>() <= 56, "{}", size_of::<Identity>());
    }

    #[test]
    fn close_errors() {
        assert!(ConnectionError("websocket: close 1000 (normal)".into()).is_close());
        assert!(ConnectionError("websocket: close 1001 (going away)".into()).is_close());
        assert!(ConnectionError("websocket: close 1005 (no status)".into()).is_close());
        assert!(!ConnectionError("websocket: close 1006 (abnormal closure)".into()).is_close());
        assert!(ConnectionError("write tcp: i/o timeout".into()).is_timeout());
    }

    /// A connection whose writes fail; reports each close as `close:<code>`.
    struct Broken(Mutex<Sender<String>>);

    impl Connection for Broken {
        fn write(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
            Err(ConnectionError("write: broken pipe".into()))
        }
        fn write_binary(&self, msg: &[u8], deadline: Instant) -> Result<(), ConnectionError> {
            self.write(msg, deadline)
        }
        fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn read(&self) -> Result<Vec<u8>, ConnectionError> {
            Err(ConnectionError("read: connection reset".into()))
        }
        fn close(&self, code: i32, _reason: &str) {
            let _ = lock(&self.0).send(format!("close:{code}"));
        }
    }

    fn broken() -> (Arc<Session>, Receiver<String>) {
        let (tx, rx) = channel();
        (Session::build(Arc::new(Broken(Mutex::new(tx))), SessionEnv::new("/cable", None)), rx)
    }

    /// A session disconnected with a message (as on server shutdown) whose
    /// message then fails to be written closes its connection: a transport
    /// that ends its response once its connection is closed does not wait for
    /// the close frame that comes after the message. Its queue takes no
    /// further frame.
    #[test]
    fn a_failed_write_after_the_session_was_disconnected_closes_the_connection() {
        let (s, rx) = broken();
        s.set_connected(true);
        s.disconnect_with_message(&DisconnectMessage::new(SERVER_RESTART_REASON, true), SERVER_RESTART_REASON);
        assert!(s.is_closed() && !s.is_connected());

        // The writer writes the message, which fails.
        s.send_messages();
        assert_eq!(format!("close:{CLOSE_ABNORMAL_CLOSURE}"), next(&rx));
        super::super::test_support::wait_until("the queue closes", || s.write_queue.is_closed_atomic());
    }

    /// A write that fails before the session is connected (while it is
    /// authenticated) closes the connection and the queue. The session itself
    /// goes on: its authentication registers it, and the end of its
    /// connection's reading then disconnects it, so the application that
    /// authenticated it is told of its disconnect.
    #[test]
    fn a_failed_write_before_the_session_is_connected_closes_the_connection() {
        let (s, rx) = broken();
        s.send_messages();
        s.send(&Reply::pong());
        assert_eq!(format!("close:{CLOSE_ABNORMAL_CLOSURE}"), next(&rx));
        super::super::test_support::wait_until("the queue closes", || s.write_queue.is_closed_atomic());
        assert!(!s.is_closed());

        s.set_connected(true);
        s.read_ended(&ConnectionError("read: connection reset".into()));
        assert!(s.is_closed() && !s.is_connected());
    }
}
