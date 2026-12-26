//! The node itself (upstream `node/node.go` and `node/controller.go`) and its
//! time abstraction.

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use cabby_core::broadcast::Undelivered;
use cabby_core::broker::{
    Broker, BrokerError, Cacheable, DeliveredPresence, PresenceInfoOptions, Presenter, SESSION_KEPT_CHANGING,
    TouchFailures,
};
use cabby_core::common::{
    CommandResult, ConnectResult, ControllerError, DisconnectMessage, ERROR_TYPE, HISTORY_CONFIRMED_TYPE,
    HISTORY_REJECTED_TYPE, HistoryRequest, Message, MessageData, Outcome, PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE,
    PRESENCE_SET_BY_APPLICATION, PRESENCE_SET_BY_APPLICATION_STATE, PRESENCE_STREAM_STATE, PRESENCE_TYPE,
    PresenceEvent, PresenceInfo, PubSubMessage, REMOTE_DISCONNECT_REASON, RemoteCommandMessage,
    RemoteDisconnectMessage, Reply, SessionEnv, Status, StreamMessage, StreamMessageMetadata, StringMap,
    UNAUTHORIZED_REASON, WELCOME_TYPE, WHISPER_COMMAND, WHISPER_STREAM_STATE, disconnection_message,
    filtered_identifier, pub_sub_message_from_json, rejection_message,
};
use cabby_core::encoders::{EncodedMessage, EncodedMessageJson};
use cabby_core::logger::{LogValue, LogValuer, Logger, compact_value_bytes, error_value, filtered_map, filtered_url};
use cabby_core::pubsub::{Activations, Subscriber as PubSubSubscriber};
use cabby_core::utils::GoPool;
use cabby_core::{log_debug, log_error, log_info, log_warn};

use super::disconnect_queue::{DisconnectPayload, InFlight, context_done};
use super::revocations::{self, Revocations};
use super::session::{
    CacheEntryIn, EntryState, NOT_RECOVERABLE, SettingsCache, decode_cache_entry, go_value_text, random_below,
};
use super::touches::Touches;
use super::*;
use crate::cli::SubscriberHandler;
use crate::debug_console::{DebugTape, Kind, NewEvent};
use crate::metrics::{CounterHandle, Instrumenter, NoopMetrics};
use crate::pusher::cache::Replay;
use crate::pusher::users::{self, SignedIn, USER_COMMAND, UserSubscription};
use crate::rpc::Context;

/// Sends `s` a `server_restart` disconnect (`reconnect: true`), unless it
/// is closed already, and detaches it from the node, unless another thread
/// has taken that.
fn restart(s: &Arc<Session>) {
    if s.close_for_restart() {
        s.detach_from_node();
    }
}

// --- Time -------------------------------------------------------------------

/// A scheduled callback (upstream `*time.Timer`).
pub trait Timer: Send + Sync {
    /// Cancels the callback; `false` if it already ran or was stopped.
    fn stop(&self) -> bool;
}

/// A periodic tick source shared by several receivers (upstream `*time.Ticker`:
/// one tick is buffered, further ticks are dropped while nobody receives).
pub trait Ticker: Send + Sync {
    /// Blocks until the next tick, or until the ticker stops (returns at
    /// once on a stopped ticker).
    fn recv(&self);
    fn stop(&self);
}

/// Time source of sessions and the disconnect queue (upstream reads `time.Now`
/// and uses `time.AfterFunc` / `time.NewTicker`).
pub trait Clock: Send + Sync {
    fn now(&self) -> Instant;
    /// Runs `f` once after `delay` unless the returned timer is stopped first.
    fn after(&self, delay: Duration, f: Box<dyn FnOnce() + Send>) -> Box<dyn Timer>;
    /// [`Clock::after`] for a callback that does not block (it queues a
    /// frame, arms a timer): a clock may run it on the thread that keeps its
    /// timers, without handing it to another. The ping of a session over a
    /// non-blocking transport is armed so.
    fn after_inline(&self, delay: Duration, f: Box<dyn FnOnce() + Send>) -> Box<dyn Timer> {
        self.after(delay, f)
    }
    fn ticker(&self, period: Duration) -> Arc<dyn Ticker>;
    /// Wall-clock time in microseconds since the Unix epoch: when sessions are
    /// authenticated and remote disconnects arrive (D-084). Defaults to the
    /// system clock.
    fn unix_micros(&self) -> i64 {
        system_unix_micros()
    }
}

fn system_unix_micros() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// The operating system clock: one timer thread for the whole process, fired
/// callbacks on a worker pool or, those that do not block, on that thread
/// (see the `clock` module).
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn after(&self, delay: Duration, f: Box<dyn FnOnce() + Send>) -> Box<dyn Timer> {
        super::clock::after(delay, f)
    }
    fn after_inline(&self, delay: Duration, f: Box<dyn FnOnce() + Send>) -> Box<dyn Timer> {
        super::clock::after_inline(delay, f)
    }
    fn ticker(&self, period: Duration) -> Arc<dyn Ticker> {
        super::clock::ticker(period)
    }
}

// --- Node -------------------------------------------------------------------

/// Node construction options (upstream `NodeOption` functions `With*`).
pub enum NodeOption {
    /// `WithController`.
    Controller(Arc<dyn Controller>),
    /// `WithInstrumenter`.
    Instrumenter(Arc<dyn Instrumenter>),
    /// `WithID`.
    Id(String),
    /// The time source for sessions and the disconnect queue (default: [`SystemClock`]).
    Clock(Arc<dyn Clock>),
    /// The per-connection limits (default: the config's, D-200).
    Limits(Limits),
    /// Where the node records what passes through it, for the debug console
    /// (D-248; default: nowhere).
    DebugTape(Arc<DebugTape>),
}

/// Authentication options (upstream `AuthOption` functions).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthOption {
    /// `WithDisconnectOnFailure` (default `true`).
    DisconnectOnFailure(bool),
}

/// Why a previous session is not restored.
enum Unrestored {
    /// Nothing is cached for it (expired, never cached, or restored already).
    NotFound,
    FetchFailed(String),
    Undecodable,
    InvalidToken,
    Expired,
    Unrecoverable,
    TooManySubscriptions,
    /// Its identifiers were disconnected remotely since (D-084).
    Revoked,
    /// The broker's revocations could not be read (D-084): the session is
    /// authenticated instead.
    RevocationStore(String),
    /// It holds a stream the pub/sub no longer carries (D-178, D-194): an
    /// entry an earlier server wrote.
    RefusedStream(String, &'static str),
    /// Its entry was written again on every attempt to take it.
    KeptChanging,
}

impl Unrestored {
    fn log(&self, s: &Session, prev_sid: &str) {
        let failed = "failed to restore session from cache";
        match self {
            Unrestored::NotFound => log_debug!(s.logger(), "session not found in cache", "old_sid" => prev_sid),
            Unrestored::FetchFailed(e) => {
                log_error!(s.logger(), "failed to fetch session cache", "old_sid" => prev_sid, "error" => e.as_str());
            }
            Unrestored::Undecodable => log_error!(s.logger(), "failed to decode session cache", "old_sid" => prev_sid),
            Unrestored::InvalidToken => log_debug!(s.logger(), "session restore token mismatch", "old_sid" => prev_sid),
            Unrestored::Expired => log_debug!(s.logger(), "session not restored: JWT expired", "old_sid" => prev_sid),
            Unrestored::Unrecoverable => {
                log_error!(s.logger(), failed, "old_sid" => prev_sid, "error" => NOT_RECOVERABLE);
            }
            Unrestored::TooManySubscriptions => {
                log_debug!(s.logger(), "session not restored: subscription limit exceeded", "old_sid" => prev_sid);
            }
            Unrestored::Revoked => {
                log_debug!(s.logger(), "session not restored: disconnected remotely", "old_sid" => prev_sid);
            }
            Unrestored::RevocationStore(e) => {
                log_warn!(s.logger(), "session not restored: failed to read remote disconnects from the broker",
                    "old_sid" => prev_sid, "error" => e.as_str());
            }
            Unrestored::RefusedStream(stream, reason) => {
                log_debug!(s.logger(), "session not restored: a stream is refused", "old_sid" => prev_sid,
                    "stream" => stream.as_str(), "error" => *reason);
            }
            Unrestored::KeptChanging => {
                log_debug!(s.logger(), "session not restored: its cache entry kept changing", "old_sid" => prev_sid);
            }
        }
    }
}

// Process-wide gauges upstream registers alongside the node's (Go runtime stats).
const METRICS_GOROUTINES: &str = "goroutines_num";
const METRICS_MEM_SYS: &str = "mem_sys_bytes";

/// Upstream nodes start without a broker (a nil field) until `SetBroker`; this
/// stands in for it and does nothing.
struct UnsetBroker;

impl Broker for UnsetBroker {
    fn start(&self) -> Result<(), BrokerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), BrokerError> {
        Ok(())
    }
    fn announce(&self) -> String {
        String::new()
    }
    fn handle_broadcast(&self, _msg: &StreamMessage) -> Result<(), BrokerError> {
        Ok(())
    }
    fn handle_command(&self, _msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        Ok(())
    }
    fn subscribe(&self, stream: &str) -> String {
        stream.to_owned()
    }
    fn unsubscribe(&self, stream: &str) -> String {
        stream.to_owned()
    }
    fn history_from(&self, _stream: &str, _epoch: &str, _offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        Ok(Vec::new())
    }
    fn history_since(&self, _stream: &str, _ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        Ok(None)
    }
    fn commit_session(&self, _sid: &str, _session: &dyn Cacheable) -> Result<(), BrokerError> {
        Ok(())
    }
    fn restore_session(&self, _sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        Ok(None)
    }
    fn take_session(&self, _sid: &str, _: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        Ok(None)
    }
    fn touch_session(&self, _sid: &str) -> Result<(), BrokerError> {
        Ok(())
    }
    fn delete_session(&self, _sid: &str) -> Result<(), BrokerError> {
        Ok(())
    }
    fn supports_presence(&self) -> bool {
        false
    }
    fn presence_add(
        &self,
        _stream: &str,
        _sid: &str,
        _pid: &str,
        _info: serde_json::Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        Ok(None)
    }
    fn presence_remove(&self, _stream: &str, _sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        Ok(None)
    }
    fn presence_replace(
        &self,
        _stream: &str,
        _sid: &str,
        _pid: &str,
        _info: serde_json::Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        Ok(None)
    }
    fn presence_info(&self, _stream: &str, _opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        Ok(PresenceInfo::default())
    }
    fn touch_presence(&self, _sid: &str) -> Result<(), BrokerError> {
        Ok(())
    }
    fn peak(&self, _stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        Ok(None)
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

thread_local! {
    /// The socket of the Pusher session whose presence join is being added on
    /// this thread (see [`JoiningPusherSocket`]).
    static JOINING_PUSHER_SOCKET: std::cell::Cell<Option<String>> = const { std::cell::Cell::new(None) };
}

/// While alive, the presence join reported on this thread is broadcast with
/// `exclude_socket` set to the joining Pusher session's id (D-136): a Pusher
/// client learns the members from `subscription_succeeded`, and Pusher sends
/// `member_added` to the other subscribers only. The broker reports a new
/// member through [`Presenter::handle_join`] before `presence_add` returns, on
/// the calling thread (the memory broker, the brokers built on it, and the
/// Redis broker); the exclusion then travels with the broadcast, through
/// pub/sub to every node. Action Cable sessions get their own join, as in
/// AnyCable. A broker that reports a session's join again later, on another
/// thread (the Redis broker adding back presence Redis lost, D-143), keeps the
/// socket it read with [`joining_pusher_socket`] and enters it again around
/// that report.
pub(crate) struct JoiningPusherSocket;

impl JoiningPusherSocket {
    pub(crate) fn enter(sid: String) -> Self {
        JOINING_PUSHER_SOCKET.set(Some(sid));
        Self
    }
}

/// The socket a join reported on this thread now would skip (see
/// [`JoiningPusherSocket`]), left in place.
pub(crate) fn joining_pusher_socket() -> Option<String> {
    let socket = JOINING_PUSHER_SOCKET.take();
    JOINING_PUSHER_SOCKET.set(socket.clone());
    socket
}

impl Drop for JoiningPusherSocket {
    fn drop(&mut self) {
        JOINING_PUSHER_SOCKET.set(None);
    }
}

/// Writes a remote disconnect to the broker, once more at once when that
/// fails; a write that fails twice counts in `failed_revocation_writes_total`
/// (D-215).
fn keep_revocation(
    broker: &dyn Broker,
    metrics: &dyn Instrumenter,
    identifiers: &str,
    at: i64,
) -> Result<(), BrokerError> {
    let record = || broker.record_revocation(identifiers, at);
    record().or_else(|_| record()).inspect_err(|_| metrics.counter_increment(METRICS_FAILED_REVOCATION_WRITES))
}

fn broker_error(e: BrokerError) -> NodeError {
    NodeError(e.message)
}

/// `errorx.Decorate(err, msg)`.
fn decorate(err: &ControllerError, msg: String) -> NodeError {
    NodeError(format!("{msg}, cause: {err}"))
}

fn filtered(identifier: &str) -> String {
    filtered_identifier(identifier).filtered()
}

/// The error of a channel command (`message`, `whisper`, `presence`, `join`,
/// `leave`) on a channel the session is not subscribed to.
fn unknown_subscription(id: &str) -> NodeError {
    NodeError(format!("unknown subscription {}", filtered(id)))
}

/// Whether the session is subscribed to the channel `id`, as a channel
/// command needs ([`unknown_subscription`] otherwise).
fn check_subscribed(s: &Session, id: &str) -> Result<(), NodeError> {
    if s.subscriptions().has_channel(id) { Ok(()) } else { Err(unknown_subscription(id)) }
}

/// Why a per-connection limit refused a client command (D-200).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The command's token bucket was empty.
    RateLimited,
    /// The command's token bucket was empty, and this refusal overran it:
    /// the session is disconnected with `rate_limited`.
    Overrun,
    /// The session holds `max_subscriptions_per_session` subscriptions.
    TooManySubscriptions,
}

impl Refusal {
    pub(crate) const fn text(self) -> &'static str {
        match self {
            Self::RateLimited | Self::Overrun => "rate limited",
            Self::TooManySubscriptions => "too many subscriptions",
        }
    }
}

/// Who asks for a presence change on a subscription.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PresenceBy {
    /// A presence event in one of the application's answers.
    Application,
    /// The application's first join on the subscription: it replaces the
    /// presence the client set there, if any.
    ApplicationFirst,
    /// The client: its `join` and `leave` commands, and the presence its `subscribe` carries.
    Client,
}

/// Whether the session holds the subscription a command's answer is for,
/// once the command is done: the answer's channel state and presence apply
/// only to a held one.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Subscription {
    /// Confirmed, kept, or one whose unsubscribe failed.
    Held,
    /// Rejected, or ended by the command.
    NotHeld,
}

impl Subscription {
    fn held_if(held: bool) -> Self {
        if held { Self::Held } else { Self::NotHeld }
    }
}

/// Marks the subscription `id` of `s` as joined to presence by the
/// application; whether its channel state changed.
fn set_presence_by_application(s: &Session, id: &str) -> bool {
    let mut changed = false;
    s.update_env(&mut |env| {
        if env.get_channel_state_field(id, PRESENCE_SET_BY_APPLICATION_STATE).is_empty() {
            let mark = StringMap::from([(
                PRESENCE_SET_BY_APPLICATION_STATE.to_owned(),
                PRESENCE_SET_BY_APPLICATION.to_owned(),
            )]);
            env.merge_channel_state(id, &mark);
            changed = true;
        }
    });
    changed
}

/// `utils.ToJSON(msg.Data)`.
fn data_json(data: &Option<MessageData>) -> String {
    match data {
        Some(MessageData::Json(v)) => cabby_core::gojson::to_string(v),
        Some(MessageData::Typed(_)) | None => "null".to_owned(),
    }
}

/// Go's `%v` of a message's `Data`.
fn data_text(data: &Option<MessageData>) -> String {
    match data {
        Some(MessageData::Json(v)) => go_value_text(v),
        Some(MessageData::Typed(_)) => "<typed>".to_owned(),
        None => "<nil>".to_owned(),
    }
}

/// Go's `slog.Any("response", res)` for a nil-able result pointer (its
/// `LogValue` reads `nil` for a nil receiver).
fn result_value<T: LogValuer>(res: Option<&T>) -> LogValue {
    res.map_or_else(|| LogValue::String("nil".to_owned()), LogValuer::log_value)
}

/// Upstream logs `&v` of the decoded batch (`*[]*StreamMessage`), which slog
/// prints with `%+v` as element addresses; Cabby lists the messages instead.
fn batch_log_value(batch: &[StreamMessage]) -> LogValue {
    LogValue::List(batch.iter().map(LogValuer::log_value).collect())
}

/// The session's request headers as `logger.FilteredMap` takes them (`None`:
/// a session without headers).
fn sorted_headers(env: &SessionEnv) -> Option<std::collections::BTreeMap<String, String>> {
    env.headers.as_ref().map(|h| h.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
}

/// A `presence` reply (upstream `&common.Reply{Type: PresenceType, Identifier,
/// Message: info}`). A dedicated message rather than a [`Reply`], whose message
/// is a JSON value with sorted keys: the JSON encoder writes the info in Go's
/// struct order (`type`, `total`, `records`), as upstream does.
struct PresenceReply<'a> {
    identifier: &'a str,
    info: &'a PresenceInfo,
}

impl serde::Serialize for PresenceReply<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut st = s.serialize_struct("Reply", 3)?;
        st.serialize_field("type", PRESENCE_TYPE)?;
        if self.identifier.is_empty() {
            st.skip_field("identifier")?;
        } else {
            st.serialize_field("identifier", self.identifier)?;
        }
        st.serialize_field("message", self.info)?;
        st.end()
    }
}

impl EncodedMessage for PresenceReply<'_> {
    fn get_type(&self) -> String {
        PRESENCE_TYPE.to_owned()
    }
}

impl EncodedMessageJson for PresenceReply<'_> {
    fn to_json_value(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("presence reply JSON")
    }

    fn write_json(&self, out: &mut Vec<u8>) {
        cabby_core::gojson::write(out, self);
    }
}

#[derive(Default)]
struct Lifecycle {
    closed: bool,
    /// A drain ([`Node::drain`]) started: Disconnect calls are made at once,
    /// as during the shutdown, rather than queued.
    draining: bool,
}

/// Whether a `presence_remove` error means there was no presence to remove:
/// the broker keeps none (`presence not supported`), or none for the stream or
/// the session (the memory and SQLite brokers' texts).
fn nothing_to_remove(e: &BrokerError) -> bool {
    matches!(
        e.message.as_str(),
        "presence not supported" | "stream not found" | "presence info not found" | "presence record not found"
    )
}

/// How [`Node::drain`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Drained {
    /// Every session it closed was closed and detached within the window.
    Finished,
    /// The window ended with `left` closed sessions not detached yet, and
    /// `detaching` being detached: they are for the shutdown.
    WindowOver { left: usize, detaching: usize },
    /// Its context ended (a second signal, or the shutdown timeout) with
    /// `open` sessions not closed yet, `left` closed and not detached yet,
    /// and `detaching` being detached: they are for the shutdown.
    Cut { open: usize, left: usize, detaching: usize },
}

impl Drained {
    /// The text of the outcome, as the drain logs it when it did not finish.
    pub fn message(&self) -> &'static str {
        match self {
            Drained::Finished => "drain finished",
            Drained::WindowOver { .. } => "drain window over with closed sessions left to detach",
            Drained::Cut { .. } => "drain cut short with sessions left to close or detach",
        }
    }
}

/// The whole application: hub, broker, controller and disconnector (upstream
/// `node.Node`).
pub struct Node {
    id: String,
    /// Upstream `n.log`: the runner's logger with `context=node`.
    log: Logger,
    config: Config,
    metrics: Arc<dyn Instrumenter>,
    /// The counters of every publication and every message delivered.
    publications: CounterHandle,
    broadcast_msg: CounterHandle,
    clock: Arc<dyn Clock>,
    hub: Hub,
    webhooks: OnceLock<Arc<crate::pusher::webhooks::Hooks>>,
    /// The debug console's events; `None` unless the console is on (D-248).
    debug_tape: Option<Arc<DebugTape>>,
    /// Set once at startup and read for every publication and command, like
    /// the controller.
    broker: ArcSwap<Arc<dyn Broker>>,
    /// The pub/sub subscriber, asked which streams it cannot carry (D-178).
    /// Set only for the pub/sub that refuses streams (Redis, NATS).
    subscriber: OnceLock<Arc<dyn PubSubSubscriber>>,
    controller: ArcSwap<Arc<dyn Controller>>,
    /// A no-op one until [`Node::set_disconnector`].
    disconnector: ArcSwap<Arc<dyn Disconnector>>,
    lifecycle: Mutex<Lifecycle>,
    lifecycle_changed: Condvar,
    /// The drain's disconnects still in progress when it ends; the shutdown
    /// waits for them.
    draining: InFlight,
    /// Sessions the drain closed but had no time to detach, for the shutdown.
    drain_left: Mutex<Vec<Arc<Session>>>,
    /// `$pusher` is routed to the Pusher controller: subscriptions to it are
    /// refused for sessions outside the Pusher endpoint.
    pusher_channel_reserved: AtomicBool,
    /// Pusher sessions get the last event of cache channels (D-252).
    pusher_cache_channels: AtomicBool,
    /// Pub/sub subscriptions not active yet (D-105).
    activations: Arc<Activations>,
    /// Identifiers disconnected remotely: their earlier sessions are not
    /// restored or written to the cache (D-084).
    revocations: Revocations,
    revocation_writes: InFlight,
    /// The numbered presence announcements delivered to the node's sessions
    /// (D-143): a copy or an older one of the same member is dropped.
    delivered_presence: DeliveredPresence,
    /// How long cache entries live (milliseconds; see [`Node::set_sessions_ttl`]).
    sessions_ttl_ms: AtomicU64,
    /// Session cache touches waiting for the sender thread.
    touches: Touches,
    /// The limits of each client connection (D-200).
    limits: Limits,
    /// The settings its sessions share.
    session_settings: SettingsCache,
    /// Itself, as its sessions, its broker and its pub/sub subscriber hold it.
    weak: Arc<WeakNode>,
}

/// What a session that may write its cache entry was authenticated with
/// ([`Node::cache_write`]).
struct CacheWrite {
    identifiers: String,
    authenticated_at: Option<i64>,
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node").field("id", &self.id).finish_non_exhaustive()
    }
}

impl Node {
    /// Upstream `NewNode(config, opts...)`: builds the hub and registers metrics.
    pub fn new(config: Config, opts: Vec<NodeOption>) -> Arc<Node> {
        let mut id = String::new();
        let mut controller: Arc<dyn Controller> = Arc::new(NullController);
        let mut metrics: Option<Arc<dyn Instrumenter>> = None;
        let mut clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let mut limits = Limits::from_config(&config);
        let mut debug_tape = None;
        for opt in opts {
            match opt {
                NodeOption::Controller(c) => controller = c,
                NodeOption::Instrumenter(i) => metrics = Some(i),
                NodeOption::Id(v) => id = v,
                NodeOption::Clock(c) => clock = c,
                NodeOption::Limits(l) => limits = l,
                NodeOption::DebugTape(tape) => debug_tape = Some(tape),
            }
        }

        let log = Logger::default().with("context", "node");
        let hub = Hub::with_logger(config.hub_gopool_size.max(0) as usize, &log);
        if let Some(tape) = debug_tape.clone() {
            hub.observe_subscriptions(move |stream, id, change| tape.subscription(stream, id, change));
        }
        let touches_log = log.clone();

        if let Some(metrics) = &metrics {
            Self::register_metrics(metrics);
        }
        let metrics = metrics.unwrap_or_else(|| Arc::new(NoopMetrics));
        Arc::new_cyclic(|me| Node {
            id,
            log,
            config,
            publications: CounterHandle::new(&metrics, METRICS_PUBLICATIONS),
            broadcast_msg: CounterHandle::new(&metrics, METRICS_BROADCAST_MSG),
            metrics,
            clock,
            hub,
            webhooks: OnceLock::new(),
            debug_tape,
            broker: ArcSwap::from_pointee(Arc::new(UnsetBroker)),
            subscriber: OnceLock::new(),
            controller: ArcSwap::from_pointee(controller),
            disconnector: ArcSwap::from_pointee(Arc::new(NoopDisconnectQueue)),
            lifecycle: Mutex::new(Lifecycle::default()),
            lifecycle_changed: Condvar::new(),
            draining: InFlight::default(),
            drain_left: Mutex::default(),
            pusher_channel_reserved: AtomicBool::new(false),
            pusher_cache_channels: AtomicBool::new(false),
            activations: Arc::new(Activations::new()),
            revocations: Revocations::new(),
            revocation_writes: InFlight::default(),
            delivered_presence: DeliveredPresence::default(),
            sessions_ttl_ms: AtomicU64::new(
                u64::try_from(cabby_core::broker::Config::new().sessions_ttl).unwrap_or(0).saturating_mul(1000),
            ),
            touches: Touches::new(touches_log),
            limits,
            session_settings: SettingsCache::default(),
            weak: Arc::new(WeakNode(me.clone())),
        })
    }

    /// Starts the hub and the stats collector (upstream `Start`).
    pub fn start(self: &Arc<Self>) -> Result<(), NodeError> {
        let node = self.clone();
        std::thread::Builder::new()
            .name("cabby-hub".into())
            .spawn(move || node.hub.run())
            .map_err(|e| NodeError(e.to_string()))?;

        if self.config.stats_refresh_interval > 0 {
            let node = Arc::downgrade(self);
            let interval = Duration::from_secs(self.config.stats_refresh_interval as u64);
            std::thread::Builder::new()
                .name("cabby-node-stats".into())
                .spawn(move || Self::collect_stats(&node, interval))
                .map_err(|e| NodeError(e.to_string()))?;
        }

        Ok(())
    }

    /// Refreshes the gauges every `interval` until shutdown (upstream unexported
    /// `collectStats`).
    fn collect_stats(node: &Weak<Node>, interval: Duration) {
        loop {
            let Some(n) = node.upgrade() else { return };
            let deadline = Instant::now() + interval;
            {
                let mut life = lock(&n.lifecycle);
                loop {
                    if life.closed {
                        return;
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        break;
                    }
                    life = n
                        .lifecycle_changed
                        .wait_timeout(life, deadline - now)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0;
                }
            }
            n.collect_stats_once();
        }
    }

    fn collect_stats_once(&self) {
        let (threads, memory) = process_stats();
        self.metrics.gauge_set(METRICS_GOROUTINES, threads);
        self.metrics.gauge_set(METRICS_MEM_SYS, memory);
        self.metrics.gauge_set(METRICS_CLIENTS_NUM, self.hub.size() as u64);
        self.metrics.gauge_set(METRICS_UNIQ_CLIENTS_NUM, self.hub.uniq_size() as u64);
        self.metrics.gauge_set(METRICS_STREAMS_NUM, self.hub.streams_size() as u64);
        self.metrics.gauge_set(METRICS_DISCONNECT_QUEUE, self.disconnector.load().size() as u64);
    }

    fn register_metrics(m: &Arc<dyn Instrumenter>) {
        m.register_gauge(METRICS_GOROUTINES, "The number of Go routines");
        m.register_gauge(METRICS_MEM_SYS, "The total bytes of memory obtained from the OS");

        m.register_gauge(METRICS_CLIENTS_NUM, "The number of active clients");
        m.register_gauge(
            METRICS_UNIQ_CLIENTS_NUM,
            "The number of unique clients (with respect to connection identifiers)",
        );
        m.register_gauge(METRICS_STREAMS_NUM, "The number of active broadcasting streams");
        m.register_gauge(METRICS_DISCONNECT_QUEUE, "The size of delayed disconnect");

        m.register_counter(METRICS_FAILED_AUTHS, "The total number of failed authentication attempts");
        m.register_counter(
            METRICS_REJECTED_CLIENTS,
            "The total number of client connections refused before a session started",
        );
        m.register_labeled_counter(
            METRICS_DISCONNECTS,
            "The total number of client connections the server refused or closed, by reason",
            "reason",
            DisconnectReason::LABELS,
        );
        m.register_counter(METRICS_RECEIVED_MSG, "The total number of received messages from clients");
        m.register_counter(METRICS_DISCONNECTED_SLOW_CLIENTS, "The total number of disconnected slow clients");
        m.register_counter(
            METRICS_DISCONNECT_DISCARDED,
            "The total number of Disconnect calls discarded because the disconnect queue was full",
        );
        m.register_counter(
            METRICS_FAILED_COMMAND_RECEIVED,
            "The total number of unrecognized messages received from clients",
        );
        m.register_counter(METRICS_PUBLICATIONS, "The total number of publications received (from the application)");
        m.register_counter(
            METRICS_BROADCAST_MSG,
            "The total number of messages received through PubSub (for broadcast)",
        );
        m.register_counter(METRICS_REMOTE_COMMANDS, "The total number of remote commands received through PubSub");
        m.register_counter(
            METRICS_UNKNOWN_BROADCAST,
            "The total number of unrecognized publications received from the application",
        );

        m.register_counter(METRICS_SENT_MSG, "The total number of messages sent to clients");
        m.register_counter(METRICS_FAILED_SENT, "The total number of messages failed to send to clients");
        m.register_counter(
            METRICS_WRITE_TIMEOUT,
            "The total number of messages failed to send to clients due to write timeouts",
        );

        m.register_counter(METRICS_DATA_SENT, "The total amount of bytes sent to clients");
        m.register_counter(METRICS_DATA_RECEIVED, "The total amount of bytes received from clients");

        m.register_counter(METRICS_HISTORY_REQUESTS, "The total number of history requests from clients");
        m.register_counter(
            METRICS_HISTORY_REJECTED,
            "The total number of history requests rejected because the history could not be read",
        );
        m.register_counter(METRICS_HISTORY_MSG, "The total number of messages sent to clients from history");
        m.register_counter(METRICS_RESTORED_SESSIONS, "The total number of sessions restored from the cache");
        m.register_counter(
            METRICS_FAILED_RESTORES,
            "The total number of session restores requested by clients that did not restore the session",
        );
        m.register_counter(
            METRICS_FAILED_RESTORES_REVOCATION_STORE,
            "The total number of session restores refused because the broker could not tell the remote disconnects",
        );
        m.register_counter(
            METRICS_FAILED_REVOCATION_WRITES,
            "The total number of writes of a remote disconnect to the broker that failed, each after one more \
             attempt: the HTTP broadcast endpoint's or the API's, or the server's own, as it handles the command \
             and again after a cache write that raced with it",
        );
    }

    /// Reproduce a drain that closed a session before running out of time
    /// to detach it. The hub can already have removed it by shutdown.
    #[cfg(test)]
    pub(crate) fn leave_for_shutdown(&self, session: Arc<Session>) {
        assert!(session.close_for_restart());
        self.hub.remove_session(&session);
        lock(&self.drain_left).push(session);
    }

    /// Disconnects active sessions, then stops the hub, the disconnector and the
    /// controller (upstream `Shutdown(ctx)`); fails when called twice.
    pub fn shutdown(&self, ctx: &Context) -> Result<(), NodeError> {
        {
            let mut life = lock(&self.lifecycle);
            if life.closed {
                return Err(NodeError("already shut down".into()));
            }
            life.closed = true;
        }
        self.lifecycle_changed.notify_all();

        let left = std::mem::take(&mut *lock(&self.drain_left));
        let active = self.hub.size();
        if active > 0 || !left.is_empty() {
            log_info!(self.log, "closing active connections", "num" => active + left.len());
            self.disconnect_all(ctx, left);
        }
        self.touches.shutdown();
        self.hub.shutdown();

        if let Err(e) = self.disconnector().shutdown(ctx) {
            log_warn!(self.log, "failed to shutdown disconnector gracefully", "error" => e.0);
        }
        // After the queue, which holds the oldest sessions.
        if !self.draining.wait(ctx) {
            log_warn!(self.log, "terminated while finishing the drain's disconnects");
        }

        if !self.revocation_writes.wait(ctx) {
            log_warn!(self.log, "terminated while recording remote disconnects");
        }

        if let Err(e) = self.controller().shutdown() {
            log_warn!(self.log, "failed to shutdown controller gracefully", "error" => e.to_string());
        }

        Ok(())
    }

    /// Sends every connected session a `server_restart` disconnect, in parallel
    /// on a pool of `shutdown_disconnect_pool_size` workers, until all are done or
    /// `ctx` ends, and at most 30 s when it has no deadline (upstream
    /// unexported `disconnectAll`).
    fn disconnect_all(&self, ctx: &Context, left: Vec<Arc<Session>>) {
        if context_done(ctx) {
            return;
        }
        let closing = InFlight::default();
        // Counted before any is scheduled, so the wait below covers them all.
        // The open sessions first, then the drain's sessions left, which are
        // closed already: they are detached.
        let sessions: Vec<_> = (self.hub.sessions().into_iter().map(|s| (s, false)))
            .chain(left.into_iter().map(|s| (s, true)))
            .map(|(s, closed)| (s, closed, closing.enter()))
            .collect();
        let pool = GoPool::new("disconnect", self.config.shutdown_disconnect_pool_size.max(1) as usize);

        // Scheduled from a separate thread so a saturated pool never blocks the wait.
        {
            let ctx = ctx.clone();
            std::thread::spawn(move || {
                for (s, closed, entered) in sessions {
                    let ctx = ctx.clone();
                    pool.schedule(Box::new(move || {
                        let _entered = entered;
                        if context_done(&ctx) {
                            return;
                        }
                        if closed {
                            s.detach_from_node();
                        } else {
                            restart(&s);
                        }
                    }));
                }
            });
        }

        if closing.wait(ctx) {
            log_info!(self.log, "all active connections closed");
        } else {
            log_warn!(self.log, "terminated while disconnecting active sessions", "num" => self.hub.size());
        }
    }

    /// Closes every connected session with a `server_restart` disconnect,
    /// each at a uniformly random time within `window` from now (so in random
    /// order), and detaches the closed sessions from the node on at most
    /// `shutdown_disconnect_pool_size` threads at a time; returns when the
    /// window ends or once every one of them is closed and detached,
    /// whichever is first, or when `ctx` ends. A session closes on schedule whatever the
    /// detaching takes (its Disconnect call, which may wait on the network),
    /// as a slow client does. From the start of the drain, every Disconnect
    /// call on the node is made at once, as during the shutdown, rather than
    /// through the rate-limited queue: the window spreads them. Sessions that
    /// connect meanwhile, those not detached in time and those left when `ctx`
    /// ends are for [`Node::shutdown`], which also waits for the drain's
    /// detaching still in progress. Returns how the drain ended, which it
    /// logs when it did not finish.
    pub async fn drain(&self, window: Duration, ctx: &Context) -> Drained {
        let start = tokio::time::Instant::now();
        let end = start + window;
        let mut schedule: Vec<_> =
            self.hub.sessions().iter().map(|s| (random_below(window), Arc::downgrade(s))).collect();
        if schedule.is_empty() {
            return Drained::Finished;
        }
        schedule.sort_unstable_by_key(|(at, _)| *at);
        lock(&self.lifecycle).draining = true;
        log_info!(self.log, "draining active connections",
            "num" => schedule.len(), "window" => cabby_core::utils::go_duration(window));

        let (closed, mut to_detach) = tokio::sync::mpsc::unbounded_channel::<Arc<Session>>();
        // The sessions it did not reach before `ctx` ended.
        let close = async move {
            let total = schedule.len();
            for (i, (at, s)) in schedule.into_iter().enumerate() {
                if ctx.until_done(tokio::time::sleep_until(start + at)).await.is_none() {
                    return total - i;
                }
                if let Some(s) = s.upgrade().filter(|s| s.close_for_restart()) {
                    let _ = closed.send(s);
                }
            }
            0
        };
        let workers = u32::try_from(self.config.shutdown_disconnect_pool_size).unwrap_or(0).max(1);
        let pool = Arc::new(tokio::sync::Semaphore::new(workers as usize));
        let detach = async {
            while let Some(s) = to_detach.recv().await {
                let worker = ctx.until_done(tokio::time::timeout_at(end, pool.clone().acquire_owned())).await;
                let Some(Ok(Ok(worker))) = worker else {
                    lock(&self.drain_left).push(s);
                    return;
                };
                let call = self.draining.enter();
                drop(tokio::task::spawn_blocking(move || {
                    let _done = (worker, call);
                    s.detach_from_node();
                }));
            }
        };
        let (open, ()) = tokio::join!(close, detach);
        let left = {
            let mut left = lock(&self.drain_left);
            while let Ok(s) = to_detach.try_recv() {
                left.push(s);
            }
            left.len()
        };

        let acquired = ctx.until_done(tokio::time::timeout_at(end, pool.acquire_many(workers))).await;
        let cut = acquired.is_none();
        // The permits taken go back before the count of the detaching in progress.
        drop(acquired);
        let detaching = workers as usize - pool.available_permits();
        // Nothing left is finished, also when `ctx` ended in the same poll.
        let drained = if open == 0 && left == 0 && detaching == 0 {
            Drained::Finished
        } else if cut || open > 0 {
            Drained::Cut { open, left, detaching }
        } else {
            Drained::WindowOver { left, detaching }
        };
        match drained {
            Drained::Finished => {}
            Drained::WindowOver { left, detaching } => {
                log_warn!(self.log, drained.message(), "num" => left, "detaching" => detaching);
            }
            Drained::Cut { open, left, detaching } => {
                log_warn!(self.log, drained.message(), "open" => open, "num" => left, "detaching" => detaching);
            }
        }
        drained
    }

    /// The node's logger (upstream unexported field `log`).
    pub fn logger(&self) -> Logger {
        self.log.clone()
    }

    pub fn id(&self) -> String {
        self.id.clone()
    }

    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    pub(crate) fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone()
    }

    pub(super) fn session_settings(&self) -> &SettingsCache {
        &self.session_settings
    }

    fn controller(&self) -> Arc<dyn Controller> {
        Arc::clone(&self.controller.load())
    }

    pub fn set_disconnector(&self, d: Arc<dyn Disconnector>) {
        self.disconnector.store(Arc::new(d));
    }

    pub fn set_broker(&self, b: Arc<dyn Broker>) {
        self.broker.store(Arc::new(b));
    }

    /// The pub/sub subscriber whose refused streams reject subscriptions
    /// (D-178); set once, for a pub/sub that refuses streams.
    pub fn set_subscriber(&self, s: Arc<dyn PubSubSubscriber>) {
        let _ = self.subscriber.set(s);
    }

    /// Replaces the controller (upstream tests assign the unexported `controller` field).
    pub fn set_controller(&self, c: Arc<dyn Controller>) {
        self.controller.store(Arc::new(c));
    }

    pub fn instrumenter(&self) -> Arc<dyn Instrumenter> {
        self.metrics.clone()
    }

    /// The node's broker (upstream unexported field `broker`).
    pub fn broker(&self) -> Arc<dyn Broker> {
        Arc::clone(&self.broker.load())
    }

    /// Where the node records events for the debug console, when it is on.
    pub(crate) fn debug_tape(&self) -> Option<&Arc<DebugTape>> {
        self.debug_tape.as_ref()
    }

    /// The error of a failed call to the application, which the debug
    /// console shows.
    fn call_failed(&self, s: &Session, call: &str, err: &ControllerError, msg: String) -> NodeError {
        let err = decorate(err, msg);
        if let Some(tape) = &self.debug_tape {
            tape.session(s, Kind::Error, call, &err.0);
        }
        err
    }

    pub(crate) fn set_webhooks(&self, hooks: Arc<crate::pusher::webhooks::Hooks>) {
        assert!(self.webhooks.set(hooks).is_ok(), "webhooks already installed");
    }

    /// The Pusher webhooks, when they are delivered.
    pub(crate) fn webhooks(&self) -> Option<&Arc<crate::pusher::webhooks::Hooks>> {
        self.webhooks.get()
    }

    /// The node's hub (upstream unexported field `hub`).
    pub fn hub(&self) -> &Hub {
        &self.hub
    }

    /// The node's disconnector (upstream unexported field `disconnector`); a
    /// no-op one until [`Node::set_disconnector`].
    pub fn disconnector(&self) -> Arc<dyn Disconnector> {
        Arc::clone(&self.disconnector.load())
    }

    pub fn is_shutting_down(&self) -> bool {
        lock(&self.lifecycle).closed
    }

    /// [`Node::handle_broadcast`] of the JSON of `msg`, without writing and
    /// parsing it: a message with a stream is what that JSON decodes to; one
    /// without goes the JSON way (it is not a stream message).
    pub fn handle_stream_message(&self, mut msg: StreamMessage) -> Result<(), NodeError> {
        msg.strip_restore_token();
        if msg.stream.is_empty() {
            return self.handle_broadcast(&cabby_core::gojson::to_vec(&msg));
        }
        self.publish_broadcast(PubSubMessage::Stream(msg))
    }

    /// Parses an application broadcast and passes it to the broker (upstream
    /// `HandleBroadcast`). Unparseable payloads are counted and ignored.
    pub fn handle_broadcast(&self, raw: &[u8]) -> Result<(), NodeError> {
        self.parse_broadcast(raw).map_or(Ok(()), |msg| self.publish_broadcast(msg))
    }

    /// [`Node::handle_broadcast`] for an endpoint that answers its caller
    /// (the HTTP broadcast endpoint, the API): a remote disconnect is kept by
    /// the broker ([`Broker::record_revocation`]) before it is delivered, so
    /// that a success answer means the sessions it ends are not restored
    /// after a restart either (D-084). When the broker cannot keep it, it is
    /// delivered all the same (the sessions are disconnected now, and every
    /// server records it and writes it again), and the caller is told
    /// ([`Undelivered::NotKept`], answered 503): it is not kept across
    /// restarts. The failure is logged here, once, also when the delivery
    /// fails (answered 501).
    ///
    /// A Pusher user's connections to this node are closed before all that,
    /// on this thread, whether pub/sub carries the command or not: they get no
    /// event sent once this returns. The command tells the nodes when it was
    /// asked for (D-251).
    pub fn handle_acknowledged_broadcast(&self, raw: &[u8]) -> Result<(), Undelivered> {
        let Some(mut msg) = self.parse_broadcast(raw) else { return Ok(()) };
        let not_kept = match &mut msg {
            PubSubMessage::RemoteCommand(c) if c.command == "disconnect" => {
                c.to_remote_disconnect_message().ok().filter(|d| !d.identifier.is_empty()).and_then(|d| {
                    let at = self.clock.unix_micros();
                    if users::is_signed_in(&d.identifier) {
                        c.payload = users::dated(&d, at);
                        self.revocations.revoke(&d.identifier, at, d.reconnect, self.clock.now(), self.sessions_ttl());
                        self.hub.remote_disconnect_now(&d);
                    }
                    keep_revocation(&*self.broker(), &*self.metrics, &d.identifier, at).err()
                })
            }
            _ => None,
        };
        if let Some(e) = &not_kept {
            log_error!(self.log, "failed to keep a remote disconnect", "error" => e.message.as_str());
        }
        self.publish_broadcast(msg).map_err(|e| Undelivered::Failed(e.0))?;
        not_kept.map_or(Ok(()), |e| {
            Err(Undelivered::NotKept(format!("failed to keep a remote disconnect, cause: {}", e.message)))
        })
    }

    fn unknown_broadcast(&self, raw: &[u8], error: &dyn std::fmt::Display) {
        self.metrics.counter_increment(METRICS_UNKNOWN_BROADCAST);
        // A malformed message cannot be normalized before logging.
        if raw.windows(2).any(|v| v == b"--") {
            log_warn!(self.log, "failed to parse pubsub message");
        } else {
            log_warn!(self.log, "failed to parse pubsub message",
                "data" => compact_value_bytes(raw).log_value(), "error" => error.to_string());
        }
    }

    /// Parse and normalize application broadcasts before publishing them.
    fn parse_broadcast(&self, raw: &[u8]) -> Option<PubSubMessage> {
        let mut msg = match pub_sub_message_from_json(raw) {
            Ok(msg) => msg,
            Err(e) => {
                self.unknown_broadcast(raw, &e);
                return None;
            }
        };
        if let PubSubMessage::RemoteCommand(cmd) = &mut msg
            && cmd.normalize_whisper().is_err()
        {
            self.metrics.counter_increment(METRICS_UNKNOWN_BROADCAST);
            return None;
        }
        Some(msg)
    }

    /// Passes a parsed application broadcast to the broker.
    fn publish_broadcast(&self, msg: PubSubMessage) -> Result<(), NodeError> {
        self.publications.inc();

        let broker = self.broker.load();
        match msg {
            PubSubMessage::Stream(mut m) => {
                users::keep_no_history(&mut m);
                log_debug!(self.log, "handle broadcast message", "payload" => m.log_value());
                broker.handle_broadcast(&m).map_err(broker_error)
            }
            PubSubMessage::Batch(mut batch) => {
                batch.iter_mut().for_each(users::keep_no_history);
                log_debug!(self.log, "handle batch-broadcast message", "payload" => batch_log_value(&batch));
                for el in &batch {
                    if let Err(e) = broker.handle_broadcast(el) {
                        return Err(NodeError(format!("failed to broadcast batch, cause: {}", e.message)));
                    }
                }
                Ok(())
            }
            PubSubMessage::RemoteCommand(c) => {
                log_debug!(self.log, "handle remote command", "command" => c.log_value());
                broker.handle_command(&c).map_err(broker_error)
            }
        }
    }

    /// Parses a pub/sub message and delivers it locally, bypassing the broker
    /// (upstream `HandlePubSub`).
    pub fn handle_pub_sub(&self, raw: &[u8]) {
        match pub_sub_message_from_json(raw) {
            Err(e) => {
                self.unknown_broadcast(raw, &e);
            }
            Ok(PubSubMessage::Stream(m)) => self.broadcast(&m),
            Ok(PubSubMessage::Batch(batch)) => batch.iter().for_each(|m| self.broadcast(m)),
            Ok(PubSubMessage::RemoteCommand(c)) => self.execute_remote_command(&c),
        }
    }

    /// How long the broker keeps session cache entries (its `sessions_ttl`;
    /// default: the broker default, 5 minutes). A remote disconnect makes the
    /// sessions cached before it unusable for this long (D-084).
    pub fn set_sessions_ttl(&self, ttl: Duration) {
        self.sessions_ttl_ms.store(u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    fn sessions_ttl(&self) -> Duration {
        Duration::from_millis(self.sessions_ttl_ms.load(Ordering::Relaxed))
    }

    pub fn lookup_session(&self, identifiers: &str) -> Option<Arc<Session>> {
        self.hub.find_by_identifier(identifiers)
    }

    /// Runs `write` (a commit or touch of the session's cache entry) only for
    /// sessions that the application authenticated, or that were restored
    /// (D-083; AnyCable 1.6.23 does not write a failure result either). A
    /// session authenticated before a remote disconnect of its identifiers
    /// leaves its entry as it is (D-084).
    pub(super) fn write_session_cache(&self, s: &Session, write: impl FnOnce()) {
        self.write_cache_as(self.cache_write(s), write);
    }

    /// Runs `write` for an entry of `cache`'s identifiers, when it may be
    /// written ([`Node::writable`]).
    fn write_cache_as(&self, cache: Option<CacheWrite>, write: impl FnOnce()) {
        let Some(cache) = cache else { return };
        write();
        self.cache_written(&cache);
    }

    /// What `s` was authenticated with, when it may write its cache entry
    /// (see [`Node::write_session_cache`]).
    fn cache_write(&self, s: &Session) -> Option<CacheWrite> {
        if !s.is_resumeable() || !s.is_authenticated() {
            return None;
        }
        self.writable(CacheWrite { identifiers: s.get_identifiers(), authenticated_at: s.authenticated_at() })
    }

    /// `cache`, unless its identifiers were disconnected remotely since it
    /// was authenticated (D-084).
    fn writable(&self, cache: CacheWrite) -> Option<CacheWrite> {
        (!self.revocations.refuses(&cache.identifiers, cache.authenticated_at, self.clock.now())).then_some(cache)
    }

    /// After a cache write: a remote disconnect recorded meanwhile outlives
    /// the entry just written, in the node's record and the broker's.
    fn cache_written(&self, cache: &CacheWrite) {
        let extended =
            self.revocations.extend(&cache.identifiers, cache.authenticated_at, self.clock.now(), self.sessions_ttl());
        if let Some(at) = extended {
            self.record_revocation_later(&cache.identifiers, at);
        }
    }

    /// Queues the cache touch of `s` (its keepalive timer): the node's sender
    /// thread sends it, so the timer never waits for the broker (see
    /// [`super::touches`]).
    pub(super) fn queue_session_touch(self: &Arc<Self>, s: &Arc<Session>) {
        self.touches.push(self, Arc::clone(s));
    }

    /// Touches the cache entries of those of `sessions` that are still open
    /// and may write theirs ([`Node::write_session_cache`]), in one broker
    /// call (the sender thread's batch), and returns what the broker
    /// answered. A session that closed since its touch was queued is
    /// skipped: its disconnect writes the entry itself, as a keepalive timer
    /// does nothing for a closed session.
    pub(super) fn touch_sessions(self: Arc<Self>, sessions: &[Arc<Session>]) -> Result<(), TouchFailures> {
        let (sids, caches): (Vec<String>, Vec<CacheWrite>) = sessions
            .iter()
            .filter(|s| !s.is_closed())
            .filter_map(|s| self.cache_write(s).map(|cache| (s.get_id(), cache)))
            .unzip();
        if sids.is_empty() {
            return Ok(());
        }
        // A broker may still be waiting for a reply after shutdown.
        let (node, broker) = (Arc::downgrade(&self), self.broker());
        drop(self);
        let touched = broker.touch_sessions(&sids);
        let Some(node) = node.upgrade() else { return touched.map(drop) };
        caches.iter().for_each(|cache| node.cache_written(cache));
        let moved = match &touched {
            Ok(ids) => ids,
            Err(e) => &e.moved,
        };
        if !moved.is_empty() {
            let moved: std::collections::HashSet<_> = moved.iter().collect();
            for s in sessions {
                if moved.contains(&s.get_id()) && s.mark_moved() {
                    let s = Arc::clone(s);
                    super::tasks::execute(Box::new(move || s.disconnect_moved()));
                }
            }
        }
        touched.map(drop)
    }

    /// Writes the session's cache entry, unless its disconnect has written
    /// it already ([`Session::cache_entry`]).
    fn commit_session(&self, s: &Arc<Session>) {
        let entry = s.cache_entry();
        if *entry == EntryState::Held && self.write_entry(s) {
            drop(entry);
            s.disconnect_moved();
        }
    }

    /// The caller serializes writes with the cache entry lock. Return true
    /// only for the first moved reply, so we disconnect after releasing it.
    fn write_entry(&self, s: &Session) -> bool {
        let mut moved = false;
        self.write_session_cache(s, || {
            if let Err(e) = self.broker().commit_session(&s.get_id(), s) {
                if e.is_session_moved() {
                    moved = s.mark_moved();
                } else {
                    log_error!(s.logger(),"failed to persist session in cache","error"=>e.message);
                }
            }
        });
        moved
    }

    /// Restores the session from the broker cache or calls the controller; on
    /// success registers the session with the hub (upstream `Authenticate`).
    /// `Ok(None)` is Go's `(nil, nil)` (e.g. the session closed meanwhile).
    pub fn authenticate(&self, s: &Arc<Session>, opts: &[AuthOption]) -> Result<Option<ConnectResult>, NodeError> {
        let disconnect_on_failure = opts.iter().fold(true, |_, o| match o {
            AuthOption::DisconnectOnFailure(v) => *v,
        });

        if s.is_resumeable() {
            if self.try_restore_session(s) {
                return Ok(Some(ConnectResult { status: Status::Success, ..Default::default() }));
            }
            if s.is_closed() {
                return Ok(None);
            }
        }

        // A session counts as authenticated when its authentication started
        // (D-084: a remote disconnect meanwhile makes it an earlier session,
        // D-213: and closes it once authenticated).
        let (started, revocations_seen) = (self.clock.unix_micros(), self.revocations.mark());
        let env = s.get_env();
        let Outcome { result, error } =
            s.with_close_context(|| self.controller().authenticate(&s.get_id(), Some(&env)));

        if s.is_closed() {
            log_debug!(s.logger(), "skip authenticate result: closed");
            return Ok(None);
        }

        if result.is_none() && error.is_none() {
            return Ok(None);
        }

        log_debug!(s.logger(), "controller authenticate",
            "response" => result_value(result.as_ref()), "err" => error_value(error.as_ref()));

        if let Some(err) = error {
            if disconnect_on_failure {
                s.disconnect_for(DisconnectReason::AuthFailed, "Auth Error", CLOSE_INTERNAL_SERVER_ERR);
            }
            return Err(self.call_failed(s, "authenticate", &err, "failed to authenticate".into()));
        }
        let Some(res) = result else { return Ok(None) };

        let authenticated = res.status == Status::Success;
        let disconnect_after = !authenticated && disconnect_on_failure;
        if !authenticated {
            if res.status == Status::Failure {
                self.metrics.counter_increment(METRICS_FAILED_AUTHS);
                if let Some(tape) = &self.debug_tape {
                    tape.session(s, Kind::Error, "authenticate", "Connection rejected");
                }
            }
            if disconnect_after {
                // Before the reply's transmissions, whose writes may fail too.
                s.note_disconnect_reason(DisconnectReason::AuthFailed);
            }
        }

        let signed;
        let transmissions = if authenticated && s.is_resumeable() {
            signed = res.transmissions.iter().map(|msg| s.sign_welcome(msg)).collect::<Vec<_>>();
            &signed
        } else {
            &res.transmissions
        };
        self.handle_call_reply(s, res.cstate.as_ref(), &res.broadcasts, transmissions);
        // A session the application did not authenticate has no Disconnect
        // interest (in the `auto` mode), as in AnyCable 1.6.23.
        self.mark_disconnectable(s, if authenticated { res.disconnect_interest } else { -1 });
        // Registered with the hub once it has its welcome and its Disconnect
        // interest: a remote disconnect the hub carries out follows the
        // welcome and makes the Disconnect call. One that arrives before
        // the hub has it is told by the revocations, read after the
        // registration: the hub's state lock orders the two, as
        // `Node::remote_disconnect` records the revocation before the hub
        // reads that state, so one of them sees the other.
        let revoked = authenticated
            .then(|| {
                self.authenticated_since(s, &res.identifier, started, res.expires_at);
                self.revocations.revoked_since(&res.identifier, revocations_seen, self.clock.now())
            })
            .flatten();
        // A session closed by a remote disconnect writes no entry (D-084):
        // stated here, though the cache write's own check refuses it too.
        if revoked.is_none() {
            self.commit_session(s);
        }

        if disconnect_after {
            s.disconnect("Auth Failed", CLOSE_NORMAL_CLOSURE);
        } else if let Some(reconnect) = revoked {
            log_debug!(s.logger(), "disconnected remotely while authenticating");
            s.disconnect_with_message(
                &DisconnectMessage::new(REMOTE_DISCONNECT_REASON, reconnect),
                REMOTE_DISCONNECT_REASON,
            );
        }

        Ok(Some(res))
    }

    /// Marks the session authenticated and registers it with the hub unless it
    /// is already closed (upstream `Authenticated`).
    pub fn authenticated(&self, s: &Arc<Session>, identifiers: &str) {
        s.set_revocations_seen(self.revocations.mark());
        self.authenticated_since(s, identifiers, self.clock.unix_micros(), None);
    }

    fn authenticated_since(&self, s: &Arc<Session>, identifiers: &str, at: i64, expires_at: Option<i64>) {
        let _reg = s.registration();
        if s.is_closed() {
            return;
        }
        s.set_identifiers(identifiers);
        s.mark_authenticated(Some(at), expires_at);
        if !s.is_inactive() {
            self.hub.add_session(s.clone());
            if let Some(tape) = &self.debug_tape {
                tape.session(s, Kind::Connect, "", "Client connected");
            }
        }
        s.set_connected(true);
    }

    /// Restores the session from the cache when the client gives a previous
    /// session ID, and counts the outcome (D-145): restored, or not restored
    /// (the client is then authenticated as a new one; a client that leaves
    /// meanwhile is not counted).
    pub fn try_restore_session(&self, s: &Arc<Session>) -> bool {
        let prev_sid = s.prev_sid();
        if prev_sid.is_empty() {
            return false;
        }
        let credentials = prev_sid.rsplit_once("--").filter(|(id, token)| {
            !token.is_empty()
                && !id.is_empty()
                && id.len() <= 128
                && !id.contains("--")
                && !id.chars().any(|c| c.is_control() || c.is_whitespace() || matches!(c, '*' | '>'))
        });
        let restored = if let Some((id, token)) = credentials {
            self.restore_from_cache(s, id, token)
        } else {
            log_debug!(s.logger(), "invalid session restore credentials");
            false
        };
        if restored {
            self.metrics.counter_increment(METRICS_RESTORED_SESSIONS);
        } else if !s.is_closed() {
            self.metrics.counter_increment(METRICS_FAILED_RESTORES);
        }
        restored
    }

    /// Checked inside the compare-and-move callback. No broker calls here.
    fn restorable(&self, entry: CacheEntryIn, token: &str) -> Result<CacheEntryIn, Unrestored> {
        if !entry.verify_restore_token(token) {
            return Err(Unrestored::InvalidToken);
        }
        if entry.expires_at.is_some_and(|exp| self.clock.unix_micros().div_euclid(1_000_000) >= exp) {
            return Err(Unrestored::Expired);
        }
        if entry.unrecoverable {
            return Err(Unrestored::Unrecoverable);
        }
        if self.revocations.refuses(&entry.ids, entry.authenticated_at, self.clock.now()) {
            return Err(Unrestored::Revoked);
        }
        if self.limits.max_subscriptions.is_some_and(|max| entry.subscription_count() > max) {
            return Err(Unrestored::TooManySubscriptions);
        }
        // The client subscribes again, and is told of the refusal.
        if let Some((stream, reason)) =
            entry.streams().find_map(|stream| self.stream_refusal(stream).map(|reason| (stream, reason)))
        {
            return Err(Unrestored::RefusedStream(stream.to_owned(), reason));
        }
        Ok(entry)
    }

    /// Re-verify every revision. Only the winner consumes the token.
    fn take_restorable(&self, broker: &dyn Broker, prev_sid: &str, token: &str) -> Result<CacheEntryIn, Unrestored> {
        let mut verdict = None;
        let taken = broker
            .take_session(prev_sid, &mut |data| {
                let checked = decode_cache_entry(data)
                    .map_err(|_| Unrestored::Undecodable)
                    .and_then(|entry| self.restorable(entry, token));
                let take = checked.is_ok();
                verdict = Some(checked);
                take
            })
            .map_err(|e| match e.message.as_str() {
                SESSION_KEPT_CHANGING => Unrestored::KeptChanging,
                _ => Unrestored::FetchFailed(e.message),
            })?;
        match (taken, verdict) {
            (Some(_), Some(checked)) => checked,
            (None, Some(Err(refusal))) => Err(refusal),
            // Nothing cached, or taken by another restore meanwhile.
            _ => Err(Unrestored::NotFound),
        }
    }

    /// Check every server's revocations after consuming the verified entry.
    /// If the broker cannot answer, authenticate afresh (D-084).
    fn check_broker_revocations(&self, broker: &dyn Broker, entry: CacheEntryIn) -> Result<CacheEntryIn, Unrestored> {
        match broker.revoked_at(&entry.ids) {
            Err(e) => Err(Unrestored::RevocationStore(e.message)),
            Ok(Some(at)) if revocations::covers(at, entry.authenticated_at) => Err(Unrestored::Revoked),
            Ok(_) => Ok(entry),
        }
    }

    /// Welcomes the restored session `s` if it is still open; returns
    /// whether it did. Decided, and the welcome queued, under its entry's
    /// lock, so that its disconnect comes after a welcome, never instead of
    /// one: after it, the disconnect writes the entry; before it, it finds
    /// the restore unfinished and the session closed, so no welcome follows. Nothing on a frame's way to
    /// the connection takes that lock again: a disconnect it starts (a slow
    /// client, a failed write) runs on another thread. A welcome its queue
    /// refuses (a client too slow, a connection that failed) is not one: the
    /// session closes, and leaves no entry under the id its client never got.
    fn welcomes(&self, s: &Session) -> bool {
        let mut entry = s.cache_entry();
        if !s.is_closed()
            && s.send_taken(&Reply {
                kind: WELCOME_TYPE.to_owned(),
                sid: s.signed_sid(),
                restored: true,
                restored_ids: s.subscriptions().channels(),
                ..Default::default()
            })
        {
            // Welcomed: the entry is the session's from now on.
            *entry = EntryState::Held;
            return true;
        }
        s.close();
        false
    }

    fn restore_from_cache(&self, s: &Arc<Session>, prev_sid: &str, token: &str) -> bool {
        let sid = s.get_id();
        let broker = self.broker();
        let entry = match self
            .take_restorable(broker.as_ref(), prev_sid, token)
            .and_then(|entry| self.check_broker_revocations(broker.as_ref(), entry))
        {
            Ok(entry) => entry,
            Err(why) => {
                why.log(s, prev_sid);
                if matches!(why, Unrestored::RevocationStore(_)) && !s.is_closed() {
                    self.metrics.counter_increment(METRICS_FAILED_RESTORES_REVOCATION_STORE);
                }
                return false;
            }
        };
        // A move is final, even when the client leaves before its welcome.
        *s.cache_entry() = EntryState::Restoring;

        let mut resubscribed = Vec::new();
        {
            let reg = s.registration();
            // A session that closed meanwhile is not registered, and holds
            // nothing of the entry.
            if !s.is_closed() {
                // Registered before the remote disconnects are checked: one
                // recorded after the check finds the session in the hub.
                s.set_identifiers(&entry.ids);
                self.hub.add_session(s.clone());
                if self.revocations.refuses(&entry.ids, entry.authenticated_at, self.clock.now()) {
                    // Disconnected remotely after this snapshot (D-084): the
                    // application authenticates the session instead.
                    self.hub.remove_session(s);
                    s.set_identifiers("");
                    drop(reg);
                    // Not restored: the session holds its own entry.
                    *s.cache_entry() = EntryState::Held;
                    Unrestored::Revoked.log(s, prev_sid);
                    return false;
                }
                let (authenticated_at, expires_at) = (entry.authenticated_at, entry.expires_at);
                s.apply_cache_entry(entry);
                log_debug!(s.logger(), "session restored", "old_sid" => prev_sid);
                s.set_connected(true);
                s.mark_authenticated(authenticated_at, expires_at);
                if let Some(tape) = &self.debug_tape {
                    tape.session(s, Kind::Connect, "restored", "Client connected, session restored");
                }

                // Resubscribe to streams
                for (identifier, streams) in s.subscriptions().to_map() {
                    for stream in streams {
                        let stream_id = broker.subscribe(&stream);
                        self.hub_subscribe(s, &stream_id, &identifier);
                        resubscribed.push(stream);
                    }
                }
            }
        }

        // D-105: the welcome goes once the streams' pub/sub subscriptions are active.
        super::activation::wait_for_streams(&self.activations, s, &resubscribed);

        // Presence the previous session held follows it (D-143).
        let env = s.get_env();
        let presence: Vec<String> = s
            .subscriptions()
            .channels()
            .iter()
            .map(|id| env.get_channel_state_field(id, PRESENCE_STREAM_STATE))
            .filter(|stream| !stream.is_empty())
            .collect();
        if !presence.is_empty() {
            let _joining = s.is_pusher().then(|| JoiningPusherSocket::enter(sid.clone()));
            if let Err(e) = broker.restore_presence(prev_sid, &sid, &presence) {
                log_debug!(s.logger(), "failed to restore presence", "old_sid" => prev_sid, "error" => e.message);
            }
        }

        if !self.welcomes(s) {
            // A failed connection may have closed before registration.
            s.disconnect_from_node();
            return false;
        }

        self.commit_session(s);

        true
    }

    /// Subscribes the session to the channel of `msg`, unless a
    /// per-connection limit refuses it: the client then gets a rejection, and
    /// the result is a failure.
    pub fn subscribe(&self, s: &Arc<Session>, msg: &Message) -> Result<Option<CommandResult>, NodeError> {
        self.try_subscribe(s, msg).unwrap_or_else(|_| {
            Ok(Some(CommandResult { status: Status::Failure, disconnect_interest: -1, ..Default::default() }))
        })
    }

    /// [`Node::subscribe`], telling a refusal of a per-connection limit (the
    /// client was told) apart.
    pub(crate) fn try_subscribe(
        &self,
        s: &Arc<Session>,
        msg: &Message,
    ) -> Result<Result<Option<CommandResult>, NodeError>, Refusal> {
        self.admit_subscription(s, &msg.identifier)?;
        Ok(self.subscribe_unlimited(s, msg))
    }

    /// Charges a subscribe its command token and holds it to the subscription
    /// cap (a subscription the session has is left to the subscribe to
    /// refuse). The client gets the rejection of a refused one:
    /// `reject_subscription`, or `pusher:subscription_error` with status 429;
    /// a session the refusal disconnected, or closed already, gets nothing
    /// more (its writer stops at the close).
    fn admit_subscription(&self, s: &Arc<Session>, id: &str) -> Result<(), Refusal> {
        let admitted = self.charge(s, Bucket::Command).and_then(|()| match self.limits.max_subscriptions {
            Some(max) if !s.subscriptions().admits(id, max) => Err(Refusal::TooManySubscriptions),
            _ => Ok(()),
        });
        if let Err(why) = admitted {
            log_debug!(s.logger(), "subscription refused",
                "identifier" => filtered_identifier(id).log_value(), "reason" => why.text());
            if s.is_closed() {
                return admitted;
            }
            match s.is_pusher().then(|| crate::pusher::refused_subscription_frame(id, why.text())).flatten() {
                Some(frame) => s.send_frame(frame),
                None => s.send_json_transmission(&rejection_message(id)),
            }
        }
        admitted
    }

    /// Charges the session a token of `bucket`, when the node limits its
    /// rate: refused when the bucket is empty. A client refused
    /// `3 × burst` times within [`OVERRUN_WINDOW`] is disconnected with
    /// `rate_limited`, free to reconnect: [`Refusal::Overrun`], when that
    /// closed the session (one closed already is only refused).
    fn charge(&self, s: &Arc<Session>, bucket: Bucket) -> Result<(), Refusal> {
        let Some(rate) = self.limits.rate(bucket) else {
            return Ok(());
        };
        if bucket == Bucket::Command && s.limits().take_prepaid() {
            return Ok(());
        }
        match s.limits().charge(bucket, rate, self.clock.now()) {
            Charge::Taken => Ok(()),
            Charge::Refused => Err(Refusal::RateLimited),
            Charge::Overrun => {
                log_debug!(s.logger(), "rate limits overrun, disconnecting");
                let reason = DisconnectReason::RateLimited.label();
                if s.disconnect_with_message(&DisconnectMessage::new(reason, true), reason) {
                    Err(Refusal::Overrun)
                } else {
                    Err(Refusal::RateLimited)
                }
            }
        }
    }

    /// Charges the session a token of `bucket` for `msg`: true, the command
    /// dropped, when it is refused. A refusal is logged and counted in
    /// `failed_client_msg_total`; the client gets nothing.
    fn refuses(&self, s: &Arc<Session>, bucket: Bucket, msg: &Message) -> bool {
        let Err(why) = self.charge(s, bucket) else {
            return false;
        };
        log_debug!(s.logger(), "command refused", "command" => msg.command.as_str(),
            "identifier" => filtered_identifier(&msg.identifier).log_value(), "reason" => why.text());
        self.metrics.counter_increment(METRICS_FAILED_COMMAND_RECEIVED);
        true
    }

    /// [`Node::refuses`] for a command that frees what the session holds
    /// when `frees`: it then takes a command token if there is one, and is
    /// never refused.
    fn refuses_unless_freeing(&self, s: &Arc<Session>, frees: bool, msg: &Message) -> bool {
        if !frees {
            return self.refuses(s, Bucket::Command, msg);
        }
        if let Some(rate) = self.limits.commands
            && !s.limits().take_prepaid()
        {
            s.limits().take(Bucket::Command, rate, self.clock.now());
        }
        false
    }

    /// Notes that the client joined the presence of the subscription `id`,
    /// when commands are limited.
    fn note_join(&self, s: &Session, id: &str) {
        if self.limits.commands.is_some() {
            s.limits().join(id);
        }
    }

    /// Notes that the presence of the subscription `id` ends: whether the
    /// client had joined it, when commands are limited.
    fn note_leave(&self, s: &Session, id: &str) -> bool {
        self.limits.commands.is_some() && s.limits().leave(id)
    }

    /// Charge a GraphQL operation before checking its payload or capacity.
    /// The operation prepays each Node command that implements that request.
    pub(crate) fn admit_operation(&self, s: &Arc<Session>) -> bool {
        if self.charge(s, Bucket::Command).is_err() {
            self.metrics.counter_increment(METRICS_FAILED_COMMAND_RECEIVED);
            return false;
        }
        true
    }

    /// Register a verified stream without a controller call. Use the same
    /// admission, broker references and activation wait as a channel reply.
    pub(crate) fn subscribe_stream(&self, s: &Arc<Session>, id: &str, stream: String) -> bool {
        if self.admit_subscription(s, id).is_err() || self.stream_refusal(&stream).is_some() || s.is_closed() {
            return false;
        }
        s.subscriptions().add_channel(id);
        let msg = Message { identifier: id.into(), ..Default::default() };
        let reply = CommandResult { streams: vec![stream], ..Default::default() };
        self.handle_command_reply(s, &msg, &reply, Subscription::Held, None);
        !s.is_closed()
    }

    /// Carries out a [`UserSubscription`] (D-251): the Pusher session becomes
    /// one of the user's, whom a remote disconnect names by its identifiers,
    /// and gets the user's events, once however often it asks. The client is
    /// told before the first of them, as pusher-js drops those that come
    /// before it is signed in.
    fn subscribe_user(&self, s: &Arc<Session>, msg: &Message, user: &UserSubscription) {
        let id = &msg.identifier;
        if !self.admit_user(s, id, user) {
            return;
        }
        let _hold = s.hold_live(id);
        if user.member.is_some()
            && let Some(reconnect) = self.register_user(s, &user.identifiers)
        {
            log_debug!(s.logger(), "disconnected remotely before signing in");
            s.disconnect_with_message(
                &DisconnectMessage::new(REMOTE_DISCONNECT_REASON, reconnect),
                REMOTE_DISCONNECT_REASON,
            );
            return;
        }
        {
            let _reg = s.registration();
            if s.is_closed() {
                return;
            }
            if let Some(member) = &user.member {
                s.set_signed_in(SignedIn { member: member.clone(), unconfirmed: true });
            }
            if !s.subscriptions().has_channel(id) {
                s.subscriptions().add_channel(id);
            }
            self.start_channel_stream(s, self.broker().as_ref(), id, &user.stream);
        }
        super::activation::wait_for_streams(&self.activations, s, std::slice::from_ref(&user.stream));
        if !s.is_closed() {
            s.send_frame(user.reply.clone());
        }
    }

    /// Whether the limits of the session let it carry out a
    /// [`UserSubscription`] for the channel `id`. The first sign-in of a
    /// connection costs no command token, nor does the subscription that
    /// pusher-js makes after each sign-in, which the session holds already.
    /// A first sign-in over the subscription cap closes the connection
    /// ([`users::refuse`]); any other one refused is answered as a
    /// subscription is.
    fn admit_user(&self, s: &Arc<Session>, id: &str, user: &UserSubscription) -> bool {
        if user.member.is_none() && s.subscriptions().has_channel(id) && s.take_unconfirmed() {
            return true;
        }
        if user.member.is_none() || s.is_signed_in() {
            return self.admit_subscription(s, id).is_ok();
        }
        let admitted = self.limits.max_subscriptions.is_none_or(|max| s.subscriptions().admits(id, max));
        if !admitted {
            users::refuse(s, Refusal::TooManySubscriptions.text());
        }
        admitted
    }

    /// Registers the session as one of the user's whose connection
    /// `identifiers` these are. When a remote disconnect of the user ends it,
    /// whether the client may reconnect: what the client signs in with was
    /// made for its socket, before that disconnect or while it was carried
    /// out.
    ///
    /// The session is registered first: a disconnect that neither this
    /// node's record nor the broker tells of yet finds it in the hub (as in
    /// [`Node::authenticate`]). The broker tells of those that pub/sub did not
    /// bring here; when it cannot answer, the client connects again. It is
    /// asked unless this node's record says that the client may not: it may
    /// tell so of a later one.
    fn register_user(&self, s: &Arc<Session>, identifiers: &str) -> Option<bool> {
        {
            let _reg = s.registration();
            if !s.is_closed() && s.get_identifiers() != identifiers {
                s.set_identifiers(identifiers);
                self.hub.add_session(s.clone());
            }
        }
        let here = self.ended_user(s, identifiers);
        if here == Some(false) {
            return here;
        }
        let kept = match self.broker().revoked_at(identifiers) {
            Ok(at) => at
                .filter(|at| !self.revocations.knew(identifiers, *at, s.revocations_seen()))
                .and_then(|at| revocations::ends(at, s.authenticated_at())),
            Err(e) => {
                log_warn!(s.logger(), "failed to read the remote disconnects of a user", "error" => e.message);
                Some(true)
            }
        };
        here.into_iter().chain(kept).min()
    }

    /// Whether this node's record holds a remote disconnect of the user with
    /// `identifiers` that ends the session, and then whether its client may
    /// reconnect.
    fn ended_user(&self, s: &Session, identifiers: &str) -> Option<bool> {
        self.revocations.ended_since(identifiers, (s.revocations_seen(), s.authenticated_at()), self.clock.now())
    }

    /// Stop local delivery even if the controller failed to unsubscribe. In
    /// that case retain the channel and its state for Disconnect.
    pub(crate) fn finish_operation(&self, s: &Arc<Session>, id: &str, direct: bool) {
        if !direct && s.subscriptions().has_channel(id) {
            let msg = Message { command: "unsubscribe".into(), identifier: id.into(), ..Default::default() };
            let _ = self.unsubscribe_inner::<true>(s, &msg);
        }
        let _reg = s.registration();
        if s.is_closed() || !s.subscriptions().has_channel(id) {
            return;
        }
        self.hub.unsubscribe_session_from_channel(s, id);
        let broker = self.broker();
        for stream in s.subscriptions().remove_channel_streams(id).unwrap_or_default() {
            broker.unsubscribe(&stream);
        }
        if direct {
            s.subscriptions().remove_channel(id);
            s.update_env(&mut |env| env.remove_channel_state(id));
            self.note_leave(s, id);
        } else {
            s.mark_disconnectable(true);
        }
    }

    /// [`Node::subscribe`] with no per-connection limit: for Durable Streams
    /// reads, one subscription a request.
    pub(crate) fn subscribe_unlimited(
        &self,
        s: &Arc<Session>,
        msg: &Message,
    ) -> Result<Option<CommandResult>, NodeError> {
        let id = &msg.identifier;
        if s.subscriptions().has_channel(id) {
            return Err(NodeError(format!("already subscribed to {}", filtered(id))));
        }

        let Outcome { result, error } = if self.refuses_pusher_channel(s, id) {
            // The `$pusher` channel only accepts subscriptions from the Pusher endpoint.
            log_debug!(s.logger(), "the Pusher channel is only available at the Pusher endpoint",
                "identifier" => filtered_identifier(id).log_value());
            Outcome {
                result: Some(CommandResult {
                    status: Status::Failure,
                    transmissions: vec![rejection_message(id)],
                    // The application did not answer: no Disconnect interest.
                    disconnect_interest: -1,
                    ..Default::default()
                }),
                error: None,
            }
        } else {
            s.with_close_context(|| {
                let env = s.channel_env(id);
                self.controller().subscribe(&s.get_id(), Some(&env), &env.identifiers, id)
            })
        };
        let result = result.map(|res| self.reject_refused_streams(s, id, res));

        if s.is_closed() {
            log_debug!(s.logger(), "skip subscribe result: closed");
            return Ok(None);
        }

        if result.is_none() && error.is_none() {
            return Ok(None);
        }

        log_debug!(s.logger(), "controller subscribe",
            "response" => result_value(result.as_ref()), "err" => error_value(error.as_ref()));

        let mut confirmed = false;
        match (&error, &result) {
            (Some(err), None) => {
                return Err(self.call_failed(s, "subscribe", err, format!("subscribe failed for {}", filtered(id))));
            }
            (Some(err), Some(res)) if res.status == Status::Error => {
                return Err(self.call_failed(s, "subscribe", err, format!("subscribe failed for {}", filtered(id))));
            }
            (None, Some(res)) if res.status == Status::Success => {
                confirmed = true;
                s.subscriptions().add_channel(id);
                log_debug!(s.logger(), "subscribed", "identifier" => filtered_identifier(id).log_value());
            }
            (None, Some(_)) => {
                log_debug!(s.logger(), "subscription rejected", "identifier" => filtered_identifier(id).log_value());
                if let Some(tape) = &self.debug_tape {
                    tape.session(s, Kind::Error, "subscribe", &format!("Subscription rejected: {}", filtered(id)));
                }
            }
            _ => {}
        }

        let replay = (confirmed && s.is_pusher() && self.pusher_cache_channels.load(Ordering::Acquire))
            .then(|| Replay::of(id))
            .flatten();
        // Live messages wait until the requested history (D-106) or the last
        // event of a cache channel (D-252) is sent.
        let _hold = (confirmed && (msg.history.since > 0 || !msg.history.streams.is_empty() || replay.is_some()))
            .then(|| s.hold_live(id));

        if let Some(res) = &result {
            self.handle_command_reply(s, msg, res, Subscription::held_if(confirmed), replay);
            self.mark_disconnectable(s, res.disconnect_interest);
        }

        if confirmed {
            self.commit_session(s);

            if (msg.history.since > 0 || !msg.history.streams.is_empty())
                && let Err(e) = self.send_history(s, msg)
            {
                log_warn!(s.logger(), "couldn't retrieve history",
                    "identifier" => filtered_identifier(id).log_value(), "error" => e.0);
            }

            // A session that closed meanwhile (the commit and the history wait
            // for the broker) joins no presence: no member for a session gone.
            if let Some(presence) = msg.presence.as_ref().filter(|_| !s.is_closed()) {
                match self.handle_presence_reply(s, id, PRESENCE_JOIN_TYPE, Some(presence), PresenceBy::Client) {
                    Ok(()) => self.note_join(s, id),
                    Err(e) => log_warn!(s.logger(), "couldn't process presence join",
                        "identifier" => filtered_identifier(id).log_value(), "error" => e.0),
                }
            }
        }

        Ok(result)
    }

    /// A successful subscription as a rejection when the pub/sub subscriber
    /// cannot carry one of its streams (D-178): the client is told, rather than
    /// confirmed on a stream that gets no broadcasts. What the application
    /// answered for the connection (its state, broadcasts) still applies.
    fn reject_refused_streams(&self, s: &Session, id: &str, res: CommandResult) -> CommandResult {
        if res.status != Status::Success {
            return res;
        }
        let Some((stream, reason)) =
            res.streams.iter().find_map(|stream| self.stream_refusal(stream).map(|reason| (stream, reason)))
        else {
            return res;
        };
        log_debug!(s.logger(), "subscription rejected", "stream" => stream.as_str(), "error" => reason);
        CommandResult {
            status: Status::Failure,
            transmissions: vec![rejection_message(id)],
            streams: Vec::new(),
            istate: None,
            presence: None,
            ..res
        }
    }

    /// Why the pub/sub subscriber cannot carry `stream`, if it cannot (D-178,
    /// D-194); only a subscriber that refuses streams is asked. No session
    /// subscribes to a Pusher user's stream but by signing in (D-251), also
    /// on a node that serves no Pusher clients.
    fn stream_refusal(&self, stream: &str) -> Option<&'static str> {
        if users::is_reserved_stream(stream) {
            return Some("the stream is for signed-in Pusher users");
        }
        self.subscriber.get()?.stream_refusal(stream)
    }

    /// The streams of a successful reply that the pub/sub carries: a refused
    /// one (an action's reply started it) is logged at debug level, as a
    /// client repeating the action may repeat it, and left out; the channel
    /// keeps its other streams (D-178, D-194).
    fn carried_streams<'a>(&self, s: &Session, streams: &'a [String]) -> Cow<'a, [String]> {
        if streams.iter().all(|stream| self.stream_refusal(stream).is_none()) {
            return streams.into();
        }
        let carried = streams.iter().filter(|stream| match self.stream_refusal(stream) {
            Some(reason) => {
                log_debug!(s.logger(), "failed to subscribe", "stream" => stream.as_str(), "error" => reason);
                false
            }
            None => true,
        });
        carried.cloned().collect::<Vec<_>>().into()
    }

    /// Reserves `$pusher` for the Pusher endpoint: once called (when
    /// Pusher compatibility is mounted), sessions that do not go through the
    /// Pusher executor get a rejection when they subscribe to it.
    pub fn reserve_pusher_channel(&self) {
        self.pusher_channel_reserved.store(true, Ordering::Release);
    }

    /// From now on, a Pusher session that subscribes to a cache channel gets
    /// its last event from the broker (D-252).
    pub(crate) fn serve_pusher_cache_channels(&self) {
        self.pusher_cache_channels.store(true, Ordering::Release);
    }

    /// Whether subscribing `s` to `identifier` must be refused: the identifier's
    /// channel (decoded as the channels router does) is `$pusher`, it is
    /// reserved, and `s` is not a Pusher session.
    fn refuses_pusher_channel(&self, s: &Session, identifier: &str) -> bool {
        if !self.pusher_channel_reserved.load(Ordering::Acquire) || s.is_pusher() {
            return false;
        }
        matches!(
            cabby_core::gojson::decode_string_fields(identifier, "struct { Channel string }", &["channel"]),
            Ok([channel]) if channel == crate::pusher::CHANNEL_NAME
        )
    }

    pub fn unsubscribe(&self, s: &Arc<Session>, msg: &Message) -> Result<Option<CommandResult>, NodeError> {
        self.unsubscribe_inner::<false>(s, msg)
    }

    fn unsubscribe_inner<const INTERNAL: bool>(
        &self,
        s: &Arc<Session>,
        msg: &Message,
    ) -> Result<Option<CommandResult>, NodeError> {
        let id = &msg.identifier;
        let held = s.subscriptions().has_channel(id);
        if !INTERNAL && self.refuses_unless_freeing(s, held, msg) {
            return Ok(None);
        }
        if !held {
            return Err(NodeError(format!("unknown subscription: {}", filtered(id))));
        }

        let env = s.channel_env(id);
        let Outcome { mut result, error } =
            s.with_close_context(|| self.controller().unsubscribe(&s.get_id(), Some(&env), &env.identifiers, id));

        if s.is_closed() {
            log_debug!(s.logger(), "skip unsubscribe result: closed");
            return Ok(None);
        }

        if result.is_none() && error.is_none() {
            return Ok(None);
        }

        if INTERNAL && (error.is_some() || result.as_ref().is_some_and(|r| r.status != Status::Success)) {
            return Ok(None);
        }

        log_debug!(s.logger(), "controller unsubscribe",
            "response" => result_value(result.as_ref()), "err" => error_value(error.as_ref()));

        let mut presence_stream = String::new();
        match (&error, result.as_mut()) {
            (Some(err), None) => {
                let msg = format!("failed to unsubscribe from {}", filtered(id));
                return Err(self.call_failed(s, "unsubscribe", err, msg));
            }
            (Some(err), Some(res)) if res.status == Status::Error => {
                let msg = format!("failed to unsubscribe from {}", filtered(id));
                return Err(self.call_failed(s, "unsubscribe", err, msg));
            }
            (Some(_), Some(_)) => {}
            (None, res) => {
                // Make sure to remove all streams subscriptions; the answer
                // starts none, as the channel ends with it (D-091).
                if let Some(res) = res {
                    res.stop_all_streams = true;
                    res.streams.clear();
                }
                s.update_env(&mut |env| {
                    presence_stream = env.get_channel_state_field(id, PRESENCE_STREAM_STATE);
                    env.remove_channel_state(id);
                });
                self.note_leave(s, id);
                log_debug!(s.logger(), "unsubscribed", "identifier" => filtered_identifier(id).log_value());
            }
        }

        // The subscription ends unless its unsubscribe failed.
        if let Some(res) = &result {
            self.handle_command_reply(s, msg, res, Subscription::held_if(error.is_some()), None);
        }

        // The closed session needs its channels to correctly unsubscribe pub/sub on disconnect
        if error.is_none() && !s.is_closed() {
            s.subscriptions().remove_channel(id);
            s.forget_replay(id);
        }

        self.commit_session(s);

        // Make sure presence is removed on explicit unsubscribe
        if !presence_stream.is_empty() {
            log_debug!(s.logger(), "remove presence", "stream" => &presence_stream);
            match self.broker().presence_remove(&presence_stream, &s.get_id()) {
                Ok(_) => {}
                // The session joined no presence there, or the broker keeps none:
                // an ordinary unsubscribe (D-140; Go logs an error).
                Err(e) if nothing_to_remove(&e) => {
                    log_debug!(s.logger(), "no presence to remove", "stream" => &presence_stream, "error" => e.message);
                }
                Err(e) => log_error!(s.logger(), "failed to remove presence", "error" => e.message),
            }
        }

        Ok(result)
    }

    pub fn perform(&self, s: &Arc<Session>, msg: &Message) -> Result<Option<CommandResult>, NodeError> {
        if self.refuses(s, Bucket::Command, msg) {
            return Ok(None);
        }
        let id = &msg.identifier;
        check_subscribed(s, id)?;

        let data = match &msg.data {
            Some(MessageData::Json(serde_json::Value::String(data))) => data,
            other => return Err(NodeError(format!("perform data must be a string, got {}", data_text(other)))),
        };

        let env = s.channel_env(id);
        let Outcome { result, error } =
            s.with_close_context(|| self.controller().perform(&s.get_id(), Some(&env), &env.identifiers, id, data));

        if s.is_closed() {
            log_debug!(s.logger(), "skip perform result: closed");
            return Ok(None);
        }

        if result.is_none() && error.is_none() {
            return Ok(None);
        }

        log_debug!(s.logger(), "controller perform",
            "response" => result_value(result.as_ref()), "err" => error_value(error.as_ref()));

        if let Some(err) = &error
            && result.as_ref().is_none_or(|r| r.status == Status::Error)
        {
            return Err(self.call_failed(s, "perform", err, format!("perform failed for {}", filtered(id))));
        }

        if let Some(res) = &result
            && self.handle_command_reply(s, msg, res, Subscription::Held, None)
        {
            self.commit_session(s);
        }

        Ok(result)
    }

    /// Sends the requested backlog followed by `confirm_history`, or
    /// `reject_history` on broker errors (upstream `History`).
    pub fn history(&self, s: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        if self.refuses(s, Bucket::Command, msg) {
            return Ok(());
        }
        self.send_history(s, msg)
    }

    /// [`Node::history`] once charged; a subscribe's history request costs
    /// nothing more.
    fn send_history(&self, s: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        let id = &msg.identifier;
        let Some(streams) = s.subscriptions().streams_for(id) else {
            return Err(unknown_subscription(id));
        };

        let history = &msg.history;
        if history.since == 0 && history.streams.is_empty() {
            return Err(NodeError(format!("history request is missing, got {msg:?}")));
        }

        let backlog = self.retrieve_history(history, &streams);

        if s.is_closed() {
            self.count_history_request(Some(0));
            log_debug!(s.logger(), "skip history result: closed");
            return Ok(());
        }

        let backlog = match backlog {
            Ok(backlog) => backlog,
            Err(e) => {
                self.count_history_request(None);
                s.send(&Reply { kind: HISTORY_REJECTED_TYPE.to_owned(), identifier: id.clone(), ..Default::default() });
                return Err(broker_error(e));
            }
        };

        for el in &backlog {
            s.send(&el.to_reply_for(id));
        }
        self.count_history_request(Some(backlog.len()));

        s.send(&Reply { kind: HISTORY_CONFIRMED_TYPE.to_owned(), identifier: id.clone(), ..Default::default() });
        s.release_live(id, &backlog);

        Ok(())
    }

    /// Counts a client's history request (D-145) with its outcome: `Some(n)`
    /// when it was answered with `n` messages from history, `None` when it was
    /// rejected. Every transport's requests count here: WebSocket and SSE
    /// through [`Node::history`], Durable Streams reads from their handler.
    pub(crate) fn count_history_request(&self, sent: Option<usize>) {
        self.metrics.counter_increment(METRICS_HISTORY_REQUESTS);
        match sent {
            Some(n) => self.metrics.counter_add(METRICS_HISTORY_MSG, n as u64),
            None => self.metrics.counter_increment(METRICS_HISTORY_REJECTED),
        }
    }

    fn retrieve_history(
        &self,
        history: &HistoryRequest,
        streams: &[String],
    ) -> Result<Vec<StreamMessage>, BrokerError> {
        let broker = self.broker();
        let mut backlog = Vec::new();

        for stream in streams {
            if let Some(pos) = history.streams.get(stream) {
                backlog.extend(broker.history_from(stream, &pos.epoch, pos.offset)?);
                continue;
            }

            if history.since > 0
                && let Some(messages) = broker.history_since(stream, history.since)?
            {
                backlog.extend(messages);
            }
        }

        Ok(backlog)
    }

    /// Sends the message to the session's whisper stream (from the channel
    /// state), excluding the sender; ignored without a whisper stream (upstream
    /// `Whisper`), refused on a channel the session is not subscribed to, as
    /// the channel's other commands are (an answer that rejects a subscription
    /// may still set its whisper stream). It is marked as a whisper, so every
    /// server delivers it only to the subscriptions that take whispers on the
    /// stream (between servers it is a [`WHISPER_COMMAND`] on the stream's
    /// channel); with `whisper_compat_0_5`, it travels as the marked message,
    /// which Cabby 0.5 servers deliver to every subscriber of the stream.
    pub fn whisper(&self, s: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        if self.refuses(s, Bucket::Whisper, msg) {
            if s.is_pusher() {
                s.send_frame(crate::pusher::refused_client_event_frame(Refusal::RateLimited.text()));
            }
            return Ok(());
        }
        check_subscribed(s, &msg.identifier)?;
        let stream = s.channel_state_field(&msg.identifier, WHISPER_STREAM_STATE);
        if stream.is_empty() {
            log_debug!(s.logger(), "whisper stream not found",
                "identifier" => filtered_identifier(&msg.identifier).log_value());
            return Ok(());
        }

        let broadcast = StreamMessage {
            stream,
            data: data_json(&msg.data),
            meta: Some(StreamMessageMetadata {
                exclude_socket: s.get_id(),
                transient: true,
                whisper: true,
                whisper_compat_0_5: self.config.whisper_compat_0_5,
                ..Default::default()
            }),
            ..Default::default()
        };

        match self.broker().handle_broadcast(&broadcast) {
            Err(e) => log_error!(s.logger(), "failed to whisper", "stream" => &broadcast.stream, "err" => e.message),
            Ok(()) => {
                if let Some(hooks) = self.webhooks()
                    && s.is_pusher()
                {
                    hooks.client_event(s, msg, &broadcast.stream);
                }
                log_debug!(s.logger(), "whispered", "stream" => &broadcast.stream);
            }
        }

        Ok(())
    }

    pub fn presence(&self, s: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        if self.refuses(s, Bucket::Command, msg) {
            return Ok(());
        }
        let id = &msg.identifier;
        check_subscribed(s, id)?;

        // Check that the presence stream is configured (thus, the feature is enabled)
        let stream = s.channel_state_field(id, PRESENCE_STREAM_STATE);
        if stream.is_empty() {
            return Err(NodeError(format!("presence stream not found for identifier: {}", filtered(id))));
        }

        // Upstream means to read options from the message data, but only does so
        // when re-encoding the data fails: the defaults always apply.
        let info = self.broker().presence_info(&stream, Some(&PresenceInfoOptions::new()));

        if s.is_closed() {
            log_debug!(s.logger(), "skip presence result: closed");
            return Ok(());
        }

        let (info, res) = match info {
            Ok(info) => (info, Ok(())),
            Err(e) => (PresenceInfo { kind: ERROR_TYPE.to_owned(), ..Default::default() }, Err(broker_error(e))),
        };
        s.send(&PresenceReply { identifier: id, info: &info });
        res
    }

    pub fn presence_join(&self, s: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        if self.refuses(s, Bucket::Command, msg) {
            return Ok(());
        }
        check_subscribed(s, &msg.identifier)?;
        self.handle_presence_reply(s, &msg.identifier, PRESENCE_JOIN_TYPE, msg.presence.as_ref(), PresenceBy::Client)
            .inspect(|()| self.note_join(s, &msg.identifier))
    }

    pub fn presence_leave(&self, s: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        let joined = self.note_leave(s, &msg.identifier);
        if self.refuses_unless_freeing(s, joined, msg) {
            return Ok(());
        }
        check_subscribed(s, &msg.identifier)?;
        self.handle_presence_reply(s, &msg.identifier, PRESENCE_LEAVE_TYPE, msg.presence.as_ref(), PresenceBy::Client)
    }

    /// Delivers a stream message to local sessions (upstream `Broadcast`); a
    /// whisper (`meta.whisper`) reaches only the subscriptions that take
    /// whispers on its stream.
    /// A numbered presence announcement (D-143) that this node delivered
    /// already, or that is older than one it delivered for the same member,
    /// is dropped.
    pub fn broadcast(&self, msg: &StreamMessage) {
        self.broadcast_msg.inc();
        log_debug!(self.log, "incoming broadcast message", "payload" => msg.log_value());
        if let Some(seq) = msg.meta.as_ref().map(|m| m.presence_seq).filter(|seq| *seq != 0)
            && let Ok(event) = serde_json::from_str::<serde_json::Value>(&msg.data)
            && let Some(id) = event.get("id").and_then(serde_json::Value::as_str)
            && !self.delivered_presence.admit(&msg.stream, id, seq)
        {
            log_debug!(self.log, "presence announcement delivered already", "stream" => &msg.stream,
                "id" => id, "seq" => seq);
            return;
        }
        if let Some(tape) = &self.debug_tape {
            tape.broadcast(msg);
        }
        self.hub.broadcast_message(msg.clone());
    }

    pub fn execute_remote_command(&self, msg: &RemoteCommandMessage) {
        if msg.command == WHISPER_COMMAND {
            return self.deliver_whisper(msg);
        }
        self.metrics.counter_increment(METRICS_REMOTE_COMMANDS);
        if msg.command == "disconnect" {
            match msg.to_remote_disconnect_message() {
                Ok(dmsg) => {
                    log_debug!(self.log, "incoming remote command", "command" => dmsg.log_value());
                    match users::asked_at(&dmsg, &msg.payload) {
                        Some(at) => self.end_user(&dmsg, at),
                        None => self.remote_disconnect(&dmsg),
                    }
                }
                Err(e) => {
                    log_warn!(self.log, "failed to parse remote disconnect command",
                        "data" => msg.log_value(), "error" => e.to_string());
                }
            }
        }
    }

    /// Delivers a [`WHISPER_COMMAND`] from pub/sub as the whisper it carries
    /// (see [`Node::broadcast`]).
    fn deliver_whisper(&self, cmd: &RemoteCommandMessage) {
        match cmd.to_whisper_message() {
            Ok(msg) => self.broadcast(&msg),
            Err(e) => {
                self.metrics.counter_increment(METRICS_UNKNOWN_BROADCAST);
                log_warn!(self.log, "failed to parse whisper", "data" => cmd.log_value(), "error" => e.to_string());
            }
        }
    }

    /// Unregisters the session (hub, broker streams) and enqueues its Disconnect
    /// call if it is disconnectable (upstream `Disconnect`).
    pub fn disconnect(&self, s: &Arc<Session>) -> Result<(), NodeError> {
        if s.is_inactive() {
            return Ok(());
        }

        let broker = self.broker();
        {
            let _reg = s.registration();
            // Unsubscribe from all streams to clean up broker subscriptions
            let all_streams = s.subscriptions().to_map();
            let channels = all_streams.len();
            for streams in all_streams.into_values() {
                for stream in streams {
                    broker.unsubscribe(&stream);
                }
            }
            if channels > 0 {
                log_debug!(s.logger(), "unsubscribed from broker streams", "channels" => channels);
            }

            // Make sure the session is removed from the hub, so we don't try to
            // send broadcast messages to it
            let registered = self.hub.remove_session(s);
            if let Some(tape) = &self.debug_tape
                && registered
            {
                let reason = s.disconnect_reason().map_or("", DisconnectReason::label);
                tape.session(s, Kind::Disconnect, reason, "Client disconnected");
            }
        }

        let sid = s.get_id();
        let unfinished = {
            let mut entry = s.cache_entry();
            let was = std::mem::replace(&mut *entry, EntryState::Released);
            if !s.is_moved() {
                if s.non_recoverable() {
                    let _ = broker.delete_session(&sid);
                } else if was == EntryState::Held {
                    self.write_entry(s);
                }
            }
            was == EntryState::Restoring
        };
        let _ = broker.touch_presence(&sid);
        if unfinished || !s.is_disconnectable() {
            return Ok(());
        }
        let at_once = {
            let life = lock(&self.lifecycle);
            life.closed || life.draining
        };
        if at_once {
            self.disconnect_now(s)
        } else {
            // Upstream has no disconnector until `SetDisconnector` (a nil field).
            self.disconnector.load().enqueue(s.clone())
        }
    }

    /// Calls the controller's Disconnect now (upstream `DisconnectNow`).
    pub fn disconnect_now(&self, s: &Arc<Session>) -> Result<(), NodeError> {
        self.disconnect_call(DisconnectPayload::of(s))()
    }

    /// The controller call for `payload`, which holds neither the session
    /// nor the node, so a blocked controller keeps neither.
    pub(super) fn disconnect_call(&self, payload: DisconnectPayload) -> impl FnOnce() -> Result<(), NodeError> + use<> {
        let DisconnectPayload { sid, env, subscriptions, log, protocol } = payload;
        let controller = self.controller();
        let on_failure = self.debug_tape.clone();
        move || {
            log_debug!(log, "disconnect",
                "ids" => &env.identifiers,
                "url" => filtered_url(&env.url).log_value(),
                "headers" => filtered_map(sorted_headers(&env).as_ref()).log_value(),
                "subscriptions" => subscriptions.len());

            let res = controller.disconnect(&sid, Some(&env), &env.identifiers, &subscriptions);
            if let Err(e) = &res {
                log_error!(log, "controller disconnect failed", "error" => e.to_string());
                if let Some(tape) = on_failure {
                    let summary = format!("disconnect failed, cause: {e}");
                    let payload = serde_json::json!({ "sid": sid, "identifiers": env.identifiers }).to_string();
                    tape.record(NewEvent {
                        kind: Kind::Error,
                        protocol,
                        channel: "",
                        event: "disconnect",
                        summary: &summary,
                        payload: &payload,
                    });
                }
            } else {
                log_debug!(log, "controller disconnect succeeded");
            }
            res.map_err(|e| NodeError(e.message))
        }
    }

    /// Disconnects the identifiers' sessions (upstream `RemoteDisconnect`).
    /// Recorded first: for the sessions TTL, the sessions of these identifiers
    /// authenticated before now, connected or cached, are authenticated by the
    /// application instead of restored (D-084). The broker keeps it too
    /// ([`Node::record_revocation_later`]).
    pub fn remote_disconnect(&self, msg: &RemoteDisconnectMessage) {
        self.broadcast_msg.inc();
        log_debug!(self.log, "incoming pubsub command", "data" => msg.log_value());
        // A command that names no identifiers revokes nothing.
        if !msg.identifier.is_empty() {
            let at = self.clock.unix_micros();
            self.revocations.revoke(&msg.identifier, at, msg.reconnect, self.clock.now(), self.sessions_ttl());
            self.record_revocation_later(&msg.identifier, at);
        }
        // After the revocation: the hub reads its state under the lock that
        // a registration takes, so a session registered meanwhile either is
        // found here or finds the revocation (`Node::authenticate`).
        self.hub.remote_disconnect(msg.clone());
    }

    /// [`Node::remote_disconnect`] of a Pusher user, asked for at `at`
    /// (D-251), unless this node has carried it out already, as the one asked
    /// has. It may come late: it ends the connections made before it.
    fn end_user(&self, msg: &RemoteDisconnectMessage, at: i64) {
        self.broadcast_msg.inc();
        let (now, ttl) = (self.clock.now(), self.sessions_ttl());
        if self.revocations.revoke_late(&msg.identifier, at, msg.reconnect, now, ttl) {
            self.record_revocation_later(&msg.identifier, at);
            self.hub.remote_disconnect(msg.clone());
        }
    }

    /// Writes a remote disconnect of `identifiers` at `at` to the broker's
    /// revocations, from the command pool (the caller is a pub/sub thread,
    /// which does not wait for the broker). Every server that gets the
    /// command writes it, and the broker keeps the latest: a remote
    /// disconnect that came through a broadcast adapter, which answers the
    /// application nothing, is kept once any server has written it. A write
    /// that fails is made once more (a busy database, a dropped connection);
    /// when that fails too, it is logged and counted in
    /// [`METRICS_FAILED_REVOCATION_WRITES`].
    fn record_revocation_later(&self, identifiers: &str, at: i64) {
        let (broker, identifiers) = (self.broker(), identifiers.to_owned());
        let (log, metrics) = (self.log.clone(), self.metrics.clone());
        let write = self.revocation_writes.enter();
        super::tasks::execute(Box::new(move || {
            let _write = write;
            if let Err(e) = keep_revocation(&*broker, &*metrics, &identifiers, at) {
                log_warn!(log, "failed to keep a remote disconnect", "error" => e.message.as_str());
            }
        }));
    }

    /// Interest is -1 (none), 0 (unknown) or 1 (interested); the disconnect mode
    /// decides what it means (upstream unexported `markDisconnectable`).
    fn mark_disconnectable(&self, s: &Session, interest: i32) {
        match self.config.disconnect_mode.as_str() {
            DISCONNECT_MODE_ALWAYS => s.mark_disconnectable(true),
            DISCONNECT_MODE_NEVER => s.mark_disconnectable(false),
            DISCONNECT_MODE_AUTO => s.mark_disconnectable(interest >= 0),
            _ => {}
        }
    }

    /// Sessions registered with the hub.
    pub fn size(&self) -> usize {
        self.hub.size()
    }

    /// Upstream `HandleJoin` / `HandleLeave` (also via [`Presenter`]). A join
    /// reported while a Pusher session joins on this thread skips that
    /// session's socket (D-136, see [`JoiningPusherSocket`]).
    pub fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
        self.handle_announcement(stream, msg, 0);
    }

    pub fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
        self.handle_announcement(stream, msg, 0);
    }

    /// [`Presenter::handle_announcement`]: the event goes to every node with
    /// its number `seq` (0 for none), which each node delivers once (see
    /// [`Node::broadcast`]).
    pub fn handle_announcement(&self, stream: &str, msg: &PresenceEvent, seq: u64) {
        let exclude_socket = if msg.kind == PRESENCE_LEAVE_TYPE {
            String::new()
        } else {
            JOINING_PUSHER_SOCKET.take().unwrap_or_default()
        };
        if let Some(hooks) = self.webhooks() {
            // handle_presence_reply marks the joining Pusher socket until the broker announces it.
            hooks.announcement(stream, msg, !exclude_socket.is_empty());
        }
        let _ = self.broker().handle_broadcast(&StreamMessage {
            stream: stream.to_owned(),
            data: cabby_core::gojson::to_string(msg),
            meta: Some(StreamMessageMetadata {
                exclude_socket,
                broadcast_type: PRESENCE_TYPE.to_owned(),
                transient: true,
                presence_seq: seq,
                ..Default::default()
            }),
            ..Default::default()
        });
    }

    /// Applies a command result: stream changes (under the session's
    /// registration lock), channel and connection state, broadcasts,
    /// transmissions and presence. The channel state and presence apply only
    /// to a [`Subscription::Held`]: a rejected subscription, or one the
    /// command ended, keeps neither. A `replay` (of a subscription whose live
    /// messages are held) follows the transmissions. Returns whether any cached
    /// state changed (upstream unexported `handleCommandReply`).
    fn handle_command_reply(
        &self,
        s: &Arc<Session>,
        msg: &Message,
        reply: &CommandResult,
        subscription: Subscription,
        replay: Option<Replay>,
    ) -> bool {
        let held = subscription == Subscription::Held;
        let id = &msg.identifier;
        let mut dirty = false;
        // The application may list streams in a reply that is not a success (a
        // rejected subscription, a failed action): they are ignored, as in
        // AnyCable 1.6.23.
        let streams =
            if reply.status == Status::Success { self.carried_streams(s, &reply.streams) } else { (&[][..]).into() };

        let closed = {
            let _reg = s.registration();
            if s.is_closed() {
                true
            } else {
                let broker = self.broker();
                if reply.stop_all_streams {
                    self.hub.unsubscribe_session_from_channel(s, id);
                    for stream in s.subscriptions().remove_channel_streams(id).unwrap_or_default() {
                        dirty = true;
                        broker.unsubscribe(&stream);
                    }
                } else if !reply.stopped_streams.is_empty() {
                    dirty = true;
                    for stream in &reply.stopped_streams {
                        self.stop_channel_stream(s, broker.as_ref(), id, stream);
                    }
                }

                if !streams.is_empty() {
                    dirty = true;
                    for stream in streams.iter() {
                        self.start_channel_stream(s, broker.as_ref(), id, stream);
                    }
                }
                false
            }
        };

        // D-105: the transmissions (the confirmation) go once the streams' pub/sub subscriptions are active.
        if !closed {
            super::activation::wait_for_streams(&self.activations, s, &streams);
        }

        // D-252: read before the confirmation, so whatever is published after
        // the client has it is later than the last event, and is delivered.
        let had_replay = replay.is_some();
        let last_event = replay.filter(|_| !s.is_closed()).map(|replay| replay.read(&self.broker(), s, id));
        let closed = closed || (had_replay && s.is_closed());

        if !closed {
            if let Some(istate) = reply.istate.as_ref().filter(|_| held) {
                dirty = true;
                s.update_env(&mut |env| env.merge_channel_state(id, istate));
            }

            let connection_dirty =
                self.handle_call_reply(s, reply.cstate.as_ref(), &reply.broadcasts, &reply.transmissions);
            dirty = dirty || connection_dirty;

            if let Some(last_event) = last_event {
                last_event.send(s, id, self.webhooks().map(|hooks| &**hooks));
            }

            // A session that closed meanwhile (the wait above) joins no
            // presence: no member for a session gone. A leave still goes.
            if let Some(presence) =
                reply.presence.as_ref().filter(|p| held && (p.kind != PRESENCE_JOIN_TYPE || !s.is_closed()))
            {
                // An answer's join, accepted by the broker or not, gives the
                // subscription's presence to the application; the first one
                // replaces what the client set.
                let by = if presence.kind == PRESENCE_JOIN_TYPE && set_presence_by_application(s, id) {
                    dirty = true;
                    PresenceBy::ApplicationFirst
                } else {
                    PresenceBy::Application
                };
                if let Err(e) = self.handle_presence_reply(s, id, &presence.kind, Some(presence), by) {
                    log_warn!(s.logger(), "failed to process presence", "err" => e.0);
                }
            }
        }

        if reply.disconnect {
            s.disconnect("Command Failed", CLOSE_ABNORMAL_CLOSURE);
        }

        dirty && !closed
    }

    /// Starts `stream` for the channel `id` (deviation D-091): the broker
    /// reference and the hub subscription are added only when the stream is
    /// new to a channel the session has, so the broker's count matches the
    /// session's memberships. Runs under the session's registration lock.
    fn start_channel_stream(&self, s: &Arc<Session>, broker: &dyn Broker, id: &str, stream: &str) {
        let subscriptions = s.subscriptions();
        if !subscriptions.lacks_channel_stream(id, stream) {
            return;
        }
        let stream_id = broker.subscribe(stream);
        if subscriptions.insert_channel_stream(id, &stream_id) {
            self.hub_subscribe(s, &stream_id, id);
        } else {
            // The broker identifies the stream by one the channel already has:
            // that membership holds its reference already.
            broker.unsubscribe(stream);
        }
    }

    /// Subscribes the session in the hub; both then hold the names once.
    fn hub_subscribe(&self, s: &Arc<Session>, stream: &str, id: &str) {
        if let Some((stream, id)) = self.hub.subscribe_session_shared(s, &stream.into(), &id.into()) {
            s.subscriptions().share_names(&id, &stream);
        }
    }

    /// Stops `stream` for the channel `id` (deviation D-091): the broker
    /// reference and the hub subscription are dropped only when the channel
    /// had the stream. Streams are matched by name, the identifier every
    /// Cabby broker returns (stopping all streams, restoring and disconnecting
    /// pass the stored identifiers to the broker too). Runs under the
    /// session's registration lock.
    fn stop_channel_stream(&self, s: &Arc<Session>, broker: &dyn Broker, id: &str, stream: &str) {
        if s.subscriptions().take_channel_stream(id, stream) {
            let stream_id = broker.unsubscribe(stream);
            self.hub.unsubscribe_session(s, &stream_id, id);
        }
    }

    /// Applies the connection-level part of a result (upstream unexported
    /// `handleCallReply`); returns whether the connection state changed.
    fn handle_call_reply(
        &self,
        s: &Arc<Session>,
        cstate: Option<&StringMap>,
        broadcasts: &[StreamMessage],
        transmissions: &[String],
    ) -> bool {
        let mut dirty = false;

        if let Some(cstate) = cstate {
            dirty = true;
            s.update_env(&mut |env| env.merge_connection_state(cstate));
        }

        if !broadcasts.is_empty() {
            let broker = self.broker();
            for broadcast in broadcasts {
                let mut broadcast = Cow::Borrowed(broadcast);
                if broadcast.meta.as_ref().is_some_and(|m| m.excluded_sid() != m.exclude_socket) {
                    broadcast.to_mut().strip_restore_token();
                }
                if users::is_reserved_stream(&broadcast.stream) {
                    users::keep_no_history(broadcast.to_mut());
                }
                let _ = broker.handle_broadcast(&broadcast);
            }
        }

        for msg in transmissions {
            s.send_json_transmission(msg);
        }

        dirty
    }

    fn handle_presence_reply(
        &self,
        s: &Arc<Session>,
        identifier: &str,
        event: &str,
        presence: Option<&PresenceEvent>,
        by: PresenceBy,
    ) -> Result<(), NodeError> {
        // Check that the presence stream is configured (thus, the feature is enabled)
        let stream = s.channel_state_field(identifier, PRESENCE_STREAM_STATE);
        if stream.is_empty() {
            return Err(NodeError(format!("presence stream not found for identifier: {}", filtered(identifier))));
        }

        // Once an answer has joined the subscription, its presence is the application's.
        if by == PresenceBy::Client && !s.channel_state_field(identifier, PRESENCE_SET_BY_APPLICATION_STATE).is_empty()
        {
            return Err(NodeError(format!(
                "presence is set by the application for identifier: {}; join and leave from the channel's callbacks and actions instead",
                filtered(identifier)
            )));
        }

        let sid = s.get_id();
        let broker = self.broker();
        log_debug!(s.logger(), "presence event", "event" => event,
            "presence" => presence.map_or_else(|| LogValue::String("<nil>".to_owned()), LogValuer::log_value));
        match event {
            PRESENCE_JOIN_TYPE => {
                let Some(presence) = presence else {
                    return Err(NodeError("presence data is missing".into()));
                };
                // The broker keeps the info beyond this message.
                let info = presence.info.as_ref().map_or(serde_json::Value::Null, cabby_core::gojson::deep::bounded);
                let _joining = s.is_pusher().then(|| JoiningPusherSocket::enter(sid.clone()));
                let joined = if by == PresenceBy::ApplicationFirst {
                    broker.presence_replace(&stream, &sid, &presence.id, info)
                } else {
                    broker.presence_add(&stream, &sid, &presence.id, info)
                };
                joined.map(|_| ()).map_err(broker_error)
            }
            PRESENCE_LEAVE_TYPE => broker.presence_remove(&stream, &sid).map(|_| ()).map_err(broker_error),
            other => Err(NodeError(format!("unknown presence event: {other}"))),
        }
    }
}

/// Thread count and resident memory of the process (the counterparts of Go's
/// goroutine count and `MemStats.Sys`); zero where the platform does not tell.
fn process_stats() -> (u64, u64) {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else { return (0, 0) };
    let field = |name: &str| {
        status
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|v| v.split_whitespace().next())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    (field("Threads:"), field("VmRSS:") * 1024)
}

/// Upstream `HandleCommand`: dispatches a client command; `pong` only keeps the
/// session alive.
impl Executor for Node {
    fn is_inline(&self, msg: &Message) -> bool {
        matches!(msg.command.as_str(), "ping" | "pong")
    }

    fn handle_command(&self, session: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        log_debug!(session.logger(), "incoming message", "data" => msg.log_value());

        session.keepalive();

        let res = match msg.command.as_str() {
            USER_COMMAND if let Some(user) = UserSubscription::of(msg) => {
                self.subscribe_user(session, msg, user);
                Ok(())
            }
            "pong" => Ok(()),
            "ping" => {
                session.handle_client_ping();
                Ok(())
            }
            "subscribe" => self.subscribe(session, msg).map(|_| ()),
            "unsubscribe" => self.unsubscribe(session, msg).map(|_| ()),
            "message" => self.perform(session, msg).map(|_| ()),
            "history" => self.history(session, msg),
            "presence" => self.presence(session, msg),
            "join" => self.presence_join(session, msg),
            "leave" => self.presence_leave(session, msg),
            "whisper" => self.whisper(session, msg),
            _ if self.refuses(session, Bucket::Command, msg) => Ok(()),
            other => Err(NodeError(format!("unknown command: {other}"))),
        };

        // Reset the pong timer after the message has been processed (so the
        // client is not disconnected when processing took too long)
        session.reset_pong();

        res
    }

    fn disconnect(&self, session: &Arc<Session>) -> Result<(), NodeError> {
        Node::disconnect(self, session)
    }

    /// The record of a Pusher user's disconnects decides: the hub may carry
    /// one out late, or have got it late (D-251).
    fn remote_disconnect_of(&self, session: &Session, reconnect: bool) -> Option<bool> {
        let identifiers = session.get_identifiers();
        if users::is_signed_in(&identifiers) { self.ended_user(session, &identifiers) } else { Some(reconnect) }
    }

    /// The token taken is the one the message's command uses. A refusal
    /// is logged at debug level; the session counts it as a failed command.
    fn admits_deep_message(&self, session: &Arc<Session>) -> bool {
        let Err(why) = self.charge(session, Bucket::Command) else {
            if self.limits.commands.is_some() {
                session.limits().prepay();
            }
            return true;
        };
        log_debug!(session.logger(), "deeply nested message refused", "reason" => why.text());
        false
    }

    fn clock(&self) -> Option<Arc<dyn Clock>> {
        Some(self.clock.clone())
    }
}

impl Presenter for Node {
    fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
        Node::handle_join(self, stream, msg);
    }

    fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
        Node::handle_leave(self, stream, msg);
    }

    fn handle_announcement(&self, stream: &str, msg: &PresenceEvent, seq: u64) {
        Node::handle_announcement(self, stream, msg, seq);
    }
}

/// The pub/sub side of the node (upstream `pubsub.Handler`, implemented by `*Node`).
impl SubscriberHandler for Node {
    fn broadcast(&self, msg: &StreamMessage) {
        Node::broadcast(self, msg);
    }

    fn execute_remote_command(&self, msg: &RemoteCommandMessage) {
        Node::execute_remote_command(self, msg);
    }

    fn activations(&self) -> Option<Arc<Activations>> {
        Some(self.activations.clone())
    }

    /// The node's broker, when every server reads the same history from it (D-146).
    fn shared_history(&self) -> Option<Arc<dyn Broker>> {
        let broker = self.broker();
        broker.shares_history().then_some(broker)
    }

    /// Counted as a broadcast that failed (D-212).
    fn misrouted(&self) {
        self.metrics.counter_increment(METRICS_UNKNOWN_BROADCAST);
    }
}

/// The node as its broker (the presence announcements) and its pub/sub
/// subscriber hold it: weakly, since the node holds its broker, and through
/// it the subscriber. A node shut down and let go of by its owners is then
/// dropped; until then every call reaches it ([`Node::weak`]).
pub(crate) struct WeakNode(Weak<Node>);

impl Node {
    /// A presence presenter that stops forwarding events when the node is dropped.
    pub fn weak_presenter(self: &Arc<Self>) -> Arc<dyn Presenter> {
        self.weak()
    }

    /// A pub/sub handler that stops forwarding messages when the node is dropped.
    pub fn weak_subscriber_handler(self: &Arc<Self>) -> Arc<dyn SubscriberHandler> {
        self.weak()
    }

    /// The node held weakly, as its broker and its pub/sub subscriber take it
    /// ([`WeakNode`]).
    pub(crate) fn weak(self: &Arc<Self>) -> Arc<WeakNode> {
        Arc::clone(&self.weak)
    }
}

impl WeakNode {
    fn with(&self, f: impl FnOnce(&Node)) {
        if let Some(node) = self.0.upgrade() {
            f(&node);
        }
    }
}

impl Executor for WeakNode {
    fn handle_command(&self, session: &Arc<Session>, msg: &Message) -> Result<(), NodeError> {
        self.0.upgrade().map_or(Ok(()), |node| node.handle_command(session, msg))
    }

    fn disconnect(&self, session: &Arc<Session>) -> Result<(), NodeError> {
        self.0.upgrade().map_or(Ok(()), |node| node.disconnect(session))
    }

    fn is_inline(&self, msg: &Message) -> bool {
        self.0.upgrade().is_some_and(|node| node.is_inline(msg))
    }

    fn clock(&self) -> Option<Arc<dyn Clock>> {
        self.0.upgrade().map(|node| node.clock())
    }

    fn admits_deep_message(&self, session: &Arc<Session>) -> bool {
        self.0.upgrade().is_some_and(|node| node.admits_deep_message(session))
    }

    fn remote_disconnect_of(&self, session: &Session, reconnect: bool) -> Option<bool> {
        self.0.upgrade().map_or(Some(reconnect), |node| node.remote_disconnect_of(session, reconnect))
    }
}

impl Presenter for WeakNode {
    fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
        self.with(|node| node.handle_join(stream, msg));
    }

    fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
        self.with(|node| node.handle_leave(stream, msg));
    }

    fn handle_announcement(&self, stream: &str, msg: &PresenceEvent, seq: u64) {
        self.with(|node| node.handle_announcement(stream, msg, seq));
    }
}

impl SubscriberHandler for WeakNode {
    fn broadcast(&self, msg: &StreamMessage) {
        self.with(|node| node.broadcast(msg));
    }

    fn execute_remote_command(&self, msg: &RemoteCommandMessage) {
        self.with(|node| node.execute_remote_command(msg));
    }

    fn activations(&self) -> Option<Arc<Activations>> {
        self.0.upgrade().and_then(|node| SubscriberHandler::activations(node.as_ref()))
    }

    fn shared_history(&self) -> Option<Arc<dyn Broker>> {
        self.0.upgrade().and_then(|node| SubscriberHandler::shared_history(node.as_ref()))
    }

    fn misrouted(&self) {
        self.with(SubscriberHandler::misrouted);
    }
}

/// Rejects every connection and subscription (upstream `NullController`, used
/// when no RPC is configured).
#[derive(Debug, Default, Clone, Copy)]
pub struct NullController;

/// Upstream `l.With("context", "rpc", "impl", "null")`.
fn null_controller_log() -> Logger {
    Logger::default().with("context", "rpc").with("impl", "null")
}

impl Controller for NullController {
    fn start(&self) -> Result<(), ControllerError> {
        log_info!(null_controller_log(), "no RPC configured");
        Ok(())
    }
    fn shutdown(&self) -> Result<(), ControllerError> {
        Ok(())
    }
    fn authenticate(&self, _sid: &str, _env: Option<&SessionEnv>) -> Outcome<ConnectResult> {
        log_debug!(null_controller_log(), "reject connection");
        Outcome {
            result: Some(ConnectResult {
                status: Status::Failure,
                transmissions: vec![disconnection_message(UNAUTHORIZED_REASON, false)],
                disconnect_interest: -1,
                ..Default::default()
            }),
            error: None,
        }
    }
    fn subscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, channel: &str) -> Outcome<CommandResult> {
        log_debug!(null_controller_log(), "reject subscription", "channel" => channel);
        Outcome {
            result: Some(CommandResult {
                status: Status::Failure,
                transmissions: vec![rejection_message(channel)],
                disconnect_interest: -1,
                ..Default::default()
            }),
            error: None,
        }
    }
    fn unsubscribe(&self, _sid: &str, _env: Option<&SessionEnv>, _ids: &str, _channel: &str) -> Outcome<CommandResult> {
        Outcome { result: None, error: Some(ControllerError::new("not implemented")) }
    }
    fn perform(
        &self,
        _sid: &str,
        _env: Option<&SessionEnv>,
        _ids: &str,
        _channel: &str,
        _data: &str,
    ) -> Outcome<CommandResult> {
        Outcome { result: None, error: Some(ControllerError::new("not implemented")) }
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

#[cfg(test)]
mod tests {
    use super::super::test_support::Fixture;
    use super::*;
    use serde_json::json;

    /// Upstream encodes the presence info struct in field order, nested in the reply.
    #[test]
    fn presence_reply_keeps_go_field_order() {
        let info = PresenceInfo {
            kind: "info".into(),
            total: 1,
            records: vec![PresenceEvent { kind: String::new(), id: "42".into(), info: Some(json!({"name": "Sasha"})) }],
        };
        let mut out = Vec::new();
        PresenceReply { identifier: "chat_1", info: &info }.write_json(&mut out);
        assert_eq!(
            r#"{"type":"presence","identifier":"chat_1","message":{"type":"info","total":1,"records":[{"info":{"name":"Sasha"},"id":"42"}]}}"#,
            String::from_utf8(out).unwrap()
        );

        let mut out = Vec::new();
        let error = PresenceInfo { kind: ERROR_TYPE.into(), ..Default::default() };
        PresenceReply { identifier: "chat_1", info: &error }.write_json(&mut out);
        assert_eq!(
            r#"{"type":"presence","identifier":"chat_1","message":{"type":"error","total":0}}"#,
            String::from_utf8(out).unwrap()
        );
    }

    struct Discard;

    impl Connection for Discard {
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
    }

    /// Deviation D-073: presence info nested deeper than 126 levels is kept as
    /// its JSON text.
    #[test]
    fn deviation_d073_deep_presence_info_is_kept_as_text() {
        use cabby_core::broker::{Config as BrokerConfig, Memory, SystemClock as BrokerClock};

        let node = Node::new(Config::new(), Vec::new());
        let broker = Arc::new(Memory::new(None, None, &BrokerConfig::new(), Arc::new(BrokerClock)));
        node.set_broker(broker.clone());
        let s = Session::new(&node, Arc::new(Discard), "/cable", None, "sid", Vec::new());
        s.subscriptions().add_channel("chat");
        let state = StringMap::from([(PRESENCE_STREAM_STATE.to_owned(), "room".to_owned())]);
        s.update_env(&mut |env| env.merge_channel_state("chat", &state));

        let kept = |depth: usize| {
            let text = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
            let join = format!(r#"{{"command":"join","identifier":"chat","presence":{{"id":"1","info":{text}}}}}"#);
            s.read_message(join.as_bytes()).expect("handled");
            let mut records = broker.presence_info("room", None).expect("presence info").records;
            (text, records.pop().expect("a record").info.expect("info"))
        };
        let (text, info) = kept(126);
        assert_eq!(text, info.to_string());
        for depth in [127, 500] {
            let (text, info) = kept(depth);
            assert_eq!(json!(text), info);
        }
    }

    /// Pins D-117: a session whose Disconnect call panics while the node shuts
    /// down is counted as done, so the shutdown does not wait for its deadline
    /// (10 s here). Before, the panic (caught by the disconnect pool) skipped
    /// the count, and `disconnect_all` waited until the deadline.
    #[test]
    fn deviation_d117_a_panicking_disconnect_does_not_hold_the_shutdown() {
        struct PanickingDisconnect;
        impl Controller for PanickingDisconnect {
            fn start(&self) -> Result<(), ControllerError> {
                Ok(())
            }
            fn shutdown(&self) -> Result<(), ControllerError> {
                Ok(())
            }
            fn authenticate(&self, _: &str, _: Option<&SessionEnv>) -> Outcome<ConnectResult> {
                Outcome { result: None, error: Some(ControllerError::new("not used")) }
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
            fn disconnect(
                &self,
                _: &str,
                _: Option<&SessionEnv>,
                _: &str,
                _: &[String],
            ) -> Result<(), ControllerError> {
                panic!("disconnect failed");
            }
        }

        let node = Node::new(Config::new(), vec![NodeOption::Controller(Arc::new(PanickingDisconnect))]);
        let s = Session::new(&node, Arc::new(Discard), "/cable", None, "sid", Vec::new());
        // As authentication marks it with `--disconnect_mode=always`.
        s.mark_disconnectable(true);
        node.authenticated(&s, "ids");
        assert_eq!(1, node.hub.size());

        let ctx =
            Context { deadline: Some(tokio::time::Instant::now() + Duration::from_secs(10)), ..Context::default() };
        let started = std::time::Instant::now();
        node.shutdown(&ctx).expect("shut down");
        assert!(started.elapsed() < Duration::from_secs(5), "the shutdown took {:?}", started.elapsed());
    }

    /// A connection keeping the text of every frame the session writes.
    #[derive(Default)]
    struct Frames {
        frames: Mutex<Vec<String>>,
        written: Condvar,
    }

    impl Frames {
        /// The presence frames written before the first frame containing
        /// `marker` (waits for it, bounded); takes them and the marker out.
        fn presence_before(&self, marker: &str) -> Vec<String> {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut frames = lock(&self.frames);
            loop {
                if let Some(i) = frames.iter().position(|f| f.contains(marker)) {
                    let taken: Vec<String> = frames.drain(..=i).collect();
                    return taken.into_iter().filter(|f| f.contains(r#""type":"presence""#)).collect();
                }
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "no {marker} within 5 s: {frames:?}");
                frames = self.written.wait_timeout(frames, left).unwrap_or_else(PoisonError::into_inner).0;
            }
        }
    }

    struct Recording(Arc<Frames>);

    impl Connection for Recording {
        fn write(&self, msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
            lock(&self.0.frames).push(String::from_utf8_lossy(msg).into_owned());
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

    /// A single-node pub/sub: what the broker publishes comes back to the node.
    #[derive(Default)]
    struct Loopback(std::sync::OnceLock<Weak<Node>>);

    impl cabby_core::broker::Broadcaster for Loopback {
        fn broadcast(&self, msg: &StreamMessage) {
            if let Some(node) = self.0.get().and_then(Weak::upgrade) {
                node.broadcast(msg);
            }
        }
        fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
        fn subscribe(&self, _stream: &str) {}
        fn unsubscribe(&self, _stream: &str) {}
    }

    /// Pins D-136 at the node: a presence join is not delivered to the session
    /// that joined when it is a Pusher session. An Action Cable session gets its
    /// own join, as in Go, and every other session gets every join. A broadcast
    /// after each join marks the end of what the join sent.
    #[test]
    fn deviation_d136_only_a_pusher_session_misses_its_own_presence_join() {
        use cabby_core::broker::{Config as BrokerConfig, Memory, SystemClock as BrokerClock};

        let node = Node::new(Config::new(), Vec::new());
        let loopback = Arc::new(Loopback::default());
        loopback.0.set(Arc::downgrade(&node)).ok();
        let presenter: Arc<dyn Presenter> = node.clone();
        let broker =
            Arc::new(Memory::new(Some(loopback), Some(presenter), &BrokerConfig::new(), Arc::new(BrokerClock)));
        node.set_broker(broker);
        node.start().expect("start");

        let state = StringMap::from([(PRESENCE_STREAM_STATE.to_owned(), "room".to_owned())]);
        let session = |sid: &str, pusher: bool| {
            let frames = Arc::new(Frames::default());
            let s = Session::new(&node, Arc::new(Recording(frames.clone())), "/cable", None, sid, Vec::new());
            if pusher {
                s.mark_pusher();
            }
            node.authenticated(&s, sid);
            s.subscriptions().add_channel("chat");
            s.update_env(&mut |env| env.merge_channel_state("chat", &state));
            node.hub().subscribe_session(&s, "room", "chat");
            (s, frames)
        };
        let join = |s: &Arc<Session>, user: &str| {
            let msg =
                format!(r#"{{"command":"join","identifier":"chat","presence":{{"id":"{user}","info":"{user}"}}}}"#);
            s.read_message(msg.as_bytes()).expect("handled");
        };
        let marker = |text: &str| {
            node.broadcast(&StreamMessage {
                stream: "room".into(),
                data: json!(text).to_string(),
                ..Default::default()
            });
        };
        let joined = |user: &str| {
            format!(
                r#"{{"type":"presence","identifier":"chat","message":{{"id":"{user}","info":"{user}","type":"join"}}}}"#
            )
        };

        let (_observer, observer) = session("observer", false);
        let (cable, cable_frames) = session("cable", false);
        let (pusher, pusher_frames) = session("pusher", true);

        join(&cable, "cable-user");
        marker("after-cable");
        for frames in [&observer, &cable_frames, &pusher_frames] {
            assert_eq!(vec![joined("cable-user")], frames.presence_before("after-cable"));
        }

        join(&pusher, "pusher-user");
        marker("after-pusher");
        assert_eq!(vec![joined("pusher-user")], observer.presence_before("after-pusher"));
        assert_eq!(vec![joined("pusher-user")], cable_frames.presence_before("after-pusher"));
        assert_eq!(Vec::<String>::new(), pusher_frames.presence_before("after-pusher"));
    }

    /// Deviation D-016: `goroutines_num` and `mem_sys_bytes` report the process's
    /// OS threads and resident memory.
    #[test]
    fn deviation_d016_process_stats_report_threads_and_resident_memory() {
        let (threads, memory) = process_stats();
        if cfg!(target_os = "linux") {
            assert!(threads >= 1, "threads: {threads}");
            assert!(memory > 0, "memory: {memory}");
        }
    }

    /// Deviation D-051: the batch broadcast debug record lists the messages (Go
    /// prints the addresses of the decoded elements, `&[0xc000… 0xc000…]`).
    #[test]
    fn deviation_d051_batch_broadcast_record_lists_the_messages() {
        let batch = vec![
            StreamMessage { stream: "a".into(), data: "1".into(), ..Default::default() },
            StreamMessage { stream: "b".into(), data: "\"x\"".into(), ..Default::default() },
        ];
        assert_eq!("[[stream=a data=1] [stream=b data=\"x\"]]", batch_log_value(&batch).to_string());
    }

    /// Pins D-178: a subscription that would stream from a stream the pub/sub
    /// subscriber cannot carry is rejected, as the application rejects one;
    /// the NATS subscriber refuses subject patterns, reserved subjects and the
    /// subjects of the internal channel and of the NATS broadcaster. Other
    /// streams are confirmed.
    #[test]
    fn deviation_d178_streams_pubsub_cannot_carry_reject_the_subscription() {
        let f = Fixture::new();
        let config = crate::pubsub::NatsConfig::new();
        let nats = crate::pubsub::NatsSubscriber::new(f.node.weak(), &config).unwrap().with_broadcast_channel("bcast");
        f.node.set_subscriber(Arc::new(nats));
        let s = f.session("s1");
        let subscribe = |stream: &str| {
            // Active at once: the subscription does not wait for pub/sub (D-105).
            f.pubsub.deliver(stream);
            let msg = Message { command: "subscribe".into(), identifier: stream.to_owned(), ..Default::default() };
            f.node.subscribe(&s, &msg).unwrap().expect("a result")
        };

        let refused = ["chat.>", "$JS.API.INFO", config.channel.as_str(), "bcast"];
        for stream in refused {
            let res = subscribe(stream);
            assert_eq!(Status::Failure, res.status, "{stream}");
            assert_eq!(vec![rejection_message(stream)], res.transmissions, "{stream}");
            assert!(!s.subscriptions().has_channel(stream), "{stream}");
            assert_eq!(0, f.pubsub.subscribe_calls(stream), "{stream}");
        }
        // The default broadcaster subject is a stream like any other when the
        // broadcaster reads another one.
        let confirmed = ["chat.1", crate::broadcast::LEGACY_CHANNEL];
        for stream in confirmed {
            assert_eq!(Status::Success, subscribe(stream).status, "{stream}");
            assert_eq!(1, f.pubsub.subscribe_calls(stream), "{stream}");
        }

        let frames: Vec<String> = refused
            .iter()
            .map(|id| format!("reject_subscription:{id}"))
            .chain(confirmed.iter().map(|id| format!("confirm_subscription:{id}")))
            .collect();
        let conn = f.conn("s1");
        // Frames are written on the session's own thread.
        conn.wait_frames(frames.len());
        assert_eq!(frames, conn.frames());
    }

    /// A second node on the same registry starts its counters again, and both
    /// nodes count in the ones that are exposed.
    #[test]
    fn nodes_sharing_a_registry_count_in_it() {
        let f = Fixture::new();
        let msg = StreamMessage { stream: "s".into(), data: "1".into(), ..Default::default() };
        f.node.broadcast(&msg);
        let counted = || f.metrics.counter(METRICS_BROADCAST_MSG).unwrap().value();
        assert_eq!(1, counted());
        let second = Node::new(Config::new(), vec![NodeOption::Instrumenter(f.metrics.clone())]);
        assert_eq!(0, counted());
        f.node.broadcast(&msg);
        second.broadcast(&msg);
        assert_eq!(2, counted());
        second.shutdown(&Context::default()).unwrap();
    }

    /// The counters that a node and its sessions keep at hand are still the
    /// exposed ones after they are registered again with another help text.
    #[test]
    fn kept_counters_stay_exposed_when_described_anew() {
        const KEPT: [&str; 6] = [
            METRICS_PUBLICATIONS,
            METRICS_BROADCAST_MSG,
            METRICS_SENT_MSG,
            METRICS_DATA_SENT,
            METRICS_RECEIVED_MSG,
            METRICS_DATA_RECEIVED,
        ];
        let f = Fixture::new();
        let session = f.session("1");
        let counted = || KEPT.map(|name| f.metrics.counter(name).unwrap().value());
        let count_in_all = || {
            let msg = StreamMessage { stream: "s".into(), data: "1".into(), ..Default::default() };
            f.node.publish_broadcast(PubSubMessage::Stream(msg.clone())).unwrap();
            f.node.broadcast(&msg);
            session.read_message(br#"{"command":"pong"}"#).unwrap();
            session.send_json_transmission("{}");
            // Frames are written, and counted, on another thread.
            let deadline = Instant::now() + Duration::from_secs(5);
            while counted().contains(&0) {
                assert!(Instant::now() < deadline, "not all counted: {:?}", counted());
                std::thread::yield_now();
            }
        };
        count_in_all();
        let before = counted();
        for name in KEPT {
            f.metrics.register_counter(name, "Described anew");
        }
        assert_eq!([0; KEPT.len()], counted());
        count_in_all();
        assert_eq!(before, counted());
    }

    #[test]
    fn null_controller_rejects() {
        let c = NullController;
        let auth = c.authenticate("sid", None).result.unwrap();
        assert_eq!(Status::Failure, auth.status);
        assert_eq!(
            vec![r#"{"type":"disconnect","reason":"unauthorized","reconnect":false}"#.to_owned()],
            auth.transmissions
        );
        assert_eq!(-1, auth.disconnect_interest);

        let sub = c.subscribe("sid", None, "", "chat").result.unwrap();
        assert_eq!(Status::Failure, sub.status);
        assert_eq!(vec![rejection_message("chat")], sub.transmissions);

        assert_eq!(Some(ControllerError::new("not implemented")), c.perform("sid", None, "", "chat", "").error);
        assert_eq!(Some(ControllerError::new("not implemented")), c.unsubscribe("sid", None, "", "chat").error);
    }
}
