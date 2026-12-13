//! The node itself (upstream `node/node.go` and `node/controller.go`) and its
//! time abstraction.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

use super::call_context::with_close_context;
use super::disconnect_queue::{InFlight, context_done};
use super::probe::{
    Awaiting, PROBE_ACK_TIMEOUT, PROBE_CHECK_COMMAND, PROBE_CHECK_WINDOW, PROBE_COMMAND, PROBE_HOLDOFF_FLOOR,
    PROBE_MARGIN, PROBE_POLL, PROBE_REPLY_COMMAND, PROBE_TIMEOUT, PROBE_WAITING_COMMAND, Probe, ProbeAnswer,
    ProbeChecks, ProbeReply, ProbeRequest, ProbeState, SERVER_COMMANDS, decode,
};
use super::revocations::{self, Revocations};
use super::session::{CacheEntryIn, EntryState, NOT_RECOVERABLE, decode_cache_entry, go_value_text, random_below};
use super::touches::Touches;
use super::*;
use crate::cli::SubscriberHandler;
use crate::metrics::{Instrumenter, NoopMetrics};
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
/// callbacks on a worker pool (see the `clock` module).
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn after(&self, delay: Duration, f: Box<dyn FnOnce() + Send>) -> Box<dyn Timer> {
        super::clock::after(delay, f)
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
    Undecodable(String),
    Unrecoverable,
    /// Its identifiers were disconnected remotely since (D-084).
    Revoked,
    /// The broker's revocations could not be read (D-084): the session is
    /// authenticated instead.
    RevocationStore(String),
    /// It is still connected, to the server run `run` (its entry's `live`),
    /// with the identifiers `ids`, authenticated at `authenticated_at`.
    Connected {
        run: String,
        ids: String,
        authenticated_at: Option<i64>,
    },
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
            Unrestored::Undecodable(e) => log_error!(s.logger(), failed, "old_sid" => prev_sid, "error" => e.as_str()),
            Unrestored::Unrecoverable => {
                log_error!(s.logger(), failed, "old_sid" => prev_sid, "error" => NOT_RECOVERABLE);
            }
            Unrestored::Revoked => {
                log_debug!(s.logger(), "session not restored: disconnected remotely", "old_sid" => prev_sid);
            }
            Unrestored::RevocationStore(e) => {
                log_warn!(s.logger(), "session not restored: failed to read remote disconnects from the broker",
                    "old_sid" => prev_sid, "error" => e.as_str());
            }
            Unrestored::Connected { .. } => {
                log_debug!(s.logger(), "session not restored: still connected", "old_sid" => prev_sid);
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

/// How long a restore waits, before each further try, for a session whose
/// entry still says it is connected: one disconnecting at that moment writes
/// its entry again within a broker round trip. 100 ms in all; then, while a
/// probe of the session is pending (D-195), every [`PROBE_POLL`].
const RELEASE_WAITS: [Duration; 3] = [Duration::from_millis(10), Duration::from_millis(30), Duration::from_millis(60)];

/// A restore's wait for a session found connected ([`Node::await_release`]).
struct ReleaseWait<'a> {
    waits: std::slice::Iter<'static, Duration>,
    /// The probe of the session, once asked for.
    probing: Option<Probing<'a>>,
    /// Until when (the node's clock) a probe may release the session.
    until: Option<Instant>,
    /// Until when (the node's clock) another server must confirm the probe.
    ack_until: Option<Instant>,
    /// The session was seen gone: the release waits started again.
    gone: bool,
}

/// How a session found connected is probed (D-195).
enum Probing<'a> {
    /// By this server, or (asked through pub/sub) by the server it is
    /// connected to; this restore is the one that waits for it.
    Probe { probe: Arc<Probe>, _waiter: ProbeWaiter<'a> },
    /// It cannot be probed: its transport does not answer pings, or it is no
    /// longer in the hub (leaving).
    Not,
}

/// A probe asked of another server for a restore: the attempt its replies
/// name, and the probe they settle.
#[derive(Clone)]
struct RemoteProbe {
    attempt: u64,
    probe: Arc<Probe>,
}

/// The restore that waits for the probe of a session (one per session):
/// [`Node::probing`] names it until it ends. When it ends, however it does,
/// the probe is settled: one not yet settled, the session stays (the probe
/// can no longer disconnect it), unless restores on other servers asked for
/// the probe too: it goes on for them ([`Probe::release`]).
struct ProbeWaiter<'a> {
    node: &'a Node,
    sid: String,
    probe: Arc<Probe>,
}

impl Drop for ProbeWaiter<'_> {
    fn drop(&mut self) {
        // Before another restore here may join the probe: that one awaits it.
        let mut probing = lock(&self.node.probing);
        probing.remove(&self.sid);
        self.probe.leave_here();
        drop(probing);
        self.probe.release();
    }
}

/// How long after a failed write of a disconnected session's entry (the
/// write that releases it for a restore) the node writes it again; the
/// delay doubles after each failure, while the next try falls within the
/// sessions TTL of the disconnect (the entry has expired by then).
const RELEASE_RETRY: Duration = Duration::from_secs(1);

/// Characters of [`Node::instance`]: 96 random bits.
const INSTANCE_LENGTH: usize = 16;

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

fn read<T: Clone>(l: &RwLock<T>) -> T {
    l.read().unwrap_or_else(PoisonError::into_inner).clone()
}

fn replace<T>(l: &RwLock<T>, v: T) {
    *l.write().unwrap_or_else(PoisonError::into_inner) = v;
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
    /// Names this run of the server in the cache entries of its connected
    /// sessions (random, made at start; see [`Node::instance`]).
    instance: String,
    /// Upstream `n.log`: the runner's logger with `context=node`.
    log: Logger,
    config: Config,
    metrics: Arc<dyn Instrumenter>,
    clock: Arc<dyn Clock>,
    hub: Hub,
    broker: RwLock<Arc<dyn Broker>>,
    /// The pub/sub subscriber, asked which streams it cannot carry (D-178).
    /// Set only for the pub/sub that refuses streams (Redis, NATS).
    subscriber: OnceLock<Arc<dyn PubSubSubscriber>>,
    controller: RwLock<Arc<dyn Controller>>,
    disconnector: RwLock<Option<Arc<dyn Disconnector>>>,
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
    /// Pub/sub subscriptions not active yet (D-105).
    activations: Arc<Activations>,
    /// Identifiers disconnected remotely: their earlier sessions are not
    /// restored or written to the cache (D-084).
    revocations: Revocations,
    /// The numbered presence announcements delivered to the node's sessions
    /// (D-143): a copy or an older one of the same member is dropped.
    delivered_presence: DeliveredPresence,
    /// How long cache entries live (milliseconds; see [`Node::set_sessions_ttl`]).
    sessions_ttl_ms: AtomicU64,
    /// Session cache touches waiting for the sender thread.
    touches: Touches,
    /// The sessions restores wait for a probe of, by session ID (D-195): one
    /// restore per session waits. With the probe when another server makes
    /// it: only those take replies, and only the attempt's own.
    probing: Mutex<HashMap<String, Option<RemoteProbe>>>,
    /// The last attempt number of a restore that asked another server for a
    /// probe.
    probe_attempts: AtomicU64,
    /// The questions to other servers' restores this server awaits answers
    /// to before it disconnects a session probed for them.
    probe_checks: Arc<ProbeChecks>,
    /// The limits of each client connection (D-200).
    limits: Limits,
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
        for opt in opts {
            match opt {
                NodeOption::Controller(c) => controller = c,
                NodeOption::Instrumenter(i) => metrics = Some(i),
                NodeOption::Id(v) => id = v,
                NodeOption::Clock(c) => clock = c,
                NodeOption::Limits(l) => limits = l,
            }
        }

        let log = Logger::default().with("context", "node");
        let hub = Hub::with_logger(config.hub_gopool_size.max(0) as usize, &log);
        let touches_log = log.clone();

        let registered = metrics.is_some();
        let node = Arc::new(Node {
            id,
            instance: cabby_core::utils::nanoid(INSTANCE_LENGTH),
            log,
            config,
            metrics: metrics.unwrap_or_else(|| Arc::new(NoopMetrics)),
            probe_checks: Arc::new(ProbeChecks::new(clock.clone())),
            clock,
            hub,
            broker: RwLock::new(Arc::new(UnsetBroker)),
            subscriber: OnceLock::new(),
            controller: RwLock::new(controller),
            disconnector: RwLock::new(None),
            lifecycle: Mutex::new(Lifecycle::default()),
            lifecycle_changed: Condvar::new(),
            draining: InFlight::default(),
            drain_left: Mutex::default(),
            pusher_channel_reserved: AtomicBool::new(false),
            activations: Arc::new(Activations::new()),
            revocations: Revocations::new(),
            delivered_presence: DeliveredPresence::default(),
            sessions_ttl_ms: AtomicU64::new(
                u64::try_from(cabby_core::broker::Config::new().sessions_ttl).unwrap_or(0).saturating_mul(1000),
            ),
            touches: Touches::new(touches_log),
            probing: Mutex::new(HashMap::new()),
            probe_attempts: AtomicU64::new(0),
            limits,
        });

        if registered {
            node.register_metrics();
        }
        node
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
        let queued = read(&self.disconnector).map_or(0, |d| d.size());
        self.metrics.gauge_set(METRICS_DISCONNECT_QUEUE, queued as u64);
    }

    fn register_metrics(&self) {
        let m = &self.metrics;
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

        // The drain's sessions left to detach are still in the hub.
        let active = self.hub.size();
        if active > 0 {
            log_info!(self.log, "closing active connections", "num" => active);
            self.disconnect_all(ctx);
        }
        self.hub.shutdown();

        if let Some(d) = read(&self.disconnector)
            && let Err(e) = d.shutdown(ctx)
        {
            log_warn!(self.log, "failed to shutdown disconnector gracefully", "error" => e.0);
        }
        // After the queue, which holds the oldest sessions.
        if !self.draining.wait(ctx) {
            log_warn!(self.log, "terminated while finishing the drain's disconnects");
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
    fn disconnect_all(&self, ctx: &Context) {
        let closing = InFlight::default();
        // Counted before any is scheduled, so the wait below covers them all.
        // The open sessions first, then the drain's sessions left, which are
        // closed already: they are detached.
        let left = std::mem::take(&mut *lock(&self.drain_left));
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

    fn controller(&self) -> Arc<dyn Controller> {
        read(&self.controller)
    }

    pub fn set_disconnector(&self, d: Arc<dyn Disconnector>) {
        replace(&self.disconnector, Some(d));
    }

    pub fn set_broker(&self, b: Arc<dyn Broker>) {
        replace(&self.broker, b);
    }

    /// The pub/sub subscriber whose refused streams reject subscriptions
    /// (D-178); set once, for a pub/sub that refuses streams.
    pub fn set_subscriber(&self, s: Arc<dyn PubSubSubscriber>) {
        let _ = self.subscriber.set(s);
    }

    /// Replaces the controller (upstream tests assign the unexported `controller` field).
    pub fn set_controller(&self, c: Arc<dyn Controller>) {
        replace(&self.controller, c);
    }

    pub fn instrumenter(&self) -> Arc<dyn Instrumenter> {
        self.metrics.clone()
    }

    /// The node's broker (upstream unexported field `broker`).
    pub fn broker(&self) -> Arc<dyn Broker> {
        read(&self.broker)
    }

    /// The node's hub (upstream unexported field `hub`).
    pub fn hub(&self) -> &Hub {
        &self.hub
    }

    /// The node's disconnector (upstream unexported field `disconnector`); a
    /// no-op one until [`Node::set_disconnector`].
    pub fn disconnector(&self) -> Arc<dyn Disconnector> {
        read(&self.disconnector).unwrap_or_else(|| Arc::new(NoopDisconnectQueue))
    }

    pub fn is_shutting_down(&self) -> bool {
        lock(&self.lifecycle).closed
    }

    /// [`Node::handle_broadcast`] of the JSON of `msg`, without writing and
    /// parsing it: a message with a stream is what that JSON decodes to; one
    /// without goes the JSON way (it is not a stream message).
    pub fn handle_stream_message(&self, msg: StreamMessage) -> Result<(), NodeError> {
        if msg.stream.is_empty() {
            return self.handle_broadcast(&cabby_core::gojson::to_vec(&msg));
        }
        self.metrics.counter_increment(METRICS_PUBLICATIONS);
        log_debug!(self.log, "handle broadcast message", "payload" => msg.log_value());
        self.broker().handle_broadcast(&msg).map_err(broker_error)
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
    pub fn handle_acknowledged_broadcast(&self, raw: &[u8]) -> Result<(), Undelivered> {
        let Some(msg) = self.parse_broadcast(raw) else { return Ok(()) };
        let not_kept = match &msg {
            PubSubMessage::RemoteCommand(c) if c.command == "disconnect" => {
                c.to_remote_disconnect_message().ok().filter(|d| !d.identifier.is_empty()).and_then(|d| {
                    keep_revocation(&*self.broker(), &*self.metrics, &d.identifier, self.clock.unix_micros()).err()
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

    /// An application broadcast, parsed: `None` when it cannot be (counted
    /// and logged) or is a command only servers send.
    fn parse_broadcast(&self, raw: &[u8]) -> Option<PubSubMessage> {
        let msg = match pub_sub_message_from_json(raw) {
            Ok(msg) => msg,
            Err(e) => {
                self.metrics.counter_increment(METRICS_UNKNOWN_BROADCAST);
                log_warn!(self.log, "failed to parse pubsub message",
                    "data" => compact_value_bytes(raw).log_value(), "error" => e.to_string());
                return None;
            }
        };
        match &msg {
            PubSubMessage::RemoteCommand(c) if self.refuses_from_application(c) => None,
            _ => Some(msg),
        }
    }

    /// Passes a parsed application broadcast to the broker.
    fn publish_broadcast(&self, msg: PubSubMessage) -> Result<(), NodeError> {
        self.metrics.counter_increment(METRICS_PUBLICATIONS);

        let broker = self.broker();
        match msg {
            PubSubMessage::Stream(m) => {
                log_debug!(self.log, "handle broadcast message", "payload" => m.log_value());
                broker.handle_broadcast(&m).map_err(broker_error)
            }
            PubSubMessage::Batch(batch) => {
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
                self.metrics.counter_increment(METRICS_UNKNOWN_BROADCAST);
                log_warn!(self.log, "failed to parse pubsub message",
                    "data" => compact_value_bytes(raw).log_value(), "error" => e.to_string());
            }
            Ok(PubSubMessage::Stream(m)) => self.broadcast(&m),
            Ok(PubSubMessage::Batch(batch)) => batch.iter().for_each(|m| self.broadcast(m)),
            Ok(PubSubMessage::RemoteCommand(c)) if self.refuses_from_application(&c) => {}
            Ok(PubSubMessage::RemoteCommand(c)) => self.execute_remote_command(&c),
        }
    }

    /// Whether `cmd`, a broadcast of the application's, is a command only
    /// servers send one another ([`SERVER_COMMANDS`]): it is dropped, and
    /// counted as a broadcast that failed (only).
    fn refuses_from_application(&self, cmd: &RemoteCommandMessage) -> bool {
        if !SERVER_COMMANDS.contains(&cmd.command.as_str()) {
            return false;
        }
        self.metrics.counter_increment(METRICS_UNKNOWN_BROADCAST);
        log_warn!(self.log, "dropped a broadcast command that only servers send", "command" => cmd.log_value());
        true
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

    /// This run of the server: the cache entry of a session connected to it
    /// says so, until the session's disconnect writes it again.
    pub(super) fn instance(&self) -> &str {
        &self.instance
    }

    pub fn lookup_session(&self, identifiers: &str) -> Option<Arc<Session>> {
        self.hub.find_by_identifier(identifiers)
    }

    /// Runs `write` (a commit or touch of the session's cache entry) only for
    /// sessions that the application authenticated, or that were restored
    /// (D-083; AnyCable 1.6.22 does not write a failure result either). A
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
    /// skipped: its disconnect touches the entry itself, as a keepalive timer
    /// does nothing for a closed session.
    pub(super) fn touch_sessions(&self, sessions: &[Arc<Session>]) -> Result<(), TouchFailures> {
        let (sids, caches): (Vec<String>, Vec<CacheWrite>) = sessions
            .iter()
            .filter(|s| !s.is_closed())
            .filter_map(|s| self.cache_write(s).map(|cache| (s.get_id(), cache)))
            .unzip();
        if sids.is_empty() {
            return Ok(());
        }
        let touched = self.broker().touch_sessions(&sids);
        caches.iter().for_each(|cache| self.cache_written(cache));
        touched
    }

    /// Writes the session's cache entry, unless its disconnect has written
    /// it already ([`Session::cache_entry`]).
    fn commit_session(&self, s: &Arc<Session>) {
        let entry = s.cache_entry();
        if *entry == EntryState::Held {
            self.write_entry(s);
        }
    }

    /// Writes the session's cache entry when it may
    /// ([`Node::write_session_cache`]); false when the broker failed. The
    /// caller holds [`Session::cache_entry`].
    fn write_entry(&self, s: &Session) -> bool {
        let mut written = true;
        self.write_session_cache(s, || {
            if let Err(e) = self.broker().commit_session(&s.get_id(), s) {
                log_error!(s.logger(), "failed to persist session in cache", "error" => e.message);
                written = false;
            }
        });
        written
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
            with_close_context(s.close_context(), || self.controller().authenticate(&s.get_id(), Some(&env)));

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
            s.disconnect_for(DisconnectReason::AuthFailed, "Auth Error", CLOSE_INTERNAL_SERVER_ERR);
            return Err(decorate(&err, "failed to authenticate".into()));
        }
        let Some(res) = result else { return Ok(None) };

        let authenticated = res.status == Status::Success;
        let disconnect_after = !authenticated && disconnect_on_failure;
        if !authenticated {
            if res.status == Status::Failure {
                self.metrics.counter_increment(METRICS_FAILED_AUTHS);
            }
            if disconnect_after {
                // Before the reply's transmissions, whose writes may fail too.
                s.note_disconnect_reason(DisconnectReason::AuthFailed);
            }
        }

        self.handle_call_reply(s, res.cstate.as_ref(), &res.broadcasts, &res.transmissions);
        // A session the application did not authenticate has no Disconnect
        // interest (in the `auto` mode), as in AnyCable 1.6.22.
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
                self.authenticated_since(s, &res.identifier, started);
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
        self.authenticated_since(s, identifiers, self.clock.unix_micros());
    }

    fn authenticated_since(&self, s: &Arc<Session>, identifiers: &str, at: i64) {
        let _reg = s.registration();
        if s.is_closed() {
            return;
        }
        s.set_identifiers(identifiers);
        s.mark_authenticated(Some(at));
        if !s.is_inactive() {
            self.hub.add_session(s.clone());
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
        let restored = self.restore_from_cache(s, prev_sid);
        if restored {
            self.metrics.counter_increment(METRICS_RESTORED_SESSIONS);
        } else if !s.is_closed() {
            self.metrics.counter_increment(METRICS_FAILED_RESTORES);
        }
        restored
    }

    /// The entry of a previous session, when it can be restored now: not
    /// marked unrecoverable, not of identifiers disconnected remotely since
    /// (D-084; by the node's own record, the broker's is asked next,
    /// [`Node::check_broker_revocations`]), holding no stream the pub/sub refuses (D-178, D-194; such an
    /// entry never can be, so it is checked before the session's connection),
    /// and not of a session still connected. A session connected to
    /// this server says so in its entry until its disconnect writes it
    /// again; with a broker that every server shares, so does a session
    /// connected to another server (and the entries of a server stopped
    /// without disconnecting its sessions, until they expire). With a broker
    /// of the server's own, an entry that names another run of the server is
    /// from before a restart.
    fn restorable(&self, broker: &dyn Broker, mut entry: CacheEntryIn) -> Result<CacheEntryIn, Unrestored> {
        if entry.unrecoverable {
            return Err(Unrestored::Unrecoverable);
        }
        if self.revocations.refuses(&entry.ids, entry.authenticated_at, self.clock.now()) {
            return Err(Unrestored::Revoked);
        }
        // The client subscribes again, and is told of the refusal.
        if let Some((stream, reason)) =
            entry.streams().find_map(|stream| self.stream_refusal(stream).map(|reason| (stream, reason)))
        {
            return Err(Unrestored::RefusedStream(stream.to_owned(), reason));
        }
        if let Some(run) = entry.live.take_if(|run| *run == self.instance || broker.shares_history()) {
            return Err(Unrestored::Connected { run, ids: entry.ids, authenticated_at: entry.authenticated_at });
        }
        Ok(entry)
    }

    /// Takes the entry of `prev_sid` from the cache when it can be restored
    /// ([`Node::restorable`]), and returns it with what was stored; one that
    /// cannot stays as it is (for its session, while that is still
    /// connected).
    fn take_restorable(&self, broker: &dyn Broker, prev_sid: &str) -> Result<(CacheEntryIn, Vec<u8>), Unrestored> {
        let mut verdict = None;
        let taken = broker
            .take_session(prev_sid, &mut |data| {
                let checked = decode_cache_entry(data)
                    .map_err(|e| Unrestored::Undecodable(e.0))
                    .and_then(|entry| self.restorable(broker, entry));
                let take = checked.is_ok();
                verdict = Some(checked);
                take
            })
            .map_err(|e| match e.message.as_str() {
                SESSION_KEPT_CHANGING => Unrestored::KeptChanging,
                _ => Unrestored::FetchFailed(e.message),
            })?;
        match (taken, verdict) {
            (Some(data), Some(checked)) => checked.map(|entry| (entry, data)),
            (None, Some(Err(refusal))) => Err(refusal),
            // Nothing cached, or taken by another restore meanwhile.
            _ => Err(Unrestored::NotFound),
        }
    }

    /// `taken` (what [`Node::take_restorable`] found), unless the broker's
    /// revocations refuse it (D-084): the node's own record did not, and the
    /// broker keeps those of every server, across restarts. Asked before an
    /// entry taken is restored and before a session found connected is
    /// probed, so that a refused restore never disconnects a session; asked
    /// again after a wait (a probe, a promise), for a remote disconnect sent
    /// meanwhile to another server. A broker that cannot answer refuses: the
    /// client is authenticated instead. An entry taken stays taken: its
    /// client gets a new session.
    fn check_broker_revocations(
        &self,
        broker: &dyn Broker,
        taken: Result<(CacheEntryIn, Vec<u8>), Unrestored>,
    ) -> Result<(CacheEntryIn, Vec<u8>), Unrestored> {
        let (ids, authenticated_at) = match &taken {
            Ok((entry, _)) => (&entry.ids, entry.authenticated_at),
            Err(Unrestored::Connected { ids, authenticated_at, .. }) => (ids, *authenticated_at),
            Err(_) => return taken,
        };
        // The later of the two times decides: the node's own did not refuse.
        match broker.revoked_at(ids) {
            Err(e) => Err(Unrestored::RevocationStore(e.message)),
            Ok(Some(at)) if revocations::covers(at, authenticated_at) => Err(Unrestored::Revoked),
            Ok(_) => taken,
        }
    }

    /// Welcomes the restored session `s` if it is still open; returns
    /// whether it did. Decided, and the welcome queued, under its entry's
    /// lock, so that its disconnect comes after a welcome, never instead of
    /// one: after it, the disconnect writes the entry; before it, it finds
    /// the restore given back (see [`Node::restore_from_cache`]) and the
    /// session closed, so no welcome follows. Nothing on a frame's way to
    /// the connection takes that lock again: a disconnect it starts (a slow
    /// client, a failed write) runs on another thread. A welcome its queue
    /// refuses (a client too slow, a connection that failed) is not one: the
    /// session closes, and leaves no entry under the id its client never got.
    fn welcomes(&self, s: &Session) -> bool {
        let mut entry = s.cache_entry();
        if !s.is_closed()
            && s.send_taken(&Reply {
                kind: WELCOME_TYPE.to_owned(),
                sid: s.get_id(),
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

    /// Gives back what a restore took, for a client that left before it was
    /// welcomed under its new id: the entry, written again under its
    /// session id `prev_sid` (an entry of identifiers disconnected remotely
    /// meanwhile stays taken, D-084), and the `presence` it moved to the new
    /// id (D-143). The client comes back with the same id.
    fn put_back(
        &self,
        s: &Session,
        broker: &dyn Broker,
        prev_sid: &str,
        cache: CacheWrite,
        data: Vec<u8>,
        presence: &[String],
    ) {
        log_debug!(s.logger(), "skip restore result: closed");
        self.write_cache_as(self.writable(cache), || {
            if let Err(e) = broker.commit_session(prev_sid, &data) {
                log_error!(s.logger(), "failed to put session back in cache", "old_sid" => prev_sid, "error" => e.message);
            }
        });
        if !presence.is_empty()
            && let Err(e) = broker.restore_presence(&s.get_id(), prev_sid, presence)
        {
            log_debug!(s.logger(), "failed to put presence back", "old_sid" => prev_sid, "error" => e.message);
        }
    }

    /// Waits before a restore takes the entry of `sid`, found connected to
    /// the server run `run`, again; `false` when it does not: the session
    /// stays connected. Its client may have closed and come back at once,
    /// before the session's disconnect wrote its entry again
    /// ([`RELEASE_WAITS`]); or its connection may be gone without the server
    /// knowing yet (a client that moved to another network): the session is
    /// probed (D-195), and a session whose client does not answer is
    /// disconnected, which writes its entry again. The restore tries again
    /// until the probe's timeout and [`PROBE_MARGIN`] have passed, and ends
    /// once the session stays (it answered, or the probe could not tell), or
    /// when the server it is connected to does not confirm the probe within
    /// [`PROBE_ACK_TIMEOUT`]. Another restore of a session probed for one
    /// ends at once. Each wait gives the command pool seat up, as a broker
    /// wait does (D-036).
    fn await_release<'a>(
        &'a self,
        release: &mut ReleaseWait<'a>,
        broker: &dyn Broker,
        sid: &str,
        run: &str,
        ids: &str,
    ) -> bool {
        if release.probing.is_none() {
            let now = self.clock.now();
            let Some(probing) = self.probe_connected(broker, sid, run, ids) else { return false };
            if let Probing::Probe { probe, .. } = &probing {
                release.until = Some(now + PROBE_TIMEOUT + PROBE_MARGIN);
                release.ack_until = (probe.state() == ProbeState::Asked).then(|| now + PROBE_ACK_TIMEOUT);
            }
            release.probing = Some(probing);
        }
        let probe = match &release.probing {
            Some(Probing::Probe { probe, .. }) => Some(probe.clone()),
            _ => None,
        };
        let now = self.clock.now();
        let left = |until: Option<Instant>| until.map(|until| until.saturating_duration_since(now));
        // Stopping settles the probe as the session staying, unless the session
        // went first or the restore promised another server to wait longer.
        let give_up = || probe.as_ref().is_none_or(|probe| probe.give_up(now));
        let state = probe.as_ref().map(|probe| probe.state());
        // Until when it tries: the probe's time, or longer if it promised so.
        let until = release.until.max(probe.as_ref().and_then(|probe| probe.held_until()));
        match state {
            Some(ProbeState::Stays) => return false,
            Some(ProbeState::Asked) if left(release.ack_until).is_some_and(|left| left.is_zero()) && give_up() => {
                return false;
            }
            // Its disconnect writes the entry within a broker round trip.
            Some(ProbeState::Gone) if !release.gone => {
                release.gone = true;
                release.waits = RELEASE_WAITS.iter();
            }
            _ => {}
        }
        let mut pause = match release.waits.next() {
            Some(pause) => *pause,
            None => match left(until).filter(|left| !left.is_zero()) {
                // The last try comes when the probe's time is up.
                Some(left) => left.min(PROBE_POLL),
                None if release.gone || give_up() => return false,
                // The session went as the time ran out.
                None => {
                    release.gone = true;
                    release.waits = RELEASE_WAITS.iter();
                    *release.waits.next().expect("release waits")
                }
            },
        };
        // Not past the time to confirm: once it has passed, the restore polls
        // as when it waits for the entry, never without pause.
        if probe.as_ref().is_some_and(|probe| probe.state() == ProbeState::Asked)
            && let Some(left) = left(release.ack_until).filter(|left| !left.is_zero())
        {
            pause = pause.min(left);
        }
        match (probe, state) {
            (Some(probe), Some(from)) => {
                cabby_core::utils::blocking::wait(|| probe.wait_change(from, pause)) != ProbeState::Stays
            }
            _ => {
                cabby_core::utils::blocking::wait(|| std::thread::sleep(pause));
                true
            }
        }
    }

    /// Waits before a restore that promised another server to wait for the
    /// disconnect of a session it probed ([`Probe::hold`]) tries again;
    /// `false` once the promise has run out (or there is none), or the
    /// session stays.
    fn await_promise(&self, release: &ReleaseWait<'_>) -> bool {
        let Some(Probing::Probe { probe, .. }) = &release.probing else { return false };
        let state = probe.state();
        let left = probe.held_until().map(|until| until.saturating_duration_since(self.clock.now()));
        match left.filter(|left| !left.is_zero()) {
            Some(left) if state != ProbeState::Stays => {
                cabby_core::utils::blocking::wait(|| probe.wait_change(state, left.min(PROBE_POLL)))
                    != ProbeState::Stays
            }
            _ => false,
        }
    }

    /// Probes the session `sid`, found connected to the server run `run`
    /// (D-195): this server pings it when it is connected here; otherwise
    /// (a broker that every server shares) the server it is connected to is
    /// asked to, with a [`PROBE_COMMAND`]. `None` when another restore waits
    /// for a probe of the session already.
    fn probe_connected(&self, broker: &dyn Broker, sid: &str, run: &str, ids: &str) -> Option<Probing<'_>> {
        let mut probing = lock(&self.probing);
        if probing.contains_key(sid) {
            return None;
        }
        let remote = (run != self.instance).then(|| RemoteProbe {
            attempt: self.probe_attempts.fetch_add(1, Ordering::Relaxed) + 1,
            probe: Arc::new(Probe::new(ProbeState::Asked)),
        });
        let probe = match &remote {
            Some(remote) => remote.probe.clone(),
            None => match self
                .hub
                .find_session(ids, sid)
                .and_then(|s| s.probe(PROBE_TIMEOUT, self.probe_holdoff(), Some(Awaiting::Here)))
            {
                Some(probe) => probe,
                None => return Some(Probing::Not),
            },
        };
        let request = remote.as_ref().map(|remote| ProbeRequest {
            sid: sid.to_owned(),
            identifiers: ids.to_owned(),
            run: run.to_owned(),
            from: self.instance.clone(),
            attempt: remote.attempt,
        });
        probing.insert(sid.to_owned(), remote);
        drop(probing);
        let waiter = ProbeWaiter { node: self, sid: sid.to_owned(), probe: probe.clone() };
        if let Some(request) = request
            && let Err(e) = broker.handle_command(&request.command())
        {
            log_debug!(self.log, "failed to ask for a session probe", "old_sid" => sid, "error" => e.message);
            return Some(Probing::Not);
        }
        Some(Probing::Probe { probe, _waiter: waiter })
    }

    /// A [`PROBE_COMMAND`] from another server's restore, for a session
    /// connected to this run of the server: it is probed (and disconnected if
    /// its client does not answer), and the asking server told
    /// [`ProbeAnswer::Pending`] at once, then [`ProbeAnswer::Alive`] if it
    /// stays. A session that cannot be probed stays; one no longer here is
    /// leaving, and its entry is written once it has gone.
    fn probe_for_restore(&self, cmd: &RemoteCommandMessage) {
        let Some(request) =
            self.decode_probe_command::<ProbeRequest>(cmd).filter(|request| request.run == self.instance)
        else {
            return;
        };
        let broker = self.broker();
        let session = self.hub.find_session(&request.identifiers, &request.sid);
        // Asked before the session is disconnected for it.
        let awaiting = Awaiting::Remote(request.clone(), self.probe_checks.clone(), broker.clone());
        let answer = match session.map(|s| (s.probe(PROBE_TIMEOUT, self.probe_holdoff(), Some(awaiting)), s)) {
            Some((Some(probe), s)) => {
                log_debug!(s.logger(), "probing the session for a restore on another server");
                let (broker, alive) = (broker.clone(), request.reply(ProbeAnswer::Alive));
                probe.on_settled(Box::new(move |outcome| {
                    if outcome == ProbeState::Stays {
                        publish_probe_command(broker, alive);
                    }
                }));
                (probe.state() != ProbeState::Stays).then_some(ProbeAnswer::Pending)
            }
            // Connected over a transport that cannot be probed: it stays.
            Some((None, s)) if s.is_connected() && !s.is_closed() => Some(ProbeAnswer::Alive),
            // Leaving (or gone): its entry is written once it has gone.
            Some((None, _)) | None => Some(ProbeAnswer::Pending),
        };
        if let Some(answer) = answer {
            publish_probe_command(broker, request.reply(answer));
        }
    }

    /// A [`PROBE_CHECK_COMMAND`] for a restore of this run of the server:
    /// the session's server is about to disconnect the session. A restore
    /// still waiting for that attempt promises to wait
    /// [`PROBE_CHECK_WINDOW`] and [`PROBE_MARGIN`] more, and says so; one
    /// that has stopped says nothing.
    fn probe_checked(&self, cmd: &RemoteCommandMessage) {
        let Some(request) =
            self.decode_probe_command::<ProbeRequest>(cmd).filter(|request| request.from == self.instance)
        else {
            return;
        };
        let waiting = lock(&self.probing)
            .get(&request.sid)
            .cloned()
            .flatten()
            .filter(|remote| remote.attempt == request.attempt)
            .is_some_and(|remote| remote.probe.hold(self.clock.now() + PROBE_CHECK_WINDOW + PROBE_MARGIN));
        if waiting {
            publish_probe_command(self.broker(), request.waiting());
        }
    }

    /// A [`PROBE_WAITING_COMMAND`]: a restore on another server answered this
    /// run of the server's question.
    fn probe_still_waited(&self, cmd: &RemoteCommandMessage) {
        if let Some(request) =
            self.decode_probe_command::<ProbeRequest>(cmd).filter(|request| request.run == self.instance)
        {
            self.probe_checks.answered(&request.attempt_key());
        }
    }

    /// What a probe command carries.
    fn decode_probe_command<T: for<'de> serde::Deserialize<'de>>(&self, cmd: &RemoteCommandMessage) -> Option<T> {
        decode(cmd)
            .inspect_err(|e| {
                log_warn!(self.log, "failed to parse a session probe command", "data" => cmd.log_value(), "error" => e.to_string());
            })
            .ok()
    }

    /// How long a session that stayed through a probe is not probed again:
    /// the sessions TTL, at least [`PROBE_HOLDOFF_FLOOR`].
    fn probe_holdoff(&self) -> Duration {
        self.sessions_ttl().max(PROBE_HOLDOFF_FLOOR)
    }

    /// A [`PROBE_REPLY_COMMAND`] for a restore of this run of the server.
    fn probe_answered(&self, cmd: &RemoteCommandMessage) {
        let Some(reply) = self.decode_probe_command::<ProbeReply>(cmd).filter(|reply| reply.to == self.instance) else {
            return;
        };
        // A reply to an earlier attempt for the session (late) is not this one's.
        let Some(RemoteProbe { probe, .. }) =
            lock(&self.probing).get(&reply.sid).cloned().flatten().filter(|remote| remote.attempt == reply.attempt)
        else {
            return;
        };
        match reply.answer {
            ProbeAnswer::Pending => probe.acknowledge(),
            ProbeAnswer::Alive => {
                probe.settle(ProbeState::Stays);
            }
        }
    }

    fn restore_from_cache(&self, s: &Arc<Session>, prev_sid: String) -> bool {
        let sid = s.get_id();
        let broker = self.broker();
        let mut release =
            ReleaseWait { waits: RELEASE_WAITS.iter(), probing: None, until: None, ack_until: None, gone: false };
        let (entry, data) = loop {
            let taken = self.take_restorable(broker.as_ref(), &prev_sid);
            let why = match self.check_broker_revocations(broker.as_ref(), taken) {
                Ok(entry) => break entry,
                Err(why) => why,
            };
            let again = match &why {
                _ if s.is_closed() => false,
                Unrestored::Connected { run, ids, .. } => {
                    self.await_release(&mut release, broker.as_ref(), &prev_sid, run, ids)
                }
                // It promised another server to wait (D-195): it keeps trying
                // until then, unless the outcome is final.
                Unrestored::NotFound | Unrestored::FetchFailed(_) | Unrestored::KeptChanging => {
                    self.await_promise(&release)
                }
                _ => false,
            };
            if !again {
                why.log(s, &prev_sid);
                if matches!(why, Unrestored::RevocationStore(_)) && !s.is_closed() {
                    self.metrics.counter_increment(METRICS_FAILED_RESTORES_REVOCATION_STORE);
                }
                return false;
            }
        };

        // What the entry was authenticated with, to give it back.
        let cache = CacheWrite { identifiers: entry.ids.clone(), authenticated_at: entry.authenticated_at };
        // Until the session is welcomed, its entry is the one taken here,
        // given back under the previous id if the session goes before: its
        // disconnect writes no entry of its own and makes no Disconnect call
        // (its client comes back with the previous id). A session that a
        // remote disconnect closes meanwhile makes no Disconnect call either,
        // and its entry is not given back (D-084).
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
                    Unrestored::Revoked.log(s, &prev_sid);
                    return false;
                }
                let authenticated_at = entry.authenticated_at;
                s.apply_cache_entry(entry);
                log_debug!(s.logger(), "session restored", "old_sid" => &prev_sid);
                s.set_connected(true);
                s.mark_authenticated(authenticated_at);

                // Resubscribe to streams
                for (identifier, streams) in s.subscriptions().to_map() {
                    for stream in streams {
                        let stream_id = broker.subscribe(&stream);
                        self.hub.subscribe_session(s, &stream_id, &identifier);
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
            if let Err(e) = broker.restore_presence(&prev_sid, &sid, &presence) {
                log_debug!(s.logger(), "failed to restore presence", "old_sid" => &prev_sid, "error" => e.message);
            }
        }

        // A client counts as welcomed once its welcome is queued on the
        // connection, the last point the server knows of: one whose
        // connection drops after that, before the welcome reaches it, has
        // used the old id.
        if !self.welcomes(s) {
            self.put_back(s, broker.as_ref(), &prev_sid, cache, data, &presence);
            // Registered above, then closed: its reader reads no more, so
            // nothing else detaches it when its connection failed before it
            // was registered (a failed write leaves an unregistered session
            // open). Given back, it makes no Disconnect call.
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

        let env = s.get_env();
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
            with_close_context(s.close_context(), || {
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
            (Some(err), None) => return Err(decorate(err, format!("subscribe failed for {}", filtered(id)))),
            (Some(err), Some(res)) if res.status == Status::Error => {
                return Err(decorate(err, format!("subscribe failed for {}", filtered(id))));
            }
            (None, Some(res)) if res.status == Status::Success => {
                confirmed = true;
                s.subscriptions().add_channel(id);
                log_debug!(s.logger(), "subscribed", "identifier" => filtered_identifier(id).log_value());
            }
            (None, Some(_)) => {
                log_debug!(s.logger(), "subscription rejected", "identifier" => filtered_identifier(id).log_value());
            }
            _ => {}
        }

        // D-106: live messages wait until the requested history is sent.
        let _hold = (confirmed && (msg.history.since > 0 || !msg.history.streams.is_empty())).then(|| s.hold_live(id));

        if let Some(res) = &result {
            self.handle_command_reply(s, msg, res, Subscription::held_if(confirmed));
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
    /// D-194); only a subscriber that refuses streams is asked.
    fn stream_refusal(&self, stream: &str) -> Option<&'static str> {
        self.subscriber.get()?.stream_refusal(stream)
    }

    /// The streams of a successful reply that the pub/sub carries: a refused
    /// one (an action's reply started it) is logged at debug level, as a
    /// client repeating the action may repeat it, and left out; the channel
    /// keeps its other streams (D-178, D-194).
    fn carried_streams<'a>(&self, s: &Session, streams: &'a [String]) -> std::borrow::Cow<'a, [String]> {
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
        let id = &msg.identifier;
        let held = s.subscriptions().has_channel(id);
        if self.refuses_unless_freeing(s, held, msg) {
            return Ok(None);
        }
        if !held {
            return Err(NodeError(format!("unknown subscription: {}", filtered(id))));
        }

        let env = s.get_env();
        let Outcome { mut result, error } = with_close_context(s.close_context(), || {
            self.controller().unsubscribe(&s.get_id(), Some(&env), &env.identifiers, id)
        });

        if s.is_closed() {
            log_debug!(s.logger(), "skip unsubscribe result: closed");
            return Ok(None);
        }

        if result.is_none() && error.is_none() {
            return Ok(None);
        }

        log_debug!(s.logger(), "controller unsubscribe",
            "response" => result_value(result.as_ref()), "err" => error_value(error.as_ref()));

        let mut presence_stream = String::new();
        match (&error, result.as_mut()) {
            (Some(err), None) => return Err(decorate(err, format!("failed to unsubscribe from {}", filtered(id)))),
            (Some(err), Some(res)) if res.status == Status::Error => {
                return Err(decorate(err, format!("failed to unsubscribe from {}", filtered(id))));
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
            self.handle_command_reply(s, msg, res, Subscription::held_if(error.is_some()));
        }

        // The closed session needs its channels to correctly unsubscribe pub/sub on disconnect
        if error.is_none() && !s.is_closed() {
            s.subscriptions().remove_channel(id);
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

        let env = s.get_env();
        let Outcome { result, error } = with_close_context(s.close_context(), || {
            self.controller().perform(&s.get_id(), Some(&env), &env.identifiers, id, data)
        });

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
            return Err(decorate(err, format!("perform failed for {}", filtered(id))));
        }

        if let Some(res) = &result
            && self.handle_command_reply(s, msg, res, Subscription::Held)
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
            Ok(()) => log_debug!(s.logger(), "whispered", "stream" => &broadcast.stream),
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
        self.metrics.counter_increment(METRICS_BROADCAST_MSG);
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
        self.hub.broadcast_message(msg.clone());
    }

    pub fn execute_remote_command(&self, msg: &RemoteCommandMessage) {
        match msg.command.as_str() {
            WHISPER_COMMAND => return self.deliver_whisper(msg),
            PROBE_COMMAND => return self.probe_for_restore(msg),
            PROBE_REPLY_COMMAND => return self.probe_answered(msg),
            PROBE_CHECK_COMMAND => return self.probe_checked(msg),
            PROBE_WAITING_COMMAND => return self.probe_still_waited(msg),
            _ => {}
        }
        self.metrics.counter_increment(METRICS_REMOTE_COMMANDS);
        if msg.command == "disconnect" {
            match msg.to_remote_disconnect_message() {
                Ok(dmsg) => {
                    log_debug!(self.log, "incoming remote command", "command" => dmsg.log_value());
                    self.remote_disconnect(&dmsg);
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
            self.hub.remove_session(s);
        }

        let sid = s.get_id();
        let given_back = {
            // The entry's last write: after a commit still on its way to the
            // broker (it holds the lock), and no later one is made. None for
            // a restored session that was not welcomed: its restore gives the
            // entry back under the previous id.
            let mut entry = s.cache_entry();
            let was = std::mem::replace(&mut *entry, EntryState::Released);
            if s.non_recoverable() {
                // Closed by a remote disconnect: the entry must not be restored.
                let _ = broker.delete_session(&sid);
            } else if was == EntryState::Held && !self.write_entry(s) {
                // Written again rather than touched: the entry no longer says
                // that the session is connected, so it can be restored. A
                // failed write would leave it saying so until it expires.
                self.release_later(s, RELEASE_RETRY, self.clock.now() + self.sessions_ttl());
            }
            was == EntryState::Restoring
        };
        let _ = broker.touch_presence(&sid);

        // A restore given back makes no Disconnect call: the session's client
        // was never welcomed under its id, and comes back with the previous one.
        if given_back || !s.is_disconnectable() {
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
            read(&self.disconnector).map_or(Ok(()), |d| d.enqueue(s.clone()))
        }
    }

    /// Writes the entry of `s`, a disconnected session whose write of it
    /// failed, again in `delay`, unless that is after `until` (the sessions
    /// TTL after the disconnect). The timer hands the write to the command
    /// pool, where its broker calls give the seat up (D-036).
    fn release_later(&self, s: &Arc<Session>, delay: Duration, until: Instant) {
        if self.clock.now() + delay > until {
            return;
        }
        let (node, s) = (s.node(), s.clone());
        self.clock.after(
            delay,
            Box::new(move || {
                super::tasks::execute(Box::new(move || {
                    if let Some(node) = node.upgrade() {
                        node.release(&s, delay, until);
                    }
                }));
            }),
        );
    }

    /// [`Node::release_later`]'s write: only while the entry still says
    /// that the session is connected (a failed write that did reach the
    /// broker, its answer lost, left an entry that a restore may have taken
    /// since); tried again after twice `delay` when the read or the write
    /// fails.
    fn release(&self, s: &Arc<Session>, delay: Duration, until: Instant) {
        let _entry = s.cache_entry();
        let written = match self.broker().restore_session(&s.get_id()) {
            Ok(Some(data)) if decode_cache_entry(&data).is_ok_and(|entry| entry.live.is_some()) => self.write_entry(s),
            Ok(_) => true,
            Err(e) => {
                log_error!(s.logger(), "failed to read session from cache", "error" => e.message);
                false
            }
        };
        if !written {
            self.release_later(s, delay * 2, until);
        }
    }

    /// Calls the controller's Disconnect now (upstream `DisconnectNow`).
    pub fn disconnect_now(&self, s: &Arc<Session>) -> Result<(), NodeError> {
        let subscriptions = s.subscriptions().channels();
        let env = s.get_env();

        log_debug!(s.logger(), "disconnect",
            "ids" => &env.identifiers,
            "url" => filtered_url(&env.url).log_value(),
            "headers" => filtered_map(sorted_headers(&env).as_ref()).log_value(),
            "subscriptions" => subscriptions.len());

        let res = self.controller().disconnect(&s.get_id(), Some(&env), &env.identifiers, &subscriptions);

        if let Err(e) = &res {
            log_error!(s.logger(), "controller disconnect failed", "error" => e.to_string());
        }

        log_debug!(s.logger(), "controller disconnect succeeded");

        res.map_err(|e| NodeError(e.message))
    }

    /// Disconnects the identifiers' sessions (upstream `RemoteDisconnect`).
    /// Recorded first: for the sessions TTL, the sessions of these identifiers
    /// authenticated before now, connected or cached, are authenticated by the
    /// application instead of restored (D-084). The broker keeps it too
    /// ([`Node::record_revocation_later`]).
    pub fn remote_disconnect(&self, msg: &RemoteDisconnectMessage) {
        self.metrics.counter_increment(METRICS_BROADCAST_MSG);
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
        super::tasks::execute(Box::new(move || {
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
    /// command ended, keeps neither. Returns whether any cached state changed
    /// (upstream unexported `handleCommandReply`).
    fn handle_command_reply(
        &self,
        s: &Arc<Session>,
        msg: &Message,
        reply: &CommandResult,
        subscription: Subscription,
    ) -> bool {
        let held = subscription == Subscription::Held;
        let id = &msg.identifier;
        let mut dirty = false;
        // The application may list streams in a reply that is not a success (a
        // rejected subscription, a failed action): they are ignored, as in
        // AnyCable 1.6.22.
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

        if !closed {
            if let Some(istate) = reply.istate.as_ref().filter(|_| held) {
                dirty = true;
                s.update_env(&mut |env| env.merge_channel_state(id, istate));
            }

            let connection_dirty =
                self.handle_call_reply(s, reply.cstate.as_ref(), &reply.broadcasts, &reply.transmissions);
            dirty = dirty || connection_dirty;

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
            self.hub.subscribe_session(s, &stream_id, id);
        } else {
            // The broker identifies the stream by one the channel already has:
            // that membership holds its reference already.
            broker.unsubscribe(stream);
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
                let _ = broker.handle_broadcast(broadcast);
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

/// Sends `cmd` (a probe command: an answer, a question or its answer) to the
/// other servers, from the command pool (publishing may wait for room in the
/// queue; the caller may be a pub/sub or io thread).
fn publish_probe_command(broker: Arc<dyn Broker>, cmd: RemoteCommandMessage) {
    super::tasks::execute(Box::new(move || {
        if let Err(e) = broker.handle_command(&cmd) {
            crate::metrics::log(
                cabby_core::logger::Level::Debug,
                "failed to send a session probe command",
                &[cabby_core::logger::Attr::new("error", LogValue::String(e.message))],
            );
        }
    }));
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
    /// The node held weakly, as its broker and its pub/sub subscriber take it
    /// ([`WeakNode`]).
    pub(crate) fn weak(self: &Arc<Self>) -> Arc<WeakNode> {
        Arc::new(WeakNode(Arc::downgrade(self)))
    }
}

impl WeakNode {
    fn with(&self, f: impl FnOnce(&Node)) {
        if let Some(node) = self.0.upgrade() {
            f(&node);
        }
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
        let f = super::super::test_support::Fixture::new();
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
