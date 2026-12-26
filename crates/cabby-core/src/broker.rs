//! Streams history, presence and session cache (upstream package `broker`).
//!
//! Time is an explicit dependency ([`Clock`]): the memory broker reads
//! timestamps, deadlines and TTL expiry from it, so tests drive expiry by
//! advancing a controlled clock instead of sleeping (`docs/translating-tests.md`, "Hard rules").

use std::cmp::Reverse;
use std::collections::hash_map::Entry as MapEntry;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use serde_json::Value;

use crate::common::{
    PRESENCE_INFO_TYPE, PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE, PresenceEvent, PresenceInfo, RemoteCommandMessage,
    StreamMessage,
};
use crate::utils::nanoid;

/// A broker operation failed (Go `error`), compared by message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct BrokerError {
    pub message: String,
}

/// A moved entry is kept until its TTL elapses. Session data is JSON.
pub const MOVED_SESSION: &[u8] = b"~moved~";

impl BrokerError {
    /// Upstream ErrSessionMoved.
    pub fn session_moved() -> Self {
        Self { message: "session moved".into() }
    }
    pub fn is_session_moved(&self) -> bool {
        self.message == "session moved"
    }
}

/// The sessions of a batch of touches ([`Broker::touch_sessions`]) that were
/// not touched.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{failed} session touches failed, the first: {first}")]
pub struct TouchFailures {
    /// How many sessions of the batch were not touched.
    pub failed: usize,
    /// The first failure.
    pub first: BrokerError,
    /// Successful moved replies still count when another session failed.
    pub moved: Vec<String>,
}

impl TouchFailures {
    /// Every one of `sessions` failed with `e` (a batch sent in one request).
    pub fn all(sessions: usize, e: BrokerError) -> Self {
        Self { failed: sessions, first: e, moved: Vec::new() }
    }

    /// Collect replies in request order, preserving moves on partial failure.
    pub fn of(
        sids: &[String],
        results: impl IntoIterator<Item = Result<(), BrokerError>>,
    ) -> Result<Vec<String>, Self> {
        let mut moved = Vec::new();
        let mut failure: Option<Self> = None;
        for (sid, result) in sids.iter().zip(results) {
            if let Err(e) = result {
                if e.is_session_moved() {
                    moved.push(sid.clone());
                } else {
                    failure.get_or_insert_with(|| Self::all(0, e)).failed += 1;
                }
            }
        }
        match failure {
            Some(error) => Err(Self { moved, ..error }),
            None => Ok(moved),
        }
    }
}

/// Invalid TOML or a type mismatch while decoding a config.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ConfigError {
    pub message: String,
}

/// Source of wall-clock time for brokers.
pub trait Clock: Send + Sync {
    fn now(&self) -> SystemTime;
}

/// The operating system clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// Broker settings (upstream `broker.Config`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Config {
    pub adapter: String,
    /// Seconds to keep streams history.
    pub history_ttl: i64,
    /// Messages to keep per stream.
    pub history_limit: usize,
    /// Seconds to keep session state after disconnect.
    pub sessions_ttl: i64,
    /// Seconds to keep presence after disconnect.
    pub presence_ttl: i64,
}

/// The largest TTL setting, in seconds (upstream `MaxTTL`, a year).
pub const MAX_TTL: i64 = 365 * 24 * 60 * 60;

crate::toml_section!(Config, "broker.Config" {
    "adapter" => adapter,
    "history_ttl" => history_ttl,
    "history_limit" => history_limit,
    "sessions_ttl" => sessions_ttl,
    "presence_ttl" => presence_ttl,
});

impl Config {
    /// Upstream `Config.Validate`: `history_ttl`, `sessions_ttl` and
    /// `presence_ttl` (checked in this order) must be between 0 and
    /// [`MAX_TTL`].
    pub fn validate(&self) -> Result<(), ConfigError> {
        for (name, val) in [
            ("history_ttl", self.history_ttl),
            ("sessions_ttl", self.sessions_ttl),
            ("presence_ttl", self.presence_ttl),
        ] {
            if !(0..=MAX_TTL).contains(&val) {
                return Err(ConfigError {
                    message: format!("{name} must be between 0 and {MAX_TTL} seconds, got {val}"),
                });
            }
        }
        Ok(())
    }

    /// Upstream `NewConfig()`.
    pub fn new() -> Self {
        Self {
            adapter: String::new(),
            // 5 minutes
            history_ttl: 5 * 60,
            history_limit: 100,
            // 5 minutes
            sessions_ttl: 5 * 60,
            presence_ttl: 15,
        }
    }

    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# Broker backend adapter\n");
        if self.adapter.is_empty() {
            out.push_str("# adapter = \"memory\"\n");
        } else {
            out.push_str(&format!("adapter = {}\n", crate::toml_config::toml_quote(&self.adapter)));
        }
        out.push_str("# For how long to keep streams history (seconds)\n");
        out.push_str(&format!("history_ttl = {}\n", self.history_ttl));
        out.push_str("# Max number of messages to keep in a stream history\n");
        out.push_str(&format!("history_limit = {}\n", self.history_limit));
        out.push_str("# For how long to store sessions state for resumeability (seconds)\n");
        out.push_str(&format!("sessions_ttl = {}\n", self.sessions_ttl));
        out.push_str("# For how long to keep presence information after session disconnect (seconds)\n");
        out.push_str(&format!("presence_ttl = {}\n", self.presence_ttl));
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`).
    pub fn merge_toml(&mut self, toml: &str) -> Result<(), ConfigError> {
        crate::toml_config::decode(self, toml).map_err(|e| ConfigError { message: e.0 })?;
        Ok(())
    }
}

/// Fans out messages to stream clients and other nodes (upstream `Broadcaster`).
pub trait Broadcaster: Send + Sync {
    fn broadcast(&self, msg: &StreamMessage);
    fn broadcast_command(&self, msg: &RemoteCommandMessage);
    fn subscribe(&self, stream: &str);
    fn unsubscribe(&self, stream: &str);

    /// Why the pub/sub behind this broadcaster cannot carry `stream`, if it
    /// cannot (see [`crate::pubsub::Subscriber::stream_refusal`]): a broker
    /// that publishes on pub/sub's channels itself leaves such a stream to
    /// the broadcaster. `None` (the default): every stream can be carried.
    fn stream_refusal(&self, _stream: &str) -> Option<&'static str> {
        None
    }
}

/// Session state that can be cached for recovery (upstream `Cacheable`).
pub trait Cacheable {
    fn to_cache_entry(&self) -> Result<Vec<u8>, BrokerError>;
}

/// State serialized already: an entry read from the cache, written back as
/// it was.
impl Cacheable for Vec<u8> {
    fn to_cache_entry(&self) -> Result<Vec<u8>, BrokerError> {
        Ok(self.clone())
    }
}

/// Handles presence join/leave events (upstream `Presenter`).
pub trait Presenter: Send + Sync {
    fn handle_join(&self, stream: &str, msg: &PresenceEvent);
    fn handle_leave(&self, stream: &str, msg: &PresenceEvent);
    /// A join or leave that a broker shared by several nodes recorded as the
    /// announcement `seq` of the stream (D-143, see [`DeliveredPresence`]): a
    /// node sends the number with the event, so that every node delivers it
    /// once and after the member's earlier ones. By default, as an event
    /// without a number.
    fn handle_announcement(&self, stream: &str, msg: &PresenceEvent, _seq: u64) {
        if msg.kind == PRESENCE_LEAVE_TYPE {
            self.handle_leave(stream, msg);
        } else {
            self.handle_join(stream, msg);
        }
    }
}

/// Presence read options (upstream `PresenceInfoOptions`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PresenceInfoOptions {
    pub return_records: bool,
    /// Include each record’s user info when reading records.
    pub include_info: bool,
}

impl PresenceInfoOptions {
    /// Upstream `NewPresenceInfoOptions()`.
    pub fn new() -> Self {
        Self { return_records: true, include_info: true }
    }
}

/// History, presence, session cache and cross-node distribution (upstream `Broker`).
pub trait Broker: Send + Sync {
    fn start(&self) -> Result<(), BrokerError>;
    fn shutdown(&self) -> Result<(), BrokerError>;
    /// Stops with the time left before the runner's shutdown deadline.
    fn shutdown_within(&self, _remaining: std::time::Duration) -> Result<(), BrokerError> {
        self.shutdown()
    }
    fn announce(&self) -> String;
    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError>;
    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError>;
    /// Registers the stream and returns its unique identifier.
    fn subscribe(&self, stream: &str) -> String;
    fn unsubscribe(&self, stream: &str) -> String;
    fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError>;
    /// History since a unix timestamp (seconds). `Ok(None)` is Go's nil slice.
    fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError>;
    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError>;
    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError>;
    /// Takes the session's state for a restore: returns it and removes it from
    /// the cache, leaving a moved marker, in one step, so that of two restores of one session at most
    /// one gets it. `take` is shown the state and says whether to take it;
    /// when it says no (a token mismatch, for example), the state stays
    /// and `Ok(None)` is returned, as when nothing is cached. `take` is shown
    /// the state again when it changed meanwhile, and must not call the broker;
    /// a broker that gives up on a state that keeps changing returns the
    /// error [`SESSION_KEPT_CHANGING`].
    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError>;
    /// Atomically mark a session moved. A restore uses take_session for
    /// the same transition conditional on the credentials in the entry.
    fn move_session(&self, sid: &str) -> Result<bool, BrokerError> {
        self.take_session(sid, &mut |_| true).map(|data| data.is_some())
    }
    fn touch_session(&self, sid: &str) -> Result<(), BrokerError>;
    /// [`Broker::touch_session`] for several sessions, in one request where
    /// the broker can. Returns the moved IDs. Every session is touched whatever the others answer (a
    /// session without an entry fails alone); the error counts the sessions
    /// that were not touched and gives the first failure. The default touches
    /// them one by one, for brokers that answer without waiting on the
    /// network.
    fn touch_sessions(&self, sids: &[String]) -> Result<Vec<String>, TouchFailures> {
        TouchFailures::of(sids, sids.iter().map(|sid| self.touch_session(sid)))
    }
    /// Removes the session's state from the cache (upstream `DeleteSession`);
    /// an unknown session is not an error.
    fn delete_session(&self, sid: &str) -> Result<(), BrokerError>;
    fn supports_presence(&self) -> bool;
    fn presence_add(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError>;
    /// [`Broker::presence_add`], replacing the presence the session holds in
    /// the stream under another ID, in the same step: that one is removed
    /// first, as [`Broker::presence_remove`] removes it (its leave is
    /// announced when the session was its last), then the session joins as
    /// `pid`. Returns the join, as `presence_add` does. A broker without
    /// presence keeps the default: `presence not supported`.
    fn presence_replace(
        &self,
        _stream: &str,
        _sid: &str,
        _pid: &str,
        _info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        Err(unsupported("presence"))
    }
    fn presence_remove(&self, stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError>;
    fn presence_info(&self, stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError>;
    /// Keeps the presence of session `sid` from expiring in the streams it
    /// joined; called by the session's presence timer. It runs on a thread
    /// that serves every session's timers and writes, so it must not wait: a
    /// broker that touches presence over the network queues the touch (the
    /// Redis broker sends it from a thread of its own).
    fn touch_presence(&self, sid: &str) -> Result<(), BrokerError>;
    /// The session `sid` restored the state of `prev_sid` (session recovery),
    /// which held presence in `streams`. A broker that shares presence between
    /// nodes moves it to the new session, without an announcement; the
    /// others keep it under `prev_sid`, where it expires (the default).
    fn restore_presence(&self, _prev_sid: &str, _sid: &str, _streams: &[String]) -> Result<(), BrokerError> {
        Ok(())
    }
    /// Current stream position, `None` when the stream is unknown or empty.
    fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError>;
    /// The newest message of the stream's history, with its data and position;
    /// `None` when the stream is unknown or empty, or when that message is
    /// older than `history_ttl` (D-252). It fails on a broker without a
    /// history. The stream need not be subscribed to. Metadata is not part of
    /// the history. The default reads the whole history; a broker that can
    /// reads this one message.
    fn latest_message(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        Ok(self.history_since(stream, 0)?.and_then(|mut history| history.pop()))
    }
    /// Which of the streams that had this name one after another the broker
    /// holds now (D-252). A stream that was dropped (idle for long enough, or
    /// deleted from the store) starts again at offset 1. A broker that keeps
    /// its epoch then returns another number for the new stream, and 0 while
    /// it holds none: with the number read before and after, a caller can tell
    /// whether two positions are of one stream. `None` (the default): each
    /// start has an epoch of its own, so the epoch tells.
    fn stream_incarnation(&self, _stream: &str) -> Result<Option<i128>, BrokerError> {
        Ok(None)
    }
    /// Whether every server reads the same history from this broker (one
    /// store over the network), so a server can read what its pub/sub
    /// connection missed (D-146). The memory and SQLite brokers keep each
    /// server's own history.
    fn shares_history(&self) -> bool {
        false
    }
    /// Where each of `streams` is (one entry per stream, in order), read
    /// without reading any message: one small request per stream at most,
    /// batched where the broker can (D-146). The default tells nothing
    /// ([`StreamPosition::Unknown`]) and makes no request.
    fn stream_positions(&self, streams: &[&str]) -> Result<Vec<StreamPosition>, BrokerError> {
        Ok(vec![StreamPosition::Unknown; streams.len()])
    }
    /// Keeps a remote disconnect of `identifiers` at `at` (unix
    /// microseconds), so that the sessions authenticated before it are not
    /// restored after a restart, or by another server (D-084). A later one
    /// kept already stays, and the record lasts [`revocation_ttl`] from the
    /// latest write. The default keeps nothing: the memory broker's sessions
    /// go with the server, and the server keeps its own record.
    fn record_revocation(&self, _identifiers: &str, _at: i64) -> Result<(), BrokerError> {
        Ok(())
    }
    /// The latest remote disconnect of `identifiers` kept
    /// ([`Broker::record_revocation`]), in unix microseconds; `None` when
    /// none is (or it has expired). The default keeps none.
    fn revoked_at(&self, _identifiers: &str) -> Result<Option<i64>, BrokerError> {
        Ok(None)
    }
}

/// How long a broker keeps a revocation beyond the sessions TTL
/// ([`revocation_ttl`]): it outlives every cache entry written before it,
/// also those a broker returns a little after their TTL (the memory and
/// SQLite brokers until their sweep removes them, NATS KV until the server's
/// age check runs).
pub const REVOCATION_TTL_MARGIN: Duration = Duration::from_secs(30);

/// The key every broker keeps the remote disconnects of `identifiers` under:
/// their SHA-256 in lowercase hex, 64 characters whatever the identifiers'
/// length and characters.
pub fn revocation_key(identifiers: &str) -> String {
    use sha2::{Digest, Sha256};
    crate::utils::hex(&Sha256::digest(identifiers.as_bytes()))
}

/// How long a broker with the settings `config` keeps a revocation
/// ([`Broker::record_revocation`]): the sessions TTL and
/// [`REVOCATION_TTL_MARGIN`].
pub fn revocation_ttl(config: &Config) -> Duration {
    Duration::from_secs(u64::try_from(config.sessions_ttl).unwrap_or(0)).saturating_add(REVOCATION_TTL_MARGIN)
}

/// [`revocation_ttl`] in milliseconds, for stores that keep an expiry time.
pub fn revocation_ttl_ms(config: &Config) -> i64 {
    i64::try_from(revocation_ttl(config).as_millis()).unwrap_or(i64::MAX)
}

/// How many times [`take_by_compare`] reads an entry written again between its
/// read and its delete before it gives up.
const TAKE_ATTEMPTS: usize = 3;

/// [`Broker::take_session`]'s error when the entry was written again
/// between each of its reads and the delete that followed: nothing was
/// taken (see [`take_by_compare`]).
pub const SESSION_KEPT_CHANGING: &str = "session entry changed on every attempt to take it";

/// [`Broker::take_session`] for a store that marks an entry moved only while it
/// still is what was read: `read` returns the entry and its version (`None`
/// when there is none), `mark_moved` moves it if it still has that version and
/// says whether it did. An entry written again meanwhile is read and shown to
/// `take` again, [`TAKE_ATTEMPTS`] times at most; then nothing is taken, and
/// the error is [`SESSION_KEPT_CHANGING`].
pub fn take_by_compare<V>(
    take: &mut dyn FnMut(&[u8]) -> bool,
    mut read: impl FnMut() -> Result<Option<(Vec<u8>, V)>, BrokerError>,
    mut mark_moved: impl FnMut(&[u8], V) -> Result<bool, BrokerError>,
) -> Result<Option<Vec<u8>>, BrokerError> {
    for _ in 0..TAKE_ATTEMPTS {
        let Some((data, version)) = read()? else { return Ok(None) };
        if !take(&data) {
            return Ok(None);
        }
        if mark_moved(&data, version)? {
            return Ok(Some(data));
        }
    }
    Err(BrokerError { message: SESSION_KEPT_CHANGING.to_owned() })
}

/// Where a stream is ([`Broker::stream_positions`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum StreamPosition {
    /// The broker can't tell.
    #[default]
    Unknown,
    /// No message has been stored in the stream (or it is gone).
    Empty,
    /// The epoch and the newest offset assigned.
    At { epoch: String, offset: u64 },
}

/// Reference-counted stream registrations (upstream `StreamsTracker`).
///
/// Callbacks run while the tracker lock is held, as upstream does, so a
/// subscribe/unsubscribe pair for the same stream reaches the broadcaster in
/// the order the references changed.
#[derive(Debug, Default)]
pub struct StreamsTracker {
    store: Mutex<HashMap<String, u64>>,
}

impl StreamsTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a reference; calls `on_new` and returns true for the first one.
    pub fn add(&self, name: &str, on_new: &mut dyn FnMut()) -> bool {
        let mut store = lock(&self.store);
        if let Some(count) = store.get_mut(name) {
            *count += 1;
            return false;
        }
        store.insert(name.to_owned(), 1);
        on_new();
        true
    }

    pub fn has(&self, name: &str) -> bool {
        lock(&self.store).contains_key(name)
    }

    /// Calls `work` if `name` has a reference, whose last one cannot go
    /// meanwhile (`on_last` is called before this, or after it).
    fn while_tracked(&self, name: &str, work: impl FnOnce()) {
        let store = lock(&self.store);
        if store.contains_key(name) {
            work();
        }
    }

    /// Drops a reference; calls `on_last` and returns true for the last one.
    pub fn remove(&self, name: &str, on_last: &mut dyn FnMut()) -> bool {
        let mut store = lock(&self.store);
        match store.get_mut(name) {
            None => false,
            Some(count) if *count > 1 => {
                *count -= 1;
                false
            }
            Some(_) => {
                store.remove(name);
                on_last();
                true
            }
        }
    }
}

/// Locks a mutex, recovering the data if a panicking thread poisoned it (the
/// broker state stays consistent: every critical section is panic-free).
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn read<T>(m: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    m.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(m: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    m.write().unwrap_or_else(PoisonError::into_inner)
}

/// How many shards the memory broker keeps its streams and its sessions in (a
/// power of two): threads that work on different ones seldom wait for each other.
const SHARDS: usize = 64;

/// A shard on cache lines of its own, which its lock then shares with none.
#[derive(Default)]
#[repr(align(128))]
struct Shard<T>(T);

/// State kept in [`SHARDS`] parts by key, each with a lock of its own.
struct Shards<T>(Box<[Shard<T>]>);

impl<T: Default> Default for Shards<T> {
    fn default() -> Self {
        Self((0..SHARDS).map(|_| Shard::default()).collect())
    }
}

impl<T> Shards<T> {
    /// The shard of `key`.
    fn of(&self, key: &str) -> &T {
        self.at(shard_index(key))
    }

    fn at(&self, index: usize) -> &T {
        &self.0[index].0
    }

    fn iter(&self) -> impl Iterator<Item = &T> {
        self.0.iter().map(|shard| &shard.0)
    }
}

/// The index of `key`'s shard in [`Shards`]: a few multiplications (as in
/// rustc's FxHash), much cheaper than the maps' own hash. Keys chosen to share
/// a shard only make its lock busier.
fn shard_index(key: &str) -> usize {
    let mix = |hash: u64, word: u64| (hash.rotate_left(5) ^ word).wrapping_mul(0x517c_c1b7_2722_0a95);
    let (words, rest) = key.as_bytes().as_chunks::<8>();
    let hash = words.iter().fold(key.len() as u64, |hash, word| mix(hash, u64::from_le_bytes(*word)));
    let last = rest.iter().fold(0, |word, &byte| word << 8 | u64::from(byte));
    // The highest bits are the best mixed ones.
    (mix(hash, last) >> (u64::BITS - SHARDS.trailing_zeros())) as usize
}

/// `key` as `map` holds it, so that what refers to the entry shares its text;
/// a new text when the map has no such entry.
fn shared_key<V>(map: &HashMap<Arc<str>, V>, key: &str) -> Arc<str> {
    map.get_key_value(key).map_or_else(|| key.into(), |(key, _)| Arc::clone(key))
}

/// Unix seconds of `t` (Go `t.Unix()`: floor division).
fn unix_secs(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64,
        Err(e) => {
            let d = e.duration();
            -(d.as_secs() as i64) - i64::from(d.subsec_nanos() > 0)
        }
    }
}

/// Unix milliseconds of `t` (Go `t.UnixMilli()`: truncation toward zero).
fn unix_millis(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    }
}

/// A stored history entry (upstream unexported `entry`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Unix seconds.
    pub timestamp: i64,
    pub offset: u64,
    pub data: String,
}

/// Where [`Memory::handle_broadcast_recorded`] stored a message: the offset and
/// timestamp assigned in the same critical section, so concurrent broadcasts
/// can't be mixed up (a later `peak()` could return another message's offset).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Recorded {
    pub offset: u64,
    /// Unix seconds, as [`Entry::timestamp`].
    pub timestamp: i64,
}

/// One stream's in-memory history (upstream unexported `memstream`).
///
/// Entries live in a ring buffer ordered by offset: appending, trimming to the
/// limit and expiring from the front are O(1) per entry, and an offset lookup
/// is index arithmetic from the lowest stored offset (upstream's `low`, which
/// is always the front entry's offset, or 0 when the stream is empty).
///
/// A stream in a [`Memory`] broker is written without the broker's map lock:
/// the expiry pass marks a stream it drops as removed while it holds the
/// stream's lock, and a writer that finds the mark looks the stream up again
/// (deviation D-087). Locks are always taken map first, then stream, then the
/// broker's wake-up queue ([`Wakes`]).
///
/// A broadcast appends and hands the message to the fan-out under the
/// stream's order lock (taken before the stream's lock, and held only by
/// broadcasts), so the fan-out gets a stream's messages in offset order
/// (deviation D-144). Reads and the expiry pass don't take it: a fan-out that
/// is slow to take a message holds back the next broadcast to the stream
/// only.
///
/// A stream of a broker's map is scheduled in the broker's [`Wakes`] for the
/// second at which an expiry pass would first change it ([`Memstream::wake`]):
/// its oldest entry expires, or its deadline passes. Every write through the
/// broker schedules it when that time moved earlier (the first write, a write
/// into an empty stream, an old timestamp, a restore), under the stream's lock,
/// so the scheduled time is never after the real one and a pass only visits
/// the streams that are due. A stream is created for a write and queued by it.
///
/// The map is kept in shards ([`Shards`]), and "the map's lock" is that of the
/// stream's shard.
pub struct Memstream {
    state: RwLock<MemstreamState>,
    /// Held by a broadcast from its append to its hand-off (D-144).
    order: Mutex<()>,
    ttl: i64,
    limit: usize,
    clock: Arc<dyn Clock>,
    /// The key of the stream in its broker's map (empty for a standalone stream).
    name: Arc<str>,
    /// Another number for each stream made, from 1 ([`Broker::stream_incarnation`]).
    incarnation: u64,
}

struct MemstreamState {
    /// Last assigned offset; kept when entries expire, so offsets never repeat.
    offset: u64,
    /// Unix seconds after which the whole stream may be dropped.
    deadline: i64,
    data: VecDeque<Entry>,
    /// Set when the expiry pass has dropped the stream from its broker's map;
    /// nothing is written to it after that.
    removed: bool,
    /// The earliest time (unix seconds) the stream is queued for in its
    /// broker's [`Wakes`]; `i64::MAX` when it is not queued.
    scheduled: i64,
}

impl MemstreamState {
    fn low(&self) -> u64 {
        self.data.front().map_or(0, |e| e.offset)
    }
}

impl Memstream {
    pub fn new(ttl: i64, limit: usize, clock: Arc<dyn Clock>) -> Self {
        Self::named("".into(), ttl, limit, clock)
    }

    fn named(name: Arc<str>, ttl: i64, limit: usize, clock: Arc<dyn Clock>) -> Self {
        static MADE: AtomicU64 = AtomicU64::new(0);
        Self {
            state: RwLock::new(MemstreamState {
                offset: 0,
                deadline: 0,
                data: VecDeque::new(),
                removed: false,
                scheduled: i64::MAX,
            }),
            order: Mutex::new(()),
            ttl,
            limit,
            clock,
            name,
            incarnation: MADE.fetch_add(1, Ordering::Relaxed) + 1,
        }
    }

    pub fn add(&self, data: &str) -> u64 {
        let now = self.clock.now();
        self.add_locked(&mut write(&self.state), data, now).offset
    }

    /// The first time (unix seconds) at which an expiry pass changes the
    /// stream: its oldest entry is older than the TTL (`expire_entries`), or
    /// its deadline has passed (`sweep`).
    fn wake(&self, st: &MemstreamState) -> i64 {
        let drop_at = st.deadline.saturating_add(1);
        match st.data.front() {
            Some(e) => e.timestamp.saturating_add(self.ttl).saturating_add(1).min(drop_at),
            None => drop_at,
        }
    }

    /// Queues the stream for its wake-up time when that is earlier than the
    /// time it is queued for (the caller holds the stream's lock).
    fn reschedule(&self, st: &mut MemstreamState, wakes: &Wakes) {
        let at = self.wake(st);
        if at < st.scheduled {
            st.scheduled = at;
            wakes.push(at, &self.name);
        }
    }

    /// [`Memstream::add`] for a stream of a broker's map, returning the
    /// assigned offset and timestamp; `None` when the stream was removed.
    /// `hand_off` gets them before the next append to the stream (under the
    /// stream's order lock, not its lock).
    fn add_recorded(&self, data: &str, wakes: &Wakes, hand_off: &mut impl FnMut(Recorded)) -> Option<Recorded> {
        // Held across the hand-off, which may wait for a full hub gate.
        let _order = crate::utils::blocking::lock(&self.order);
        let now = self.clock.now();
        let recorded = {
            let mut st = write(&self.state);
            if st.removed {
                return None;
            }
            let recorded = self.add_locked(&mut st, data, now);
            self.reschedule(&mut st, wakes);
            recorded
        };
        hand_off(recorded);
        Some(recorded)
    }

    fn add_locked(&self, st: &mut MemstreamState, data: &str, now: SystemTime) -> Recorded {
        st.offset += 1;
        let recorded = Recorded { offset: st.offset, timestamp: unix_secs(now) };
        let entry = Entry { offset: recorded.offset, timestamp: recorded.timestamp, data: data.to_owned() };
        self.append(st, entry, now);
        recorded
    }

    /// Stores an entry at an explicit offset (upstream `insert`); `ts: None` is
    /// "now". `None` when the stream was removed.
    fn insert(
        &self,
        data: &str,
        offset: u64,
        ts: Option<SystemTime>,
        wakes: &Wakes,
    ) -> Option<Result<u64, BrokerError>> {
        let now = self.clock.now();
        let ts = ts.unwrap_or(now);
        let mut st = write(&self.state);
        if st.removed {
            return None;
        }
        if st.offset >= offset {
            // A new stream stays without a deadline: queued, the next pass drops it.
            self.reschedule(&mut st, wakes);
            return Some(Err(BrokerError { message: format!("offset {offset} is already taken") }));
        }
        st.offset = offset;
        self.append(&mut st, Entry { offset, timestamp: unix_secs(ts), data: data.to_owned() }, now);
        self.reschedule(&mut st, wakes);
        Some(Ok(offset))
    }

    /// The latest stored offset, 0 when the stream holds no entries.
    fn peak(&self) -> u64 {
        read(&self.state).data.back().map_or(0, |e| e.offset)
    }

    /// The newest entry, unless an expiry pass would drop it or the stream
    /// now: it is older than the TTL, or the stream is past its deadline (a
    /// restored one keeps the deadline of the TTL it was written with).
    fn latest(&self) -> Option<Entry> {
        let st = read(&self.state);
        let now = unix_secs(self.clock.now());
        if st.removed || st.deadline < now {
            return None;
        }
        st.data.back().filter(|e| e.timestamp >= now - self.ttl).cloned()
    }

    /// Installs restored state: the last assigned offset, the deadline (unix
    /// seconds) and the newest entries in ascending offsets, at most `limit`.
    /// `None`, with `entries` left in place, when the stream was removed.
    fn restore(&self, offset: u64, deadline: i64, entries: &mut Vec<Entry>, wakes: &Wakes) -> Option<()> {
        let mut st = write(&self.state);
        if st.removed {
            return None;
        }
        st.offset = offset;
        st.deadline = deadline;
        st.data = VecDeque::from(std::mem::take(entries));
        while st.data.len() > self.limit {
            st.data.pop_front();
        }
        self.reschedule(&mut st, wakes);
        Some(())
    }

    fn append(&self, st: &mut MemstreamState, entry: Entry, now: SystemTime) {
        st.data.push_back(entry);
        while st.data.len() > self.limit {
            st.data.pop_front();
        }
        // The stream outlives its entries 10 times the TTL, so a stream that
        // becomes active again keeps its offsets.
        st.deadline = unix_secs(now).saturating_add(self.ttl.saturating_mul(10));
    }

    pub fn expire(&self) {
        let now = unix_secs(self.clock.now());
        Self::expire_entries(&mut write(&self.state), now - self.ttl);
    }

    fn expire_entries(st: &mut MemstreamState, cutoff: i64) {
        while st.data.front().is_some_and(|e| e.timestamp < cutoff) {
            st.data.pop_front();
        }
        if st.data.is_empty() {
            // The stream may stay for 10 times the TTL: its buffer goes now.
            st.data = VecDeque::new();
        }
    }

    /// What a full expiry pass does to a stream of a broker's map (the caller
    /// holds the map's write lock): expires entries and, when the stream's
    /// deadline is before `now` (unix seconds), marks it removed in the same
    /// critical section. Returns whether the map keeps it.
    #[cfg(test)]
    fn sweep(&self, now: i64) -> bool {
        let mut st = write(&self.state);
        Self::expire_entries(&mut st, now - self.ttl);
        st.removed = st.deadline < now;
        !st.removed
    }

    /// The expiry pass's visit of a stream it found due at `now` (unix
    /// seconds), without the map's lock: expires entries and queues the stream
    /// for its next wake-up. Returns true when the stream's deadline has passed:
    /// it is then left for [`Memstream::drop_if_expired`] (with the map's write
    /// lock), still queued for a time already past.
    fn visit(&self, now: i64, wakes: &Wakes) -> bool {
        let mut st = write(&self.state);
        if st.removed || st.scheduled > now {
            // Removed already, or visited earlier in this pass.
            return false;
        }
        Self::expire_entries(&mut st, now - self.ttl);
        if st.deadline < now {
            return true;
        }
        st.scheduled = i64::MAX;
        self.reschedule(&mut st, wakes);
        false
    }

    /// The end of [`Memstream::visit`] for a stream past its deadline (the
    /// caller holds the map's write lock): marks it removed and returns true,
    /// unless a write since then moved its deadline, which queues it again.
    fn drop_if_expired(&self, now: i64, wakes: &Wakes) -> bool {
        let mut st = write(&self.state);
        if st.removed {
            return false;
        }
        if st.deadline < now {
            st.removed = true;
            return true;
        }
        st.scheduled = i64::MAX;
        self.reschedule(&mut st, wakes);
        false
    }

    /// Calls `callback` for every entry after `offset`.
    pub fn filter_by_offset(&self, offset: u64, callback: &mut dyn FnMut(&Entry)) -> Result<(), BrokerError> {
        let st = read(&self.state);
        let low = st.low();
        if low > offset {
            return Err(BrokerError {
                message: format!("requested offset couldn't be found: {offset}, lowest: {low}"),
            });
        }
        let Some(latest) = st.data.back() else {
            return Err(BrokerError { message: "stream is empty".into() });
        };
        // The index of the entry at `offset` (not below `low`); the entries
        // after it are served. Nothing overflows, whatever the offset.
        let at = offset - low;
        if at >= st.data.len() as u64 {
            return Err(BrokerError {
                message: format!("requested offset couldn't be found: {offset}, latest: {}", latest.offset),
            });
        }
        st.data.range(at as usize + 1..).for_each(callback);
        Ok(())
    }

    /// Calls `callback` for every entry stored at or after `since` (unix seconds).
    fn filter_by_time(&self, since: i64, callback: &mut dyn FnMut(&Entry)) {
        // Stored timestamps need not be monotonic (`store` takes any), so every
        // entry is checked, as upstream does.
        read(&self.state).data.iter().filter(|e| e.timestamp >= since).for_each(callback);
    }
}

/// The broker's streams by wake-up time (unix seconds, [`Memstream::wake`]),
/// earliest first. Entries are hints: a stream may be queued more than once
/// (a later time stays queued when a write schedules an earlier one), and the
/// expiry pass skips a stream that is not due ([`Memstream::visit`]).
#[derive(Default)]
struct Wakes(Mutex<BinaryHeap<Reverse<Wake>>>);

/// A stream's name and the time (unix seconds) it is queued for.
type Wake = (i64, Arc<str>);

impl Wakes {
    fn push(&self, at: i64, name: &Arc<str>) {
        lock(&self.0).push(Reverse((at, Arc::clone(name))));
    }

    /// Takes the names queued for `now` or earlier.
    fn due(&self, now: i64) -> Vec<Arc<str>> {
        let mut heap = lock(&self.0);
        let mut due = Vec::new();
        while heap.peek().is_some_and(|Reverse((at, _))| *at <= now) {
            if let Some(Reverse((_, name))) = heap.pop() {
                due.push(name);
            }
        }
        due
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        lock(&self.0).len()
    }
}

/// When keys expire (on the clock of their owner), each in a slot of a dense table: a
/// touch writes one number, and an expiry pass reads 8 bytes a key, or
/// nothing while no deadline can have passed.
///
/// A queue ordered by deadline would cost more: every live key is touched
/// again before it expires, so a pass would find each once per TTL just to look
/// it up and move it.
struct Deadlines {
    /// By slot; [`i64::MAX`] for a free one, and for a key that never expires.
    at: Vec<i64>,
    /// By slot; `None` for a free one.
    keys: Vec<Option<Arc<str>>>,
    free: Vec<usize>,
    /// No deadline is earlier. The earliest one may be later: a touch leaves this as it is.
    earliest: i64,
}

/// How many slots of [`Deadlines`] a pass looks at together: it goes through
/// them one by one only when one of them is due.
const DEADLINES_READ: usize = 256;

impl Default for Deadlines {
    fn default() -> Self {
        Self { at: Vec::new(), keys: Vec::new(), free: Vec::new(), earliest: i64::MAX }
    }
}

impl Deadlines {
    /// Gives `key` a slot, and returns it.
    fn add(&mut self, key: Arc<str>, at: i64) -> usize {
        let slot = self.free.pop().unwrap_or_else(|| {
            self.at.push(i64::MAX);
            self.keys.push(None);
            self.at.len() - 1
        });
        self.keys[slot] = Some(key);
        self.set(slot, at);
        slot
    }

    fn set(&mut self, slot: usize, at: i64) {
        self.at[slot] = at;
        self.earliest = self.earliest.min(at);
    }

    /// Frees `slot`, and returns its key.
    fn remove(&mut self, slot: usize) -> Option<Arc<str>> {
        self.at[slot] = i64::MAX;
        self.free.push(slot);
        let key = self.keys[slot].take();
        if self.free.len() == self.at.len() {
            *self = Self::default();
        }
        key
    }

    /// The slots whose deadline is `until` or earlier. The caller must free
    /// each or set its deadline: until then it may not be found again.
    fn due(&mut self, until: i64) -> Vec<usize> {
        if self.earliest > until {
            return Vec::new();
        }
        let mut due = Vec::new();
        self.earliest = i64::MAX;
        for (i, slots) in self.at.chunks(DEADLINES_READ).enumerate() {
            let earliest = slots.iter().copied().fold(i64::MAX, i64::min);
            if earliest > until {
                self.earliest = self.earliest.min(earliest);
                continue;
            }
            for (slot, &at) in (i * DEADLINES_READ..).zip(slots) {
                if at > until {
                    self.earliest = self.earliest.min(at);
                } else if self.keys[slot].is_some() {
                    due.push(slot);
                }
            }
        }
        due
    }

    /// Frees the slots whose deadline is `until` or earlier, and returns their keys.
    fn take_due(&mut self, until: i64) -> Vec<Arc<str>> {
        self.due(until).into_iter().filter_map(|slot| self.remove(slot)).collect()
    }
}

/// Cached session states and their expiration queue.
#[derive(Default)]
struct SessionsState {
    entries: HashMap<Arc<str>, SessionEntry>,
    expiration: Deadlines,
}

impl SessionsState {
    /// Extends the session's entry, a moved one's too, to `deadline`; `None`
    /// when there is none.
    fn touch(&mut self, sid: &str, deadline: i64) -> Result<Option<i64>, BrokerError> {
        let Some(entry) = self.entries.get_mut(sid) else { return Ok(None) };
        self.expiration.set(entry.slot, deadline);
        if entry.moved { Err(BrokerError::session_moved()) } else { Ok(Some(deadline)) }
    }

    /// Drops the sessions whose deadline is `now` or earlier.
    fn expire(&mut self, now: i64) {
        for sid in self.expiration.take_due(now) {
            self.entries.remove(&sid);
        }
    }
}

struct SessionEntry {
    moved: bool,
    data: Vec<u8>,
    /// Its deadline in [`SessionsState::expiration`].
    slot: usize,
}

/// One presence record: a presence ID within a stream and its sessions. Its
/// texts are shared with the keys of [`PresenceState`].
struct PresenceEntry {
    /// The info's JSON ([`info_text`]), several times smaller than the decoded value.
    info: Option<Arc<str>>,
    sessions: RecordSessions,
}

/// The sessions of a presence record, never none: nearly always one.
enum RecordSessions {
    One(Arc<str>),
    Many(Vec<Arc<str>>),
}

impl PresenceEntry {
    /// Removes the session `sid` (the key it has in [`PresenceState::sessions`]);
    /// true when it was the record's last one: the caller then removes the record.
    fn remove(&mut self, sid: &Arc<str>) -> bool {
        match &mut self.sessions {
            RecordSessions::One(one) => Arc::ptr_eq(one, sid),
            RecordSessions::Many(many) => {
                if let Some(i) = many.iter().position(|s| Arc::ptr_eq(s, sid)) {
                    many.swap_remove(i);
                }
                many.is_empty()
            }
        }
    }

    /// Adds a session the record does not have.
    fn add(&mut self, sid: Arc<str>) {
        match &mut self.sessions {
            RecordSessions::One(one) => self.sessions = RecordSessions::Many(vec![Arc::clone(one), sid]),
            RecordSessions::Many(many) => many.push(sid),
        }
    }
}

/// The streams a session holds presence in, each with the session's presence
/// ID there: nearly always one.
#[derive(Default)]
enum Joined {
    #[default]
    None,
    One(Arc<str>, Arc<str>),
    #[expect(clippy::box_collection, reason = "few sessions have it: the others hold two pointers, not a table")]
    Many(Box<HashMap<Arc<str>, Arc<str>>>),
}

impl Joined {
    fn pid(&self, stream: &str) -> Option<&Arc<str>> {
        match self {
            Self::One(joined, pid) if **joined == *stream => Some(pid),
            Self::Many(many) => many.get(stream),
            _ => None,
        }
    }

    fn insert(&mut self, stream: Arc<str>, pid: Arc<str>) {
        *self = match std::mem::take(self) {
            Self::One(joined, old) if joined != stream => {
                Self::Many(Box::new(HashMap::from([(joined, old), (stream, pid)])))
            }
            Self::Many(mut many) => {
                many.insert(stream, pid);
                Self::Many(many)
            }
            _ => Self::One(stream, pid),
        };
    }

    fn remove(&mut self, stream: &str) -> Option<Arc<str>> {
        if let Self::Many(many) = self {
            return many.remove(stream);
        }
        let pid = self.pid(stream).cloned()?;
        *self = Self::None;
        Some(pid)
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::None => true,
            Self::One(..) => false,
            Self::Many(many) => many.is_empty(),
        }
    }

    fn into_vec(self) -> Vec<(Arc<str>, Arc<str>)> {
        match self {
            Self::None => Vec::new(),
            Self::One(stream, pid) => vec![(stream, pid)],
            Self::Many(many) => many.into_iter().collect(),
        }
    }
}

struct PresenceSession {
    streams: Joined,
    /// Its deadline in [`PresenceState::expiration`].
    slot: usize,
}

/// A session is in a record of `streams` exactly while its entry in
/// `sessions` names that record's stream and presence ID.
#[derive(Default)]
struct PresenceState {
    /// stream -> pid -> record
    streams: HashMap<Arc<str>, HashMap<Arc<str>, PresenceEntry>>,
    sessions: HashMap<Arc<str>, PresenceSession>,
    expiration: Deadlines,
}

impl PresenceState {
    /// Removes the sessions whose deadline is before `now`; returns the
    /// streams and presence IDs that lost their last session.
    fn expire(&mut self, now: i64) -> Vec<(Arc<str>, Arc<str>)> {
        let mut left = Vec::new();
        for sid in self.expiration.take_due(now - 1) {
            let Some(session) = self.sessions.remove(&sid) else { continue };
            for (stream, pid) in session.streams.into_vec() {
                let Some(stream_presence) = self.streams.get_mut(&stream) else { continue };
                let Some(record) = stream_presence.get_mut(&pid) else { continue };
                if record.remove(&sid) {
                    stream_presence.remove(&pid);
                    if stream_presence.is_empty() {
                        self.streams.remove(&stream);
                    }
                    left.push((stream, pid));
                }
            }
        }
        left
    }
}

/// A presence info as [`PresenceEntry`] keeps it: its JSON. `None` for JSON
/// `null`, which is a nil interface in Go: presence events omit it.
fn info_text(info: &Value) -> Option<Arc<str>> {
    (!info.is_null()).then(|| serde_json::to_string(info).expect("a JSON value has string keys").into())
}

/// The value [`info_text`] kept: the same one, numbers included. One nested
/// deeper than serde_json decodes (more than any decoded message holds, see
/// [`crate::gojson::deep::MAX_KEPT_DEPTH`]) becomes its text, as such values do
/// elsewhere (D-073).
fn info_value(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

/// State shared by a [`Memory`] broker and its expiration thread.
struct MemoryInner {
    broadcaster: Option<Arc<dyn Broadcaster>>,
    presenter: Option<Arc<dyn Presenter>>,
    config: Config,
    clock: Arc<dyn Clock>,
    tracker: StreamsTracker,
    epoch: ArcSwap<String>,
    streams: Shards<RwLock<HashMap<Arc<str>, Arc<Memstream>>>>,
    /// When each stream of `streams` is next due for the expiry pass.
    wakes: Wakes,
    sessions: Shards<Mutex<SessionsState>>,
    presence: Mutex<PresenceState>,
}

/// Stops the expiration thread (on shutdown or drop).
#[derive(Default)]
struct StopSignal {
    stopped: Mutex<bool>,
    cv: Condvar,
}

impl StopSignal {
    fn stop(&self) {
        *lock(&self.stopped) = true;
        self.cv.notify_all();
    }

    /// Waits up to `d`; true when stopped.
    fn wait(&self, d: Duration) -> bool {
        let guard = lock(&self.stopped);
        let (guard, _) =
            self.cv.wait_timeout_while(guard, d, |stopped| !*stopped).unwrap_or_else(PoisonError::into_inner);
        *guard
    }
}

/// Single-node broker keeping everything in memory (upstream `broker.Memory`).
///
/// `add` and `expire` are unexported upstream; they are public here because
/// the translated tests drive them directly.
pub struct Memory {
    inner: Arc<MemoryInner>,
    stop: Arc<StopSignal>,
}

/// How often the expiration thread runs (upstream `expireLoop`).
const EXPIRE_INTERVAL: Duration = Duration::from_secs(1);

impl Memory {
    /// Upstream `NewMemoryBroker(broadcaster, presenter, config)`, plus the clock.
    pub fn new(
        broadcaster: Option<Arc<dyn Broadcaster>>,
        presenter: Option<Arc<dyn Presenter>>,
        config: &Config,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            inner: Arc::new(MemoryInner {
                broadcaster,
                presenter,
                config: config.clone(),
                clock,
                tracker: StreamsTracker::new(),
                epoch: ArcSwap::from_pointee(nanoid(4)),
                streams: Shards::default(),
                wakes: Wakes::default(),
                sessions: Shards::default(),
                presence: Mutex::default(),
            }),
            stop: Arc::new(StopSignal::default()),
        }
    }

    pub fn epoch(&self) -> String {
        String::clone(&self.inner.epoch.load())
    }

    pub fn set_epoch(&self, epoch: &str) {
        self.inner.epoch.store(Arc::new(epoch.to_owned()));
    }

    /// Appends a message and returns its offset.
    pub fn add(&self, stream: &str, data: &str) -> u64 {
        self.inner.on_stream(stream, |s| s.add_recorded(data, &self.inner.wakes, &mut drop)).offset
    }

    /// The last offset `stream` holds or held (kept when its entries expire),
    /// 0 for a stream the broker does not have.
    pub fn last_offset(&self, stream: &str) -> u64 {
        self.inner.get(stream).map_or(0, |s| read(&s.state).offset)
    }

    /// Stores a message at an explicit offset; `ts: None` means "now".
    pub fn store(&self, stream: &str, data: &[u8], offset: u64, ts: Option<SystemTime>) -> Result<u64, BrokerError> {
        // Go converts the bytes with `string(data)`, which keeps invalid UTF-8;
        // history data is text here, so invalid sequences become U+FFFD.
        let data = String::from_utf8_lossy(data);
        self.inner.on_stream(stream, |s| s.insert(&data, offset, ts, &self.inner.wakes))
    }

    /// One expiration pass over history, sessions and presence.
    pub fn expire(&self) {
        self.inner.expire();
    }

    /// [`Broker::handle_broadcast`], returning where a stored message landed
    /// (`None` for a transient one, which is only fanned out). The fan-out
    /// gets a stream's stored messages in offset order (D-144).
    pub fn handle_broadcast_recorded(&self, msg: &StreamMessage) -> Result<Option<Recorded>, BrokerError> {
        if msg.meta.as_ref().is_some_and(|m| m.transient) {
            if let Some(b) = &self.inner.broadcaster {
                b.broadcast(msg);
            }
            return Ok(None);
        }
        // Built before the stream's order lock is taken; only the offset is set under it.
        let mut out =
            self.inner.broadcaster.as_ref().map(|b| (b, StreamMessage { epoch: self.epoch(), ..msg.clone() }));
        let mut hand_off = |recorded: Recorded| {
            if let Some((b, out)) = &mut out {
                out.offset = recorded.offset;
                b.broadcast(out);
            }
        };
        let recorded =
            self.inner.on_stream(&msg.stream, |s| s.add_recorded(&msg.data, &self.inner.wakes, &mut hand_off));
        Ok(Some(recorded))
    }

    /// Installs a stream loaded from storage: `max_offset` is its last assigned
    /// offset, `deadline` (unix seconds) when it may be dropped, and `entries`
    /// its newest entries, in ascending and contiguous offsets ending at
    /// `max_offset` (or none).
    pub fn restore_stream(
        &self,
        name: &str,
        max_offset: u64,
        deadline: i64,
        mut entries: Vec<Entry>,
    ) -> Result<(), BrokerError> {
        let contiguous = entries.windows(2).all(|w| w[1].offset == w[0].offset + 1);
        let anchored = entries.last().is_none_or(|e| e.offset == max_offset);
        if !contiguous || !anchored {
            return Err(BrokerError {
                message: format!("restored entries of {name} must be contiguous and end at offset {max_offset}"),
            });
        }
        self.inner.on_stream(name, |s| s.restore(max_offset, deadline, &mut entries, &self.inner.wakes));
        Ok(())
    }

    /// Caches session state with an explicit expiry (unix milliseconds), as
    /// loaded from storage.
    pub fn restore_session_with_deadline(&self, sid: &str, data: Vec<u8>, expires_at_ms: i64) {
        let _ = self.inner.cache_session(sid, data, expires_at_ms);
    }

    /// [`Broker::commit_session`] for serialized state; returns the expiry it
    /// set (unix milliseconds).
    pub fn commit_session_data(&self, sid: &str, data: Vec<u8>) -> Result<i64, BrokerError> {
        let deadline = self.inner.session_deadline();
        self.inner.cache_session(sid, data, deadline)?;
        Ok(deadline)
    }

    /// Cached sessions waiting to expire (upstream unexported `expireSessions.Len()`).
    pub fn expiring_sessions(&self) -> usize {
        self.inner.sessions.iter().map(|shard| lock(shard).entries.len()).sum()
    }

    /// [`Broker::touch_session`]; returns the new expiry (unix milliseconds), or
    /// `None` when nothing is cached for `sid`.
    pub fn touch_session_deadline(&self, sid: &str) -> Result<Option<i64>, BrokerError> {
        let deadline = self.inner.session_deadline();
        lock(self.inner.sessions.of(sid)).touch(sid, deadline)
    }

    /// [`Memory::touch_session_deadline`] for each of `sids`, with one expiry
    /// and taking each lock on the way once; the results are in the order of
    /// `sids`.
    pub(crate) fn touch_session_deadlines(&self, sids: &[String]) -> Vec<Result<Option<i64>, BrokerError>> {
        let deadline = self.inner.session_deadline();
        let sessions = &self.inner.sessions;
        let mut by_shard: Vec<_> = sids.iter().enumerate().map(|(i, sid)| (shard_index(sid), i)).collect();
        by_shard.sort_unstable();
        let mut touched = vec![Ok(None); sids.len()];
        for same_shard in by_shard.chunk_by(|a, b| a.0 == b.0) {
            let mut sessions = lock(sessions.at(same_shard[0].0));
            for &(_, i) in same_shard {
                touched[i] = sessions.touch(&sids[i], deadline);
            }
        }
        touched
    }
}

impl Memory {
    /// [`Broker::presence_add`], or with `replace` [`Broker::presence_replace`].
    fn join_presence(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
        replace: bool,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        let deadline = self.inner.presence_deadline();
        let text = info_text(&info);
        let (left, is_new) = {
            let mut guard = lock(&self.inner.presence);
            let PresenceState { streams, sessions, expiration } = &mut *guard;
            // Upstream registers the stream and the session before checking
            // for a presence ID mismatch; keep that order.
            let (stream, sid) = (shared_key(streams, stream), shared_key(sessions, sid));
            let stream_presence = streams.entry(Arc::clone(&stream)).or_default();
            let session = sessions.entry(Arc::clone(&sid)).or_insert_with(|| PresenceSession {
                streams: Joined::None,
                slot: expiration.add(Arc::clone(&sid), deadline),
            });
            let held = session.streams.pid(&stream).cloned();
            let joined_already = held.as_deref() == Some(pid);
            let mut left = None;
            if let Some(old) = held.filter(|_| !joined_already) {
                if !replace {
                    return Err(BrokerError { message: "presence ID mismatch".into() });
                }
                if stream_presence.get_mut(&old).is_some_and(|record| record.remove(&sid)) {
                    stream_presence.remove(&old);
                    left = Some(old);
                }
            }
            let pid = shared_key(stream_presence, pid);
            session.streams.insert(stream, Arc::clone(&pid));

            let is_new = match stream_presence.entry(pid) {
                MapEntry::Occupied(record) => {
                    let record = record.into_mut();
                    record.info = text;
                    if !joined_already {
                        record.add(sid);
                    }
                    false
                }
                MapEntry::Vacant(record) => {
                    record.insert(PresenceEntry { info: text, sessions: RecordSessions::One(sid) });
                    true
                }
            };
            (left, is_new)
        };

        if let (Some(old), Some(p)) = (left, &self.inner.presenter) {
            p.handle_leave(stream, &left_event(&old));
        }
        if !is_new {
            return Ok(None);
        }
        let ev = PresenceEvent {
            kind: PRESENCE_JOIN_TYPE.into(),
            id: pid.to_owned(),
            info: (!info.is_null()).then_some(info),
        };
        if let Some(p) = &self.inner.presenter {
            p.handle_join(stream, &ev);
        }
        Ok(Some(ev))
    }
}

/// The event of a presence ID that lost its last session.
fn left_event(pid: &str) -> PresenceEvent {
    PresenceEvent { kind: PRESENCE_LEAVE_TYPE.into(), id: pid.to_owned(), info: None }
}

impl MemoryInner {
    fn stream_or_create(&self, name: &str) -> Arc<Memstream> {
        let shard = self.streams.of(name);
        if let Some(s) = read(shard).get(name) {
            return s.clone();
        }
        let mut streams = write(shard);
        if let Some(s) = streams.get(name) {
            return s.clone();
        }
        let name: Arc<str> = name.into();
        let stream = Arc::new(Memstream::named(
            Arc::clone(&name),
            self.config.history_ttl,
            self.config.history_limit,
            self.clock.clone(),
        ));
        // Not queued yet: the write that follows (`on_stream`) queues it, and
        // a pass meanwhile leaves it alone, as if it came after the write.
        streams.insert(name, Arc::clone(&stream));
        stream
    }

    /// Runs `write` on the stream `name`, created if missing. `write` returns
    /// `None` when the expiry pass removed the stream after it was looked up;
    /// the stream is then looked up again, so every write lands in a stream
    /// the map holds. A retry needs a pass to drop this very stream between
    /// the lookup and the write, so it is rare and a second one rarer still.
    fn on_stream<R>(&self, name: &str, mut write: impl FnMut(&Memstream) -> Option<R>) -> R {
        loop {
            if let Some(done) = write(&self.stream_or_create(name)) {
                return done;
            }
        }
    }

    fn get(&self, name: &str) -> Option<Arc<Memstream>> {
        read(self.streams.of(name)).get(name).cloned()
    }

    fn now_millis(&self) -> i64 {
        unix_millis(self.clock.now())
    }

    /// When a session committed or touched now expires (unix milliseconds).
    fn session_deadline(&self) -> i64 {
        self.now_millis() + self.config.sessions_ttl * 1000
    }

    /// When a session that joined or was touched now loses its presence (unix
    /// milliseconds). Upstream never expires one with a deadline that is not
    /// positive (a clock before 1970).
    fn presence_deadline(&self) -> i64 {
        let at = self.now_millis() + self.config.presence_ttl * 1000;
        if at > 0 { at } else { i64::MAX }
    }

    /// Caches `data` for `sid` until `deadline` (unix milliseconds).
    fn cache_session(&self, sid: &str, data: Vec<u8>, deadline: i64) -> Result<(), BrokerError> {
        let mut guard = lock(self.sessions.of(sid));
        let SessionsState { entries, expiration } = &mut *guard;
        match entries.get_mut(sid) {
            Some(entry) if entry.moved => return Err(BrokerError::session_moved()),
            Some(entry) => {
                expiration.set(entry.slot, deadline);
                entry.data = data;
            }
            None => {
                let sid: Arc<str> = sid.into();
                let slot = expiration.add(Arc::clone(&sid), deadline);
                entries.insert(sid, SessionEntry { data, slot, moved: false });
            }
        }
        Ok(())
    }

    fn expire(&self) {
        self.expire_streams();
        self.expire_sessions_cache();
        self.expire_presence();
    }

    /// Expires the entries of the streams that are due and drops the streams
    /// past their deadline: what a pass over every stream would do, since the
    /// others are not due ([`Memstream`]). Only dropping a stream takes the
    /// map's write lock.
    fn expire_streams(&self) {
        let now = unix_secs(self.clock.now());
        for name in self.wakes.due(now) {
            let Some(stream) = self.get(&name).filter(|stream| stream.visit(now, &self.wakes)) else { continue };
            // Lock order: map, then stream.
            let mut streams = write(self.streams.of(&name));
            if stream.drop_if_expired(now, &self.wakes) && streams.get(&name).is_some_and(|s| Arc::ptr_eq(s, &stream)) {
                streams.remove(&name);
            }
        }
    }

    fn expire_sessions_cache(&self) {
        let now = self.now_millis();
        self.sessions.iter().for_each(|shard| lock(shard).expire(now));
    }

    fn expire_presence(&self) {
        let left = lock(&self.presence).expire(self.now_millis());
        if let Some(presenter) = &self.presenter {
            left.iter().for_each(|(stream, pid)| presenter.handle_leave(stream, &left_event(pid)));
        }
    }

    fn history_message(&self, name: &str, epoch: &str, entry: &Entry) -> StreamMessage {
        StreamMessage {
            stream: name.to_owned(),
            data: entry.data.clone(),
            offset: entry.offset,
            epoch: epoch.to_owned(),
            meta: None,
        }
    }
}

impl Drop for Memory {
    fn drop(&mut self) {
        self.stop.stop();
    }
}

impl Broker for Memory {
    /// Starts the expiration loop (one pass per second) on its own thread.
    fn start(&self) -> Result<(), BrokerError> {
        let inner = Arc::downgrade(&self.inner);
        let stop = self.stop.clone();
        std::thread::Builder::new()
            .name("cabby-broker-expire".into())
            .spawn(move || {
                while !stop.wait(EXPIRE_INTERVAL) {
                    match inner.upgrade() {
                        Some(inner) => inner.expire(),
                        None => break,
                    }
                }
            })
            .map_err(|e| BrokerError { message: format!("failed to start expiration loop: {e}") })?;
        Ok(())
    }

    fn shutdown(&self) -> Result<(), BrokerError> {
        self.stop.stop();
        Ok(())
    }

    fn announce(&self) -> String {
        let c = &self.inner.config;
        format!(
            "Using in-memory broker (epoch: {}, history limit: {}, history ttl: {}s, sessions ttl: {}s, presence ttl: {}s)",
            self.epoch(),
            c.history_limit,
            c.history_ttl,
            c.sessions_ttl,
            c.presence_ttl,
        )
    }

    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        self.handle_broadcast_recorded(msg).map(drop)
    }

    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        if let Some(b) = &self.inner.broadcaster {
            b.broadcast_command(msg);
        }
        Ok(())
    }

    fn subscribe(&self, stream: &str) -> String {
        self.inner.tracker.add(stream, &mut || {
            if let Some(b) = &self.inner.broadcaster {
                b.subscribe(stream);
            }
        });
        stream.to_owned()
    }

    fn unsubscribe(&self, stream: &str) -> String {
        self.inner.tracker.remove(stream, &mut || {
            if let Some(b) = &self.inner.broadcaster {
                b.unsubscribe(stream);
            }
        });
        stream.to_owned()
    }

    fn history_from(&self, name: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        let bepoch = self.epoch();
        if bepoch != epoch {
            return Err(BrokerError { message: format!("unknown epoch: {epoch}, current: {bepoch}") });
        }
        let stream = self.inner.get(name).ok_or_else(|| BrokerError { message: "stream not found".into() })?;
        let mut history = Vec::new();
        stream.filter_by_offset(offset, &mut |e| history.push(self.inner.history_message(name, &bepoch, e)))?;
        Ok(history)
    }

    fn history_since(&self, name: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        let Some(stream) = self.inner.get(name) else {
            return Ok(None);
        };
        let bepoch = self.epoch();
        let mut history = Vec::new();
        stream.filter_by_time(ts, &mut |e| history.push(self.inner.history_message(name, &bepoch, e)));
        Ok(Some(history))
    }

    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
        let data = session.to_cache_entry()?;
        self.commit_session_data(sid, data)?;
        Ok(())
    }

    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        Ok(lock(self.inner.sessions.of(sid)).entries.get(sid).filter(|e| !e.moved).map(|e| e.data.clone()))
    }

    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        let deadline = self.inner.session_deadline();
        let mut guard = lock(self.inner.sessions.of(sid));
        let SessionsState { entries, expiration } = &mut *guard;
        let Some(entry) = entries.get_mut(sid) else { return Ok(None) };
        if entry.moved || !take(&entry.data) {
            return Ok(None);
        }
        entry.moved = true;
        expiration.set(entry.slot, deadline);
        Ok(Some(std::mem::take(&mut entry.data)))
    }

    fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
        self.touch_session_deadline(sid)?;
        Ok(())
    }

    fn touch_sessions(&self, sids: &[String]) -> Result<Vec<String>, TouchFailures> {
        TouchFailures::of(sids, self.touch_session_deadlines(sids).into_iter().map(|touched| touched.map(drop)))
    }

    fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
        let mut guard = lock(self.inner.sessions.of(sid));
        let SessionsState { entries, expiration } = &mut *guard;
        if let Some(entry) = entries.remove(sid) {
            expiration.remove(entry.slot);
        }
        Ok(())
    }

    fn supports_presence(&self) -> bool {
        true
    }

    fn presence_add(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.join_presence(stream, sid, pid, info, false)
    }

    fn presence_replace(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.join_presence(stream, sid, pid, info, true)
    }

    fn presence_remove(&self, stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        let (pid, empty) = {
            let mut guard = lock(&self.inner.presence);
            let PresenceState { streams, sessions, expiration } = &mut *guard;
            let Some(stream_presence) = streams.get_mut(stream) else {
                return Err(BrokerError { message: "stream not found".into() });
            };

            // An unknown session has no presence ID: upstream looks for the empty one.
            let (mut pid, mut key) = (Arc::default(), None);
            if let Some(session) = sessions.get_mut(sid) {
                let Some(joined) = session.streams.remove(stream) else {
                    return Err(BrokerError { message: "presence info not found".into() });
                };
                (pid, key) = (joined, expiration.keys[session.slot].clone());
                if session.streams.is_empty() {
                    expiration.remove(session.slot);
                    sessions.remove(sid);
                }
            }

            let Some(record) = stream_presence.get_mut(&pid) else {
                return Err(BrokerError { message: "presence record not found".into() });
            };
            let empty = key.is_some_and(|sid| record.remove(&sid));
            if empty {
                stream_presence.remove(&pid);
            }
            if stream_presence.is_empty() {
                streams.remove(stream);
            }
            (pid, empty)
        };

        if !empty {
            return Ok(None);
        }
        let ev = left_event(&pid);
        if let Some(p) = &self.inner.presenter {
            p.handle_leave(stream, &ev);
        }
        Ok(Some(ev))
    }

    fn presence_info(&self, stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        let options = opts.cloned().unwrap_or_else(PresenceInfoOptions::new);
        let mut info = PresenceInfo { kind: PRESENCE_INFO_TYPE.into(), ..Default::default() };
        // Decoded once the lock is let go of.
        let mut records = Vec::new();
        if let Some(stream_presence) = lock(&self.inner.presence).streams.get(stream) {
            info.total = stream_presence.len();
            if options.return_records {
                let text = |record: &PresenceEntry| record.info.clone().filter(|_| options.include_info);
                records.extend(stream_presence.iter().map(|(pid, record)| (Arc::clone(pid), text(record))));
            }
        }
        info.records = records
            .into_iter()
            .map(|(pid, text)| PresenceEvent {
                kind: String::new(),
                id: (*pid).to_owned(),
                info: text.map(|text| info_value(&text)),
            })
            .collect();
        Ok(info)
    }

    fn touch_presence(&self, sid: &str) -> Result<(), BrokerError> {
        let deadline = self.inner.presence_deadline();
        let mut guard = lock(&self.inner.presence);
        let PresenceState { sessions, expiration, .. } = &mut *guard;
        if let Some(session) = sessions.get_mut(sid) {
            expiration.set(session.slot, deadline);
        }
        Ok(())
    }

    fn peak(&self, name: &str) -> Result<Option<StreamMessage>, BrokerError> {
        let Some(stream) = self.inner.get(name) else {
            return Ok(None);
        };
        match stream.peak() {
            0 => Ok(None),
            offset => Ok(Some(StreamMessage { offset, epoch: self.epoch(), ..Default::default() })),
        }
    }

    fn latest_message(&self, name: &str) -> Result<Option<StreamMessage>, BrokerError> {
        let entry = self.inner.get(name).and_then(|stream| stream.latest());
        Ok(entry.map(|e| StreamMessage {
            stream: name.to_owned(),
            data: e.data,
            offset: e.offset,
            epoch: self.epoch(),
            meta: None,
        }))
    }

    fn stream_incarnation(&self, name: &str) -> Result<Option<i128>, BrokerError> {
        Ok(Some(self.inner.get(name).map_or(0, |stream| stream.incarnation.into())))
    }
}

/// NATS connection settings (upstream `nats.NATSConfig`, used by the NATS broker).
pub use crate::nats::NatsConfig;

mod delivered;
mod nats;

pub use delivered::DeliveredPresence;
pub use nats::{JETSTREAM_READY_TIMEOUT, Nats};

mod order;

pub use order::{DeliveryOrder, Ticket};

mod sqlite;

pub use sqlite::{
    LOCK_TIMEOUT, LoadReport, NoopObserver, OpKind, Previous, QUEUE_CAPACITY, SHUTDOWN_BUDGET, SqliteBroker,
    SqliteObserver, SqliteOptions, journal_paths as sqlite_journal_paths, lock_path as sqlite_lock_path,
};

/// Broker without history, presence or session cache: every call goes straight
/// to the broadcaster (upstream `broker.NewLegacyBroker(broadcaster)`, used by
/// single-node setups and by node tests).
pub struct Legacy {
    broadcaster: Arc<dyn Broadcaster>,
    tracker: StreamsTracker,
}

impl Legacy {
    pub fn new(broadcaster: Arc<dyn Broadcaster>) -> Self {
        Self { broadcaster, tracker: StreamsTracker::new() }
    }
}

fn unsupported(what: &str) -> BrokerError {
    BrokerError { message: format!("{what} not supported") }
}

impl Broker for Legacy {
    fn start(&self) -> Result<(), BrokerError> {
        Ok(())
    }
    fn shutdown(&self) -> Result<(), BrokerError> {
        Ok(())
    }
    fn announce(&self) -> String {
        "Using no-op (legacy) broker".into()
    }
    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        self.broadcaster.broadcast(msg);
        Ok(())
    }
    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        self.broadcaster.broadcast_command(msg);
        Ok(())
    }
    fn subscribe(&self, stream: &str) -> String {
        self.tracker.add(stream, &mut || self.broadcaster.subscribe(stream));
        stream.to_owned()
    }
    fn unsubscribe(&self, stream: &str) -> String {
        self.tracker.remove(stream, &mut || self.broadcaster.unsubscribe(stream));
        stream.to_owned()
    }
    fn history_from(&self, _stream: &str, _epoch: &str, _offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        Err(unsupported("history"))
    }
    fn history_since(&self, _stream: &str, _ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        Err(unsupported("history"))
    }
    fn commit_session(&self, _sid: &str, _session: &dyn Cacheable) -> Result<(), BrokerError> {
        Ok(())
    }
    fn restore_session(&self, _sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        Ok(None)
    }
    fn take_session(&self, _sid: &str, _take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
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
        _info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        Err(unsupported("presence"))
    }
    fn presence_remove(&self, _stream: &str, _sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        Err(unsupported("presence"))
    }
    fn presence_info(&self, _stream: &str, _opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        Err(unsupported("presence"))
    }
    fn touch_presence(&self, _sid: &str) -> Result<(), BrokerError> {
        Ok(())
    }
    fn peak(&self, _stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        Err(unsupported("history"))
    }
}

/// A clock tests move by hand (shared by the memory and SQLite broker tests).
#[cfg(test)]
pub(crate) mod test_clock {
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use super::{Clock, lock};

    /// Where every [`TestClock`] starts, in unix seconds.
    pub(crate) const T0: i64 = 1_700_000_000;

    pub(crate) struct TestClock(Mutex<SystemTime>);

    impl TestClock {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self(Mutex::new(UNIX_EPOCH + Duration::from_secs(T0.unsigned_abs()))))
        }

        pub(crate) fn advance(&self, d: Duration) {
            *lock(&self.0) += d;
        }
    }

    impl Clock for TestClock {
        fn now(&self) -> SystemTime {
            *lock(&self.0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::StreamMessageMetadata;

    use super::test_clock::TestClock;

    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);

    impl Broadcaster for Recorder {
        fn broadcast(&self, msg: &StreamMessage) {
            lock(&self.0).push(format!("broadcast {} {} {}", msg.stream, msg.offset, msg.epoch));
        }
        fn broadcast_command(&self, msg: &RemoteCommandMessage) {
            lock(&self.0).push(format!("command {}", msg.command));
        }
        fn subscribe(&self, stream: &str) {
            lock(&self.0).push(format!("subscribe {stream}"));
        }
        fn unsubscribe(&self, stream: &str) {
            lock(&self.0).push(format!("unsubscribe {stream}"));
        }
    }

    /// Records the joins and leaves it is told of: `join <stream> <id>`.
    #[derive(Default)]
    struct Announced(Mutex<Vec<String>>);

    impl Presenter for Announced {
        fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
            lock(&self.0).push(format!("join {stream} {}", msg.id));
        }
        fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
            lock(&self.0).push(format!("leave {stream} {}", msg.id));
        }
    }

    fn msg(stream: &str, transient: bool) -> StreamMessage {
        StreamMessage {
            stream: stream.into(),
            data: "x".into(),
            meta: transient.then(|| StreamMessageMetadata { transient: true, ..Default::default() }),
            ..Default::default()
        }
    }

    #[test]
    fn memory_handle_broadcast_stores_unless_transient() {
        let rec = Arc::new(Recorder::default());
        let broker = Memory::new(Some(rec.clone()), None, &Config::new(), TestClock::new());
        broker.set_epoch("e1");

        broker.handle_broadcast(&msg("s", false)).unwrap();
        broker.handle_broadcast(&msg("s", true)).unwrap();
        broker.handle_broadcast(&msg("s", false)).unwrap();

        assert_eq!(*lock(&rec.0), ["broadcast s 1 e1", "broadcast s 0 ", "broadcast s 2 e1"]);
        assert_eq!(2, broker.history_since("s", 0).unwrap().unwrap_or_default().len());
    }

    #[test]
    fn memory_handle_broadcast_recorded_reports_offset_and_timestamp() {
        let clock = TestClock::new();
        let rec = Arc::new(Recorder::default());
        let broker = Memory::new(Some(rec.clone()), None, &Config::new(), clock.clone());
        broker.set_epoch("e1");

        assert_eq!(
            Some(Recorded { offset: 1, timestamp: 1_700_000_000 }),
            broker.handle_broadcast_recorded(&msg("s", false)).unwrap()
        );
        clock.advance(Duration::from_secs(2));
        assert_eq!(None, broker.handle_broadcast_recorded(&msg("s", true)).unwrap());
        assert_eq!(
            Some(Recorded { offset: 2, timestamp: 1_700_000_002 }),
            broker.handle_broadcast_recorded(&msg("s", false)).unwrap()
        );

        // Fan-out and storage are exactly handle_broadcast's.
        assert_eq!(*lock(&rec.0), ["broadcast s 1 e1", "broadcast s 0 ", "broadcast s 2 e1"]);
        assert_eq!(2, broker.history_since("s", 0).unwrap().unwrap_or_default().len());
    }

    #[test]
    fn memory_concurrent_recorded_broadcasts_get_distinct_offsets() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        let offsets: Vec<u64> = std::thread::scope(|s| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        (0..50)
                            .map(|_| broker.handle_broadcast_recorded(&msg("s", false)).unwrap().unwrap().offset)
                            .collect::<Vec<u64>>()
                    })
                })
                .collect();
            workers.into_iter().flat_map(|w| w.join().unwrap()).collect()
        });

        let mut unique = offsets.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(offsets.len(), unique.len(), "every broadcast got its own offset");
        assert_eq!((1..=400).collect::<Vec<u64>>(), unique);
    }

    #[test]
    fn memory_restore_stream_installs_offset_and_entries() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        let epoch = broker.epoch();
        let entries = vec![
            Entry { offset: 7, timestamp: 1_700_000_000, data: "g".into() },
            Entry { offset: 8, timestamp: 1_700_000_000, data: "h".into() },
        ];
        broker.restore_stream("s", 8, 1_700_003_000, entries).unwrap();

        let stored: Vec<(u64, String)> =
            broker.history_since("s", 0).unwrap().unwrap_or_default().into_iter().map(|m| (m.offset, m.data)).collect();
        assert_eq!(vec![(7, "g".to_owned()), (8, "h".to_owned())], stored);
        // A client that saw offset 7 gets 8 (filter_by_offset needs the offset within the stored range).
        let after: Vec<u64> = broker.history_from("s", &epoch, 7).unwrap().into_iter().map(|m| m.offset).collect();
        assert_eq!(vec![8], after);
        assert_eq!(Some(8), broker.peak("s").unwrap().map(|m| m.offset));
        assert_eq!(9, broker.add("s", "i"), "the next broadcast continues after the restored offset");
    }

    /// A history request from a position past every offset is refused, also
    /// for a stream restored with an entry at offset 0. Before, the offset
    /// arithmetic overflowed there (a panic in debug builds).
    #[test]
    fn a_position_past_every_offset_is_refused() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        let epoch = broker.epoch();
        let entries = vec![
            Entry { offset: 0, timestamp: 1_700_000_000, data: "a".into() },
            Entry { offset: 1, timestamp: 1_700_000_000, data: "b".into() },
        ];
        broker.restore_stream("s", 1, 1_700_003_000, entries).unwrap();
        let past = broker.history_from("s", &epoch, u64::MAX).map(|m| m.len()).map_err(|e| e.message);
        assert_eq!(Err("requested offset couldn't be found: 18446744073709551615, latest: 1".to_owned()), past);
        assert_eq!(Ok(1), broker.history_from("s", &epoch, 0).map(|m| m.len()).map_err(|e| e.message));
    }

    #[test]
    fn memory_restored_empty_stream_keeps_its_offset_until_its_deadline() {
        let clock = TestClock::new();
        let broker = Memory::new(None, None, &Config::new(), clock.clone());
        broker.restore_stream("s", 5, 1_700_000_010, Vec::new()).unwrap();

        broker.expire();
        assert_eq!(Some(vec![]), broker.history_since("s", 0).unwrap(), "kept before its deadline");
        assert_eq!(None, broker.peak("s").unwrap(), "no entries");

        clock.advance(Duration::from_secs(11));
        broker.expire();
        assert_eq!(None, broker.history_since("s", 0).unwrap(), "dropped after its deadline");
        assert_eq!(1, broker.add("s", "x"));
    }

    #[test]
    fn memory_restored_empty_stream_continues_after_its_offset() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        broker.restore_stream("s", 5, 1_700_000_010, Vec::new()).unwrap();
        assert_eq!(6, broker.add("s", "x"));
    }

    #[test]
    fn memory_restore_stream_rejects_gaps_and_unanchored_tails() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        let e = |offset| Entry { offset, timestamp: 1_700_000_000, data: String::new() };

        assert!(broker.restore_stream("gap", 3, 0, vec![e(1), e(3)]).is_err());
        assert!(broker.restore_stream("unanchored", 4, 0, vec![e(2), e(3)]).is_err());
        assert!(broker.restore_stream("ok", 3, 0, vec![e(2), e(3)]).is_ok());
        assert_eq!(None, broker.history_since("gap", 0).unwrap(), "a refused stream is not created");
    }

    #[test]
    fn memory_restored_session_keeps_its_original_expiry() {
        let clock = TestClock::new();
        let broker = Memory::new(None, None, &Config::new(), clock.clone());
        // Expires 2 s from now, not sessions_ttl (300 s) from now.
        broker.restore_session_with_deadline("sid", b"state".to_vec(), 1_700_000_002_000);
        assert_eq!(Some(b"state".to_vec()), broker.restore_session("sid").unwrap());

        clock.advance(Duration::from_millis(1_999));
        broker.expire();
        assert!(broker.restore_session("sid").unwrap().is_some(), "still cached 1 ms before its expiry");

        clock.advance(Duration::from_millis(1));
        broker.expire();
        assert_eq!(None, broker.restore_session("sid").unwrap(), "expired at its original deadline");
    }

    #[test]
    fn memory_session_commit_and_touch_report_their_expiry() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.sessions_ttl = 10;
        let broker = Memory::new(None, None, &config, clock.clone());

        assert_eq!(None, broker.touch_session_deadline("sid").unwrap(), "nothing cached yet");
        assert_eq!(1_700_000_010_000, broker.commit_session_data("sid", b"a".to_vec()).unwrap());
        clock.advance(Duration::from_secs(3));
        assert_eq!(Some(1_700_000_013_000), broker.touch_session_deadline("sid").unwrap());
        assert_eq!(Some(b"a".to_vec()), broker.restore_session("sid").unwrap());
    }

    #[test]
    fn memory_commit_and_touch_session_still_expire_after_the_ttl() {
        struct State;
        impl Cacheable for State {
            fn to_cache_entry(&self) -> Result<Vec<u8>, BrokerError> {
                Ok(b"state".to_vec())
            }
        }
        let clock = TestClock::new();
        let mut config = Config::new();
        config.sessions_ttl = 1;
        let broker = Memory::new(None, None, &config, clock.clone());

        broker.commit_session("sid", &State).unwrap();
        clock.advance(Duration::from_millis(600));
        broker.touch_session("sid").unwrap();
        clock.advance(Duration::from_millis(600));
        broker.expire();
        assert!(broker.restore_session("sid").unwrap().is_some(), "the touch moved the expiry");
        clock.advance(Duration::from_millis(400));
        broker.expire();
        assert_eq!(None, broker.restore_session("sid").unwrap());
    }

    /// A take for a restore returns the state and removes it, so it is taken
    /// once; a take the caller refuses leaves it; nothing cached, nothing is
    /// shown.
    #[test]
    fn memory_a_session_is_taken_once() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        broker.commit_session_data("sid", b"state".to_vec()).unwrap();
        broker.commit_session_data("refused", b"kept".to_vec()).unwrap();
        let mut shown = Vec::new();
        let mut record = |data: &[u8], answer: bool| {
            shown.push(data.to_vec());
            answer
        };
        assert_eq!(Some(b"state".to_vec()), broker.take_session("sid", &mut |d| record(d, true)).unwrap());
        assert_eq!(None, broker.take_session("sid", &mut |d| record(d, true)).unwrap(), "taken once");
        assert_eq!(None, broker.restore_session("sid").unwrap());
        assert_eq!(2, broker.expiring_sessions(), "the moved entry still expires");
        assert_eq!(None, broker.take_session("refused", &mut |d| record(d, false)).unwrap());
        assert_eq!(Some(b"kept".to_vec()), broker.restore_session("refused").unwrap());
        assert_eq!(vec![b"state".to_vec(), b"kept".to_vec()], shown);
    }

    #[test]
    fn memory_take_session_extends_moved_expiry() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.sessions_ttl = 1;
        let broker = Memory::new(None, None, &config, clock.clone());
        broker.commit_session_data("sid", b"state".to_vec()).unwrap();
        clock.advance(Duration::from_millis(800));
        assert_eq!(Some(b"state".to_vec()), broker.take_session("sid", &mut |_| true).unwrap());
        clock.advance(Duration::from_millis(500));
        broker.expire();
        assert_eq!(
            "session moved",
            broker.commit_session_data("sid", b"old".to_vec()).unwrap_err().message,
            "moved marker stays active for a full sessions_ttl after the move"
        );
        clock.advance(Duration::from_millis(600));
        broker.expire();
        broker.commit_session_data("sid", b"fresh".to_vec()).unwrap();
    }

    /// A store that deletes by version: an entry written again between the
    /// read and the delete is read and shown again; one taken meanwhile is
    /// gone; one written again on every attempt is not taken, which is told
    /// apart from an entry that is not there.
    #[test]
    fn take_by_compare_reads_an_entry_written_meanwhile_again() {
        let versions = Mutex::new(vec![(b"v1".to_vec(), 1), (b"v2".to_vec(), 2)]);
        let mut shown = Vec::new();
        let taken = take_by_compare(
            &mut |data| {
                shown.push(data.to_vec());
                true
            },
            || Ok(lock(&versions).first().cloned()),
            |_, version| {
                let mut versions = lock(&versions);
                let current = versions.remove(0).1 == version && versions.is_empty();
                Ok(current)
            },
        );
        assert_eq!(Ok(Some(b"v2".to_vec())), taken);
        assert_eq!(vec![b"v1".to_vec(), b"v2".to_vec()], shown);

        let gone = take_by_compare(&mut |_| true, || Ok(None::<(Vec<u8>, ())>), |_, ()| Ok(true));
        assert_eq!(Ok(None), gone);

        let attempts = std::cell::Cell::new(0);
        let busy = take_by_compare(
            &mut |_| true,
            || {
                attempts.set(attempts.get() + 1);
                Ok(Some((b"busy".to_vec(), ())))
            },
            |_, ()| Ok(false),
        );
        let changing = BrokerError { message: SESSION_KEPT_CHANGING.to_owned() };
        assert_eq!((Err(changing), TAKE_ATTEMPTS), (busy, attempts.get()));
    }

    /// Takes of one session at the same moment: exactly one gets it.
    #[test]
    fn memory_a_session_taken_at_the_same_moment_is_taken_once() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        broker.commit_session_data("sid", b"state".to_vec()).unwrap();
        let barrier = std::sync::Barrier::new(8);
        let taken = std::thread::scope(|s| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        barrier.wait();
                        broker.take_session("sid", &mut |_| true).unwrap()
                    })
                })
                .collect();
            workers.into_iter().filter_map(|w| w.join().unwrap()).collect::<Vec<_>>()
        });
        assert_eq!(vec![b"state".to_vec()], taken);
    }

    #[test]
    fn memory_subscribe_is_reference_counted() {
        let rec = Arc::new(Recorder::default());
        let broker = Memory::new(Some(rec.clone()), None, &Config::new(), TestClock::new());

        assert_eq!("s", broker.subscribe("s"));
        broker.subscribe("s");
        broker.unsubscribe("s");
        broker.unsubscribe("s");

        assert_eq!(*lock(&rec.0), ["subscribe s", "unsubscribe s"]);
    }

    #[test]
    fn memory_streams_outlive_history_ten_times_the_ttl() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 1;
        let broker = Memory::new(None, None, &config, clock.clone());

        broker.add("s", "a");
        clock.advance(Duration::from_secs(5));
        broker.expire();
        // Entries are gone; the stream (and its offset) is kept.
        assert_eq!(Some(vec![]), broker.history_since("s", 0).unwrap());
        assert_eq!(2, broker.add("s", "b"));

        clock.advance(Duration::from_secs(11));
        broker.expire();
        assert_eq!(None, broker.history_since("s", 0).unwrap());
        assert_eq!(1, broker.add("s", "c"));
    }

    /// Polls `done` until it holds or `limit` passes.
    fn eventually(limit: Duration, what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + limit;
        while !done() {
            assert!(std::time::Instant::now() < deadline, "{what} within {limit:?}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The expiration loop `start` runs (upstream `expireLoop`, one pass a
    /// second) expires history, cached sessions and presence on its own, and
    /// stops with `shutdown`. The other tests call `expire` directly.
    #[test]
    fn memory_expiry_loop_runs_until_shutdown() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 1;
        config.sessions_ttl = 1;
        config.presence_ttl = 1;
        let broker = Memory::new(None, None, &config, clock.clone());
        broker.start().unwrap();

        broker.add("s", "a");
        struct State;
        impl Cacheable for State {
            fn to_cache_entry(&self) -> Result<Vec<u8>, BrokerError> {
                Ok(b"state".to_vec())
            }
        }
        broker.commit_session("sid", &State).unwrap();
        broker.presence_add("s", "sid", "pid", Value::Null).unwrap();
        assert_eq!(1, broker.history_since("s", 0).unwrap().unwrap_or_default().len());
        assert!(broker.restore_session("sid").unwrap().is_some());

        clock.advance(Duration::from_secs(5));
        let limit = EXPIRE_INTERVAL * 3;
        eventually(limit, "history expires", || broker.history_since("s", 0).unwrap() == Some(vec![]));
        eventually(limit, "the cached session expires", || broker.restore_session("sid").unwrap().is_none());
        eventually(limit, "presence expires", || broker.presence_info("s", None).unwrap().total == 0);
        // The stream itself is dropped ten history TTLs after its last message.
        clock.advance(Duration::from_secs(11));
        eventually(limit, "the stream expires", || broker.history_since("s", 0).unwrap().is_none());

        broker.shutdown().unwrap();
        // Give the loop time to observe the stop, then make everything stale:
        // nothing expires any more.
        std::thread::sleep(Duration::from_millis(100));
        broker.add("t", "b");
        clock.advance(Duration::from_secs(60));
        std::thread::sleep(EXPIRE_INTERVAL * 2 + Duration::from_millis(200));
        assert_eq!(1, broker.history_since("t", 0).unwrap().unwrap_or_default().len());
    }

    #[test]
    fn memory_history_from_reports_offsets_out_of_range() {
        let mut config = Config::new();
        config.history_limit = 2;
        let broker = Memory::new(None, None, &config, TestClock::new());
        let epoch = broker.epoch();
        assert_eq!(4, epoch.len());

        assert_eq!("stream not found", broker.history_from("s", &epoch, 0).unwrap_err().message);
        for d in ["a", "b", "c"] {
            broker.add("s", d);
        }
        assert_eq!(
            "requested offset couldn't be found: 1, lowest: 2",
            broker.history_from("s", &epoch, 1).unwrap_err().message
        );
        assert_eq!(
            "requested offset couldn't be found: 5, latest: 3",
            broker.history_from("s", &epoch, 5).unwrap_err().message
        );
        assert_eq!(Vec::<StreamMessage>::new(), broker.history_from("s", &epoch, 3).unwrap());
    }

    /// A replace removes the presence the session holds in the stream under
    /// another ID (its leave announced when the session was the ID's last),
    /// then joins it: other streams and sessions keep theirs. Without such
    /// presence it is a join; with the same ID, a join's update.
    #[test]
    fn memory_presence_replace_removes_the_other_id_first() {
        let presenter = Arc::new(Announced::default());
        let broker = Memory::new(None, Some(presenter.clone()), &Config::new(), TestClock::new());
        broker.presence_add("room", "s1", "alice", Value::from("a")).unwrap();
        broker.presence_add("room", "s2", "alice", Value::from("a")).unwrap();
        broker.presence_add("hall", "s1", "alice", Value::from("a")).unwrap();
        lock(&presenter.0).clear();

        let joined = broker.presence_replace("room", "s1", "bob", Value::from("b")).unwrap();
        assert_eq!(
            Some(PresenceEvent { kind: PRESENCE_JOIN_TYPE.into(), id: "bob".into(), info: Some("b".into()) }),
            joined
        );
        assert_eq!(*lock(&presenter.0), ["join room bob"], "alice still has s2");
        broker.presence_replace("room", "s2", "carol", Value::from("c")).unwrap();
        assert_eq!(*lock(&presenter.0), ["join room bob", "leave room alice", "join room carol"]);
        let ids = |stream: &str| {
            let mut ids: Vec<String> =
                broker.presence_info(stream, None).unwrap().records.into_iter().map(|r| r.id).collect();
            ids.sort();
            ids
        };
        assert_eq!(vec!["bob", "carol"], ids("room"));
        assert_eq!(vec!["alice"], ids("hall"), "the session's other streams keep theirs");

        assert_eq!(None, broker.presence_replace("room", "s1", "bob", Value::from("b2")).unwrap(), "same ID");
        broker.presence_replace("lobby", "s3", "dan", Value::Null).unwrap();
        assert_eq!(Some("join lobby dan"), lock(&presenter.0).last().map(String::as_str), "nothing to replace");
        assert_eq!(Ok(Some("bob".to_owned())), broker.presence_remove("room", "s1").map(|e| e.map(|e| e.id)));
    }

    #[test]
    fn memory_presence_remove_errors() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        assert_eq!("stream not found", broker.presence_remove("a", "s1").unwrap_err().message);

        broker.presence_add("a", "s1", "u1", Value::Null).unwrap();
        broker.presence_add("b", "s2", "u2", Value::Null).unwrap();
        assert_eq!("presence info not found", broker.presence_remove("a", "s2").unwrap_err().message);
        assert_eq!("presence record not found", broker.presence_remove("a", "s3").unwrap_err().message);

        let ids = broker
            .presence_info("a", Some(&PresenceInfoOptions { return_records: true, include_info: false }))
            .unwrap();
        assert_eq!(ids.records.len(), 1);
        assert!(ids.records[0].info.is_none());
        let info = broker.presence_info("a", Some(&PresenceInfoOptions::default())).unwrap();
        assert_eq!((PRESENCE_INFO_TYPE, 1, 0), (info.kind.as_str(), info.total, info.records.len()));
    }

    #[test]
    fn memory_presence_expiry_reports_leaves() {
        struct Leaves(Mutex<Vec<(String, String)>>);
        impl Presenter for Leaves {
            fn handle_join(&self, _: &str, _: &PresenceEvent) {}
            fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
                lock(&self.0).push((stream.into(), msg.id.clone()));
            }
        }

        let clock = TestClock::new();
        let leaves = Arc::new(Leaves(Mutex::new(Vec::new())));
        let mut config = Config::new();
        config.presence_ttl = 1;
        let broker = Memory::new(None, Some(leaves.clone()), &config, clock.clone());

        broker.presence_add("a", "s1", "u1", Value::Null).unwrap();
        clock.advance(Duration::from_millis(1001));
        broker.expire();

        assert_eq!(*lock(&leaves.0), [("a".to_owned(), "u1".to_owned())]);
        assert_eq!(0, broker.presence_info("a", None).unwrap().total);
    }

    #[test]
    fn legacy_broker_has_no_history_or_presence() {
        let rec = Arc::new(Recorder::default());
        let broker = Legacy::new(rec.clone());

        broker.subscribe("s");
        broker.subscribe("s");
        broker.handle_broadcast(&msg("s", false)).unwrap();
        broker.unsubscribe("s");
        broker.unsubscribe("s");

        assert_eq!(*lock(&rec.0), ["subscribe s", "broadcast s 0 ", "unsubscribe s"]);
        assert_eq!("history not supported", broker.history_from("s", "", 0).unwrap_err().message);
        assert_eq!("presence not supported", broker.presence_info("s", None).unwrap_err().message);
        assert_eq!("presence not supported", broker.presence_replace("s", "x", "u", Value::Null).unwrap_err().message);
        assert!(!broker.supports_presence());
        assert_eq!(None, broker.restore_session("x").unwrap());
    }

    #[test]
    fn memory_shutdown_stops_the_expiration_thread() {
        let broker = Memory::new(None, None, &Config::new(), Arc::new(SystemClock));
        broker.start().unwrap();
        broker.shutdown().unwrap();
        assert!(broker.stop.wait(Duration::ZERO));
    }

    /// A [`TestClock`] that stops the first `now()` call made on the thread
    /// named `paused` until [`PausingClock::resume`]: a writer reads the clock
    /// after it has looked up its stream and before it locks it. Every wait
    /// has a deadline.
    struct PausingClock {
        clock: Arc<TestClock>,
        paused: &'static str,
        armed: Mutex<bool>,
        reached: Channel,
        resumed: Channel,
    }

    struct Channel {
        tx: Mutex<std::sync::mpsc::Sender<()>>,
        rx: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl Channel {
        fn new() -> Self {
            let (tx, rx) = std::sync::mpsc::channel();
            Self { tx: Mutex::new(tx), rx: Mutex::new(rx) }
        }

        fn send(&self) {
            lock(&self.tx).send(()).unwrap();
        }

        fn recv(&self, what: &str) {
            lock(&self.rx).recv_timeout(Duration::from_secs(10)).unwrap_or_else(|e| panic!("{what}: {e}"));
        }
    }

    impl PausingClock {
        fn new(paused: &'static str) -> Arc<Self> {
            Arc::new(Self {
                clock: TestClock::new(),
                paused,
                armed: Mutex::new(true),
                reached: Channel::new(),
                resumed: Channel::new(),
            })
        }

        /// Returns once the paused thread is waiting in `now()`.
        fn wait_paused(&self) {
            self.reached.recv("the writer reads the clock");
        }

        fn resume(&self) {
            self.resumed.send();
        }
    }

    impl Clock for PausingClock {
        fn now(&self) -> SystemTime {
            let pause = std::thread::current().name() == Some(self.paused) && std::mem::take(&mut *lock(&self.armed));
            if pause {
                self.reached.send();
                self.resumed.recv("the test resumes the writer");
            }
            self.clock.now()
        }
    }

    /// Runs `write` on a thread named `writer` that stops in its first clock
    /// read, runs one expiry pass meanwhile, then lets the writer finish.
    fn write_across_an_expiry_pass<R: Send + 'static>(
        broker: &Arc<Memory>,
        clock: &PausingClock,
        write: impl FnOnce(&Memory) -> R + Send + 'static,
    ) -> R {
        let b = broker.clone();
        let writer = std::thread::Builder::new().name("writer".into()).spawn(move || write(&b)).unwrap();
        clock.wait_paused();
        broker.expire();
        clock.resume();
        writer.join().unwrap()
    }

    /// The stored `(offset, data)` of `name`, `None` when the broker has no such stream.
    fn stored(broker: &Memory, name: &str) -> Option<Vec<(u64, String)>> {
        broker.history_since(name, i64::MIN).unwrap().map(|h| h.into_iter().map(|m| (m.offset, m.data)).collect())
    }

    /// An entry written before its stream's wake-up time does not change when
    /// the older entry expires: each one expires in the second after its TTL.
    #[test]
    fn memory_entries_expire_one_by_one_after_their_ttl() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 2;
        let broker = Memory::new(None, None, &config, clock.clone());
        broker.add("s", "a");
        clock.advance(Duration::from_secs(1));
        broker.add("s", "b");
        clock.advance(Duration::from_secs(1));
        broker.expire();
        assert_eq!(Some(vec![(1, "a".into()), (2, "b".into())]), stored(&broker, "s"), "nothing is older than 2 s");
        clock.advance(Duration::from_secs(1));
        broker.expire();
        assert_eq!(Some(vec![(2, "b".into())]), stored(&broker, "s"), "a is older than 2 s");
        clock.advance(Duration::from_secs(1));
        broker.expire();
        assert_eq!(Some(vec![]), stored(&broker, "s"), "the stream stays, without entries");
        assert_eq!(3, broker.add("s", "c"), "and keeps its offsets");
    }

    /// A stream whose entries all expired waits for its deadline; a message
    /// written to it then expires after its own TTL, not at the deadline.
    #[test]
    fn memory_an_emptied_stream_written_again_expires_the_new_entry_on_time() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 1;
        let broker = Memory::new(None, None, &config, clock.clone());
        broker.add("s", "a");
        clock.advance(Duration::from_secs(2));
        broker.expire();
        assert_eq!(Some(vec![]), stored(&broker, "s"));
        broker.add("s", "b");
        clock.advance(Duration::from_secs(2));
        broker.expire();
        assert_eq!(Some(vec![]), stored(&broker, "s"), "b expired one TTL after it was written");
        // Ten TTLs after the last message, the stream is dropped.
        clock.advance(Duration::from_secs(9));
        broker.expire();
        assert_eq!(None, stored(&broker, "s"));
        assert_eq!(1, broker.add("s", "c"), "a new stream");
    }

    /// A message stored with an old timestamp expires at the next pass, as a
    /// pass over every stream would expire it.
    #[test]
    fn memory_a_message_stored_with_an_old_timestamp_expires_at_the_next_pass() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 10;
        let broker = Memory::new(None, None, &config, clock.clone());
        broker.add("s", "a");
        broker.expire();
        let old = clock.now() - Duration::from_secs(60);
        broker.store("t", b"old", 1, Some(old)).unwrap();
        broker.store("s", b"later", 5, Some(old)).unwrap();
        broker.expire();
        assert_eq!(Some(vec![]), stored(&broker, "t"));
        assert_eq!(
            Some(vec![(1, "a".into()), (5, "later".into())]),
            stored(&broker, "s"),
            "behind a newer entry, an old one waits for it, as before"
        );
    }

    /// A store that fails into a new stream leaves it without a deadline: the
    /// next pass drops it.
    #[test]
    fn memory_a_stream_left_by_a_failed_store_is_dropped_by_the_next_pass() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        assert!(broker.store("s", b"m", 0, None).is_err());
        assert_eq!(Some(vec![]), stored(&broker, "s"));
        broker.expire();
        assert_eq!(None, stored(&broker, "s"));
    }

    /// Each new stream is queued once, by its first write.
    #[test]
    fn memory_a_new_stream_is_queued_once() {
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        for i in 0..100 {
            broker.add(&format!("s{i}"), "a");
            broker.add(&format!("s{i}"), "b");
        }
        assert_eq!(100, broker.inner.wakes.len());
    }

    /// Streams with the same wake-up time are all handled by one pass, and a
    /// pass with nothing due leaves the queue as it is.
    #[test]
    fn memory_streams_due_at_the_same_time_expire_together() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 1;
        let broker = Memory::new(None, None, &config, clock.clone());
        for i in 0..100 {
            broker.add(&format!("s{i}"), "a");
        }
        broker.expire();
        let queued = broker.inner.wakes.len();
        assert_eq!(100, queued, "one wake-up per stream");
        broker.expire();
        assert_eq!(queued, broker.inner.wakes.len(), "nothing was due");
        clock.advance(Duration::from_secs(2));
        broker.expire();
        assert!((0..100).all(|i| stored(&broker, &format!("s{i}")) == Some(vec![])));
    }

    /// A stream written all the time stays queued about once: writes that move
    /// its wake-up time later do not queue it again.
    #[test]
    fn memory_a_busy_stream_stays_queued_once() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 3;
        config.history_limit = 5;
        let broker = Memory::new(None, None, &config, clock.clone());
        for _ in 0..50 {
            for _ in 0..10 {
                broker.add("s", "m");
            }
            clock.advance(Duration::from_secs(1));
            broker.expire();
        }
        assert!(broker.inner.wakes.len() <= 2, "{} queued", broker.inner.wakes.len());
        assert_eq!(5, stored(&broker, "s").unwrap().len());
    }

    /// A stream dropped while a stale wake-up for it is queued, then created
    /// again: the new stream is not affected by the old one's entries.
    #[test]
    fn memory_a_stream_created_again_ignores_the_old_streams_wake_ups() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 1;
        let broker = Memory::new(None, None, &config, clock.clone());
        broker.add("s", "a");
        clock.advance(Duration::from_secs(5));
        broker.add("s", "b"); // queues nothing new: its wake-up (a's expiry) is earlier
        clock.advance(Duration::from_secs(11));
        broker.expire();
        assert_eq!(None, stored(&broker, "s"), "past its deadline");
        broker.add("s", "c");
        broker.expire();
        assert_eq!(Some(vec![(1, "c".into())]), stored(&broker, "s"));
        clock.advance(Duration::from_secs(1));
        broker.expire();
        assert_eq!(Some(vec![(1, "c".into())]), stored(&broker, "s"), "c is not older than the TTL yet");
        clock.advance(Duration::from_secs(1));
        broker.expire();
        assert_eq!(Some(vec![]), stored(&broker, "s"));
    }

    /// A restore into a stream queued for later installs entries and a deadline
    /// that may be due sooner: the next pass expires and drops on time.
    #[test]
    fn memory_a_restore_reschedules_its_stream() {
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = 10;
        let broker = Memory::new(None, None, &config, clock.clone());
        broker.add("s", "a");
        broker.add("t", "a");
        broker.expire();
        let now = unix_secs(clock.now());
        let old = |o| Entry { timestamp: now - 60, offset: o, data: format!("r{o}") };
        broker.restore_stream("s", 2, now + 100, vec![old(1), old(2)]).unwrap();
        broker.restore_stream("t", 5, now - 1, vec![]).unwrap();
        broker.expire();
        assert_eq!(Some(vec![]), stored(&broker, "s"), "the restored entries are older than the TTL");
        assert_eq!(None, stored(&broker, "t"), "the restored deadline has passed");
    }

    /// The broker against a model of upstream's pass over every stream
    /// (`expire` in `broker/memory.go`), with random appends, stores (old,
    /// current and taken offsets), restores and clock steps: after every step
    /// both hold the same streams with the same entries.
    #[test]
    fn memory_expiry_matches_a_pass_over_every_stream() {
        #[derive(Default, Clone)]
        struct Model {
            offset: u64,
            deadline: i64,
            data: VecDeque<(i64, u64, String)>,
        }
        let (ttl, limit) = (3i64, 4usize);
        let clock = TestClock::new();
        let mut config = Config::new();
        config.history_ttl = ttl;
        config.history_limit = limit;
        let broker = Memory::new(None, None, &config, clock.clone());
        let mut model: HashMap<String, Model> = HashMap::new();
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let push = |m: &mut Model, e: (i64, u64, String), now: i64| {
            m.data.push_back(e);
            while m.data.len() > limit {
                m.data.pop_front();
            }
            m.deadline = now + ttl * 10;
        };
        for step in 0..20_000 {
            let now = unix_secs(clock.now());
            let name = format!("s{}", next(12));
            match next(10) {
                0..=3 => {
                    let data = format!("d{step}");
                    let offset = broker.add(&name, &data);
                    let m = model.entry(name.clone()).or_default();
                    m.offset += 1;
                    assert_eq!(m.offset, offset, "step {step}: offset of {name}");
                    push(m, (now, offset, data), now);
                }
                4 => {
                    let m = model.entry(name.clone()).or_default();
                    let offset = m.offset + next(3);
                    let ts = now - next(2 * ttl as u64) as i64;
                    let data = format!("o{step}");
                    let at = UNIX_EPOCH + Duration::from_secs(ts.unsigned_abs());
                    let res = broker.store(&name, data.as_bytes(), offset, Some(at));
                    if m.offset >= offset {
                        assert!(res.is_err(), "step {step}: offset {offset} of {name} is taken");
                    } else {
                        assert_eq!(Ok(offset), res, "step {step}");
                        m.offset = offset;
                        push(m, (ts, offset, data), now);
                    }
                }
                5 => {
                    let max = 3 + next(5);
                    let deadline = now + next(4 * ttl as u64) as i64 - ttl;
                    let entries: Vec<Entry> = (max - 1..=max)
                        .map(|o| Entry {
                            timestamp: now - next(ttl as u64 + 2) as i64,
                            offset: o,
                            data: format!("r{o}"),
                        })
                        .collect();
                    broker.restore_stream(&name, max, deadline, entries.clone()).unwrap();
                    let m = model.entry(name.clone()).or_default();
                    m.offset = max;
                    m.deadline = deadline;
                    m.data = entries.into_iter().map(|e| (e.timestamp, e.offset, e.data)).collect();
                }
                6 => clock.advance(Duration::from_millis(next(2500))),
                _ => {
                    broker.expire();
                    let now = unix_secs(clock.now());
                    model.retain(|_, m| {
                        while m.data.front().is_some_and(|e| e.0 < now - ttl) {
                            m.data.pop_front();
                        }
                        m.deadline >= now
                    });
                }
            }
            for i in 0..12 {
                let name = format!("s{i}");
                let want = model.get(&name).map(|m| m.data.iter().map(|e| (e.1, e.2.clone())).collect::<Vec<_>>());
                assert_eq!(want, stored(&broker, &name), "step {step}: {name}");
            }
        }
    }

    /// A new stream has no deadline yet. A pass between creation and
    /// the first append leaves it in the broker's map (D-087).
    #[test]
    fn deviation_d087_an_append_to_a_new_stream_is_not_lost_to_an_expiry_pass() {
        let clock = PausingClock::new("writer");
        let broker = Arc::new(Memory::new(None, None, &Config::new(), clock.clone()));

        let recorded = write_across_an_expiry_pass(&broker, &clock, |b| {
            b.handle_broadcast_recorded(&msg("s", false)).unwrap().unwrap().offset
        });

        assert_eq!(1, recorded);
        let stored: Vec<(u64, String)> =
            broker.history_since("s", 0).unwrap().unwrap_or_default().into_iter().map(|m| (m.offset, m.data)).collect();
        assert_eq!(vec![(1, "x".to_owned())], stored, "the message is in history");
        assert_eq!(Some(1), broker.peak("s").unwrap().map(|m| m.offset));
        assert_eq!(2, broker.add("s", "y"), "the next offset follows it");
    }

    /// Run a pass after recreating a dropped stream, before the new
    /// stream's first write sets its deadline (D-087).
    #[test]
    fn expiry_during_the_first_write_to_a_recreated_stream() {
        for store in [false, true] {
            let clock = PausingClock::new("writer");
            let config = Config { history_ttl: 1, ..Config::new() };
            let broker = Arc::new(Memory::new(None, None, &config, clock.clone()));
            broker.add("s", "old");
            clock.clock.advance(Duration::from_secs(11));
            broker.expire();
            assert_eq!(None, stored(&broker, "s"));

            let offset = write_across_an_expiry_pass(&broker, &clock, move |b| {
                if store { b.store("s", b"new", 5, None).unwrap() } else { b.add("s", "new") }
            });
            assert_eq!(if store { 5 } else { 1 }, offset);
            assert_eq!(Some(vec![(offset, "new".into())]), stored(&broker, "s"));
            assert_eq!(offset + 1, broker.add("s", "next"));
        }
    }

    /// A stream past its deadline is removed by the pass even when a writer
    /// already looked it up: the writer's message starts a new stream, as a
    /// message after the pass does (D-087).
    #[test]
    fn deviation_d087_an_append_to_an_expired_stream_is_not_lost_to_an_expiry_pass() {
        let clock = PausingClock::new("writer");
        let mut config = Config::new();
        config.history_ttl = 1;
        let broker = Arc::new(Memory::new(None, None, &config, clock.clone()));
        broker.add("s", "a");
        broker.add("s", "b");
        // Ten TTLs after the last message, the stream may be dropped.
        clock.clock.advance(Duration::from_secs(11));

        let offset = write_across_an_expiry_pass(&broker, &clock, |b| b.add("s", "c"));

        assert_eq!(1, offset, "the pass dropped the old stream and its offsets");
        let stored: Vec<(u64, String)> =
            broker.history_since("s", 0).unwrap().unwrap_or_default().into_iter().map(|m| (m.offset, m.data)).collect();
        assert_eq!(vec![(1, "c".to_owned())], stored, "the message is in history");
        assert_eq!(2, broker.add("s", "d"), "the next offset follows it");
    }

    /// The NATS broker copies messages into its local broker with `store`;
    /// the same pass must not lose them (D-087).
    #[test]
    fn deviation_d087_a_stored_message_is_not_lost_to_an_expiry_pass() {
        let clock = PausingClock::new("writer");
        let broker = Arc::new(Memory::new(None, None, &Config::new(), clock.clone()));

        let stored = write_across_an_expiry_pass(&broker, &clock, |b| b.store("s", b"m", 5, None));

        assert_eq!(5, stored.unwrap());
        assert_eq!(Some(5), broker.peak("s").unwrap().map(|m| m.offset), "the message is in history");
        assert!(broker.store("s", b"m", 5, None).is_err(), "the offset stays taken");
    }

    /// Concurrent appends to new streams while expiry passes run back to
    /// back: every append is kept and each stream's offsets are 1..=n. Which
    /// appends meet a pass depends on scheduling (without the removed mark
    /// most runs lose some); the tests above pin the interleaving itself.
    /// The sweeper runs its first pass before the writers start (a barrier),
    /// so the passes counted are never zero.
    #[test]
    fn deviation_d087_concurrent_appends_and_expiry_passes_keep_offsets_contiguous() {
        const WRITERS: usize = 4;
        const STREAMS: usize = 1000;
        let mut config = Config::new();
        config.history_limit = WRITERS;
        let broker = Memory::new(None, None, &config, TestClock::new());
        let done = std::sync::atomic::AtomicBool::new(false);
        let start = std::sync::Barrier::new(WRITERS + 1);

        let offsets: Vec<Vec<u64>> = std::thread::scope(|s| {
            let sweeper = s.spawn(|| {
                broker.expire();
                let mut passes = 1u64;
                start.wait();
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    broker.expire();
                    passes += 1;
                }
                passes
            });
            let writers: Vec<_> = (0..WRITERS)
                .map(|w| {
                    let (broker, start) = (&broker, &start);
                    s.spawn(move || {
                        start.wait();
                        (0..STREAMS).map(|i| broker.add(&format!("s{i}"), &format!("w{w}"))).collect::<Vec<u64>>()
                    })
                })
                .collect();
            let offsets = writers.into_iter().map(|w| w.join().unwrap()).collect();
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            assert!(sweeper.join().unwrap() > 0);
            offsets
        });

        for i in 0..STREAMS {
            let mut got: Vec<u64> = offsets.iter().map(|w| w[i]).collect();
            got.sort_unstable();
            assert_eq!((1..=WRITERS as u64).collect::<Vec<u64>>(), got, "offsets of s{i}");
            let mut stored: Vec<(u64, String)> = broker
                .history_since(&format!("s{i}"), 0)
                .unwrap()
                .unwrap_or_default()
                .into_iter()
                .map(|m| (m.offset, m.data))
                .collect();
            stored.sort_unstable();
            assert_eq!(WRITERS, stored.len(), "history of s{i}: {stored:?}");
            assert_eq!(got, stored.iter().map(|(o, _)| *o).collect::<Vec<u64>>(), "history of s{i}");
        }
    }

    /// Publishers of one stream that wait for a full hub gate (one holding
    /// the stream's order lock, the others waiting for it) leave a
    /// multi-threaded runtime to its other tasks.
    #[test]
    fn publishers_of_a_stream_waiting_for_the_gate_leave_the_runtime_to_other_tasks() {
        use crate::hub::test_doubles::{ToHub, assert_waiting_publishers_leave_the_runtime, held_hub};
        let held = held_hub();
        let broker = Memory::new(Some(Arc::new(ToHub(Arc::clone(&held.0)))), None, &Config::new(), TestClock::new());
        assert_waiting_publishers_leave_the_runtime(3, held, move |msg| broker.handle_broadcast(&msg).unwrap());
    }

    /// A restore that finds its stream removed by the expiry pass installs
    /// nothing and leaves the entries with the caller, so that
    /// `restore_stream` can install them in the stream the map holds (D-087).
    #[test]
    fn deviation_d087_a_restore_into_a_removed_stream_returns_none_and_keeps_the_entries() {
        let stream = Memstream::new(1, 10, TestClock::new());
        // A new stream has no deadline yet, so a pass removes it.
        assert!(!stream.sweep(unix_secs(stream.clock.now())));
        let entry = |offset| Entry { timestamp: 1, offset, data: format!("m{offset}") };
        let mut entries = vec![entry(2), entry(3)];

        assert_eq!(None, stream.restore(3, i64::MAX, &mut entries, &Wakes::default()));

        assert_eq!(vec![entry(2), entry(3)], entries, "the entries stay with the caller");
        let st = read(&stream.state);
        assert_eq!((0, 0, 0), (st.offset, st.deadline, st.data.len()), "nothing is installed");
    }

    /// A batch's failures read every session's result: the count of those
    /// that failed and the first failure; none failed, `Ok`.
    #[test]
    fn touch_failures_count_every_failed_session_and_keep_the_first() {
        let failure = |m: &str| Err(BrokerError { message: m.to_owned() });
        let mut read = 0;
        let results = [Ok(()), failure("first"), Ok(()), failure("second"), Ok(())].into_iter().inspect(|_| read += 1);

        let failures = TouchFailures::of(&[""; 5].map(String::from), results).unwrap_err();

        assert_eq!((2, "first"), (failures.failed, failures.first.message.as_str()));
        assert_eq!(5, read, "every result is read");
        assert_eq!(Ok(vec![]), TouchFailures::of(&[""; 2].map(String::from), [Ok(()), Ok(())]));
        assert_eq!(Ok(vec![]), TouchFailures::of(&[], []));
    }

    /// D-252: the newest stored message with its position, not a transient
    /// one; none once it is older than the TTL, though no expiry pass has run.
    #[test]
    fn deviation_d252_latest_message_is_the_newest_unexpired_one() {
        let clock = TestClock::new();
        let config = Config { history_ttl: 10, history_limit: 2, ..Config::new() };
        let broker = Memory::new(None, None, &config, clock.clone());
        let message = |data: &str| StreamMessage { stream: "s".into(), data: data.into(), ..Default::default() };
        assert_eq!(None, broker.latest_message("s").unwrap());

        for data in ["a", "b", "c"] {
            let meta = StreamMessageMetadata { exclude_socket: "1.2".into(), ..Default::default() };
            broker.handle_broadcast(&StreamMessage { meta: Some(meta), ..message(data) }).unwrap();
        }
        let meta = StreamMessageMetadata { transient: true, ..Default::default() };
        broker.handle_broadcast(&StreamMessage { meta: Some(meta), ..message("whisper") }).unwrap();
        let expected = StreamMessage { offset: 3, epoch: broker.epoch(), ..message("c") };
        assert_eq!(Some(&expected), broker.latest_message("s").unwrap().as_ref());
        assert_eq!(None, broker.latest_message("other").unwrap());

        clock.advance(Duration::from_secs(10));
        assert_eq!(Some(expected), broker.latest_message("s").unwrap(), "at the TTL");
        clock.advance(Duration::from_secs(1));
        assert_eq!(None, broker.latest_message("s").unwrap(), "past the TTL");

        let unkept = Memory::new(None, None, &Config { history_limit: 0, ..config }, clock);
        unkept.handle_broadcast(&message("a")).unwrap();
        assert_eq!(None, unkept.latest_message("s").unwrap(), "nothing is kept");
        let legacy = Legacy::new(Arc::new(Recorder::default()));
        assert_eq!(Err(unsupported("history")), legacy.latest_message("s"), "no history to read");
    }

    /// D-252: a stream dropped after its deadline starts again at offset 1 in
    /// the same epoch, as another incarnation; until then its number stays,
    /// with or without entries.
    #[test]
    fn deviation_d252_a_stream_that_starts_again_is_another_incarnation() {
        let clock = TestClock::new();
        let config = Config { history_ttl: 10, ..Config::new() };
        let broker = Memory::new(None, None, &config, clock.clone());
        let incarnation = |stream: &str| broker.stream_incarnation(stream).unwrap().unwrap();
        let add = || {
            let message = StreamMessage { stream: "s".into(), data: "a".into(), ..Default::default() };
            broker.handle_broadcast_recorded(&message).unwrap().unwrap().offset
        };
        assert_eq!((0, 1), (incarnation("s"), add()));
        let (first, epoch) = (incarnation("s"), broker.epoch());
        assert_ne!(0, first);
        clock.advance(Duration::from_secs(100));
        broker.expire();
        assert_eq!((first, None), (incarnation("s"), broker.latest_message("s").unwrap()), "at its deadline");
        assert_eq!((2, first), (add(), incarnation("s")));

        clock.advance(Duration::from_secs(101));
        broker.expire();
        assert_eq!((0, 1), (incarnation("s"), add()));
        assert!(![0, first].contains(&incarnation("s")));
        assert_eq!(epoch, broker.epoch());
        let legacy = Legacy::new(Arc::new(Recorder::default()));
        assert_eq!(Ok(None), legacy.stream_incarnation("s"));
    }

    /// D-252 across the shards: streams dropped and made again at the same
    /// time, from several threads, never share a number, old or new.
    #[test]
    fn deviation_d252_streams_made_again_in_every_shard_get_numbers_of_their_own() {
        let clock = TestClock::new();
        let config = Config { history_ttl: 1, ..Config::new() };
        let broker = Memory::new(None, None, &config, clock.clone());
        let names: Vec<String> = (0..4 * SHARDS).map(|i| format!("s{i}")).collect();
        let shards: std::collections::HashSet<usize> = names.iter().map(|name| shard_index(name)).collect();
        assert!(shards.len() > SHARDS / 2, "the streams are in {} shards", shards.len());
        let mut numbers = std::collections::HashSet::new();
        for _ in 0..3 {
            std::thread::scope(|scope| {
                for names in names.chunks(SHARDS) {
                    let broker = &broker;
                    scope.spawn(move || {
                        for name in names {
                            let made = broker.handle_broadcast_recorded(&msg(name, false)).unwrap().unwrap();
                            assert_eq!(1, made.offset, "{name} starts again");
                        }
                    });
                }
            });
            numbers.extend(names.iter().map(|name| broker.stream_incarnation(name).unwrap().unwrap()));
            clock.advance(Duration::from_secs(11));
            broker.expire();
            assert!(names.iter().all(|name| broker.stream_incarnation(name) == Ok(Some(0))), "all are dropped");
        }
        assert_eq!(3 * names.len(), numbers.len());
    }

    /// A stream whose messages all expired keeps its offset, not the memory
    /// they took.
    #[test]
    fn memory_an_emptied_stream_gives_its_buffer_back() {
        let clock = TestClock::new();
        let config = Config { history_ttl: 10, ..Config::new() };
        let broker = Memory::new(None, None, &config, clock.clone());
        for _ in 0..50 {
            broker.handle_broadcast(&msg("s", false)).unwrap();
        }
        let capacity = || read(&broker.inner.get("s").unwrap().state).data.capacity();
        assert!(capacity() >= 50);
        clock.advance(Duration::from_secs(11));
        broker.expire();
        assert_eq!(0, capacity());
        assert_eq!(51, broker.handle_broadcast_recorded(&msg("s", false)).unwrap().unwrap().offset);
    }

    /// The deadline table hands out the keys that are due, once each; a key
    /// touched meanwhile is not, though the table was not told to look later;
    /// slots are used again, and all are given back once none is used.
    #[test]
    fn deadlines_hand_out_the_due_keys_once() {
        let mut deadlines = Deadlines::default();
        let n = 2 * DEADLINES_READ + 10;
        let slots: Vec<usize> = (0..n).map(|i| deadlines.add(format!("k{i}").into(), 10)).collect();
        assert_eq!((0..n).collect::<Vec<_>>(), slots);
        // The next ones are all in a part without a due one.
        let next = DEADLINES_READ..2 * DEADLINES_READ;
        for &slot in &slots[1..n - 1] {
            deadlines.set(slot, if next.contains(&slot) { 20 } else { 25 });
        }
        let taken = |deadlines: &mut Deadlines, until| {
            deadlines.take_due(until).iter().map(ToString::to_string).collect::<Vec<_>>()
        };
        assert_eq!(Vec::<String>::new(), taken(&mut deadlines, 9));
        assert_eq!(vec!["k0".to_owned(), format!("k{}", n - 1)], taken(&mut deadlines, 10));
        assert_eq!(20, deadlines.earliest, "nothing to look for before that");
        assert_eq!(Vec::<String>::new(), taken(&mut deadlines, 19));

        assert_eq!(n - 1, deadlines.add("late".into(), 30), "a free slot is used again");
        assert_eq!(Some("k1"), deadlines.remove(slots[1]).as_deref());
        assert_eq!(next.map(|i| format!("k{i}")).collect::<Vec<_>>(), taken(&mut deadlines, 20));
        assert_eq!(n - 3 - DEADLINES_READ, taken(&mut deadlines, 25).len(), "but the late one and the one removed");
        assert_eq!(vec!["late"], taken(&mut deadlines, i64::MAX - 1));
        assert_eq!((0, 0, i64::MAX), (deadlines.at.len(), deadlines.free.len(), deadlines.earliest));
    }

    /// The latest deadline there is finds every key, one that never expires
    /// too, and no free slot, whose deadline it is as well: freed a second
    /// time, one would be given to two keys, or be past the end of the table
    /// once that is emptied.
    #[test]
    fn deadlines_at_the_end_of_time_leave_the_free_slots() {
        let mut deadlines = Deadlines::default();
        assert_eq!(Vec::<usize>::new(), deadlines.due(i64::MAX));
        let slots: Vec<usize> =
            [5, 6, i64::MAX, 7].iter().map(|at| deadlines.add(at.to_string().into(), *at)).collect();
        for slot in [slots[0], slots[3]] {
            deadlines.remove(slot);
        }
        assert_eq!(vec![slots[1], slots[2]], deadlines.due(i64::MAX));
        let taken: Vec<String> = deadlines.take_due(i64::MAX).iter().map(ToString::to_string).collect();
        assert_eq!(vec!["6".to_owned(), i64::MAX.to_string()], taken);
        assert_eq!((0, 0), (deadlines.at.len(), deadlines.free.len()));
        assert_eq!(Vec::<Arc<str>>::new(), deadlines.take_due(i64::MAX));
    }

    /// Presence infos are kept as JSON: whatever a client sent comes back the
    /// same, in Rust and on the wire, for joins, leaves and reads.
    #[test]
    fn memory_presence_infos_come_back_as_they_were() {
        let nested =
            (0..crate::gojson::deep::MAX_KEPT_DEPTH - 1).fold(serde_json::json!([]), |v, _| serde_json::json!([v]));
        let infos = [
            Value::Null,
            serde_json::json!(true),
            serde_json::json!(-0.0),
            serde_json::json!(0.1 + 0.2),
            serde_json::json!(1.0),
            serde_json::json!(f64::MAX),
            serde_json::json!(5e-324),
            serde_json::json!(u64::MAX),
            serde_json::json!(i64::MIN),
            serde_json::json!(""),
            serde_json::json!("<b>\u{2028} \u{0} \"\\ caf\u{e9} \u{1f600}</b>"),
            serde_json::json!({"name": "Ann", "id": 7, "": null, "tags": ["a", {"b": [1, 2.5]}], "z": {}, "a": []}),
            nested,
        ];
        let broker = Memory::new(None, None, &Config::new(), TestClock::new());
        for (i, info) in infos.iter().enumerate() {
            let (stream, wire) = (format!("s{i}"), serde_json::to_string(info).unwrap());
            let same = |got: Option<Value>| {
                assert_eq!((!info.is_null()).then_some(info), got.as_ref());
                assert!(got.is_none_or(|got| serde_json::to_string(&got).unwrap() == wire), "{wire}");
            };
            same(broker.presence_add(&stream, "sid", "u", info.clone()).unwrap().expect("a join").info);
            same(broker.presence_info(&stream, None).unwrap().records.remove(0).info);
            broker.presence_remove(&stream, "sid").unwrap().expect("a leave");
        }
    }

    /// Sessions touched within the TTL keep their presence through the expiry
    /// passes, for however long; the others lose it, in every stream.
    #[test]
    fn memory_presence_outlasts_the_ttl_only_for_touched_sessions() {
        let clock = TestClock::new();
        let presenter = Arc::new(Announced::default());
        let config = Config { presence_ttl: 10, ..Config::new() };
        let broker = Memory::new(None, Some(presenter.clone()), &config, clock.clone());
        for sid in ["touched", "silent"] {
            for stream in ["a", "b", "c"] {
                broker.presence_add(stream, sid, sid, Value::Null).unwrap();
            }
        }
        lock(&presenter.0).clear();
        for _ in 0..4 {
            clock.advance(Duration::from_secs(5));
            broker.touch_presence("touched").unwrap();
            broker.expire();
        }
        let mut announced = lock(&presenter.0).clone();
        announced.sort();
        assert_eq!(vec!["leave a silent", "leave b silent", "leave c silent"], announced);
        assert!(["a", "b", "c"].iter().all(|stream| broker.presence_info(stream, None).unwrap().total == 1));
        clock.advance(Duration::from_secs(11));
        broker.expire();
        let state = lock(&broker.inner.presence);
        assert!(state.streams.is_empty() && state.sessions.is_empty() && state.expiration.at.is_empty());
    }

    /// An ID stays present until the last of its sessions leaves, whatever
    /// order they leave in; a session that joins a stream again under its ID
    /// is still one session.
    #[test]
    fn memory_a_presence_id_leaves_with_its_last_session() {
        let presenter = Arc::new(Announced::default());
        let broker = Memory::new(None, Some(presenter.clone()), &Config::new(), TestClock::new());
        let sids = ["s0", "s1", "s2", "s3"];
        for sid in sids.iter().chain(["s1", "s0"].iter()) {
            broker.presence_add("room", sid, "ann", Value::Null).unwrap();
        }
        for sid in ["s1", "s3", "s0"] {
            assert_eq!(None, broker.presence_remove("room", sid).unwrap(), "{sid} is not the last");
            assert_eq!(1, broker.presence_info("room", None).unwrap().total);
        }
        assert_eq!(Some("ann".to_owned()), broker.presence_remove("room", "s2").unwrap().map(|e| e.id));
        assert_eq!(*lock(&presenter.0), ["join room ann", "leave room ann"]);
        assert!(lock(&broker.inner.presence).sessions.is_empty());
    }

    /// A batch of touches, whose sessions are in many shards, extends each,
    /// and names the moved ones in the order asked for; unknown ones are
    /// nothing to report.
    #[test]
    fn memory_a_batch_of_touches_reaches_every_shard_and_keeps_its_order() {
        struct State;
        impl Cacheable for State {
            fn to_cache_entry(&self) -> Result<Vec<u8>, BrokerError> {
                Ok(b"state".to_vec())
            }
        }
        let clock = TestClock::new();
        let config = Config { sessions_ttl: 10, ..Config::new() };
        let broker = Memory::new(None, None, &config, clock.clone());
        let mut sids: Vec<String> = (0..4 * SHARDS).map(|i| format!("sid-{i}")).collect();
        for sid in &sids {
            broker.commit_session(sid, &State).unwrap();
        }
        let moved: Vec<String> = sids.iter().skip(3).step_by(7).cloned().collect();
        for sid in &moved {
            broker.take_session(sid, &mut |_| true).unwrap();
        }
        sids.insert(5, "unknown".into());
        clock.advance(Duration::from_secs(6));
        assert_eq!(Ok(moved.clone()), broker.touch_sessions(&sids));
        clock.advance(Duration::from_secs(6));
        broker.expire();
        let kept = |sid: &String| broker.restore_session(sid).ok().flatten().is_some();
        for sid in sids.iter().filter(|sid| *sid != "unknown" && !moved.contains(sid)) {
            assert!(kept(sid), "{sid} was touched");
        }
        assert_eq!(sids.len() - 1, broker.expiring_sessions());
        clock.advance(Duration::from_secs(5));
        broker.expire();
        assert_eq!(0, broker.expiring_sessions());
    }
}
